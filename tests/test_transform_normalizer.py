"""Testes unitários e de integração local para src/transform/normalizer.py."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import duckdb
import pytest

from src.transform.normalizer import (
    DataNormalizer,
    _extrair_id_uri,
    _normalizar_resultado_camara,
    _parse_placar_descricao,
    _slugify,
)


@pytest.mark.unit
def test_funcoes_auxiliares_normalizer() -> None:
    assert _slugify("Saúde & Educação Pública!") == "saude-educacao-publica"
    assert _slugify("  Meio   Ambiente  ") == "meio-ambiente"
    assert _slugify("") == ""

    assert _parse_placar_descricao("Aprovado. Sim: 312; Não: 85; Abstenção: 4.") == (312, 85, 4)
    assert _parse_placar_descricao("Sim: 100; Nao: 50; Abstencao: 0") == (100, 50, 0)
    assert _parse_placar_descricao("Sem placar aqui") == (None, None, None)
    assert _parse_placar_descricao("") == (None, None, None)

    assert _normalizar_resultado_camara(1, "") == "APROVADO"
    assert _normalizar_resultado_camara(0, "") == "REJEITADO"
    assert _normalizar_resultado_camara(None, "Mantido o texto principal.") == "MANTIDO"
    assert _normalizar_resultado_camara(None, "Suprimido o texto do art. 2º.") == "SUPRIMIDO"
    assert _normalizar_resultado_camara(None, "Votação adiada.") == "INDETERMINADO"

    assert (
        _extrair_id_uri("https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100/")
        == "2600100"
    )
    assert _extrair_id_uri("12345") == "12345"
    assert _extrair_id_uri(None) == ""


@pytest.mark.unit
def test_normalizer_unificacao_backfill_nn_temas_e_parquets(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    # Adiciona um JSON corrompido na Bronze para testar resiliência sem abortar
    corrompido = bronze_sample_dir / "camara" / "incremental" / "proposicoes_corrompido.json"
    corrompido.write_text("{json quebrado", encoding="utf-8")

    silver_dir = tmp_path / "silver"
    gold_db = tmp_path / "gold" / "monitor.duckdb"

    resumo = DataNormalizer(
        bronze_dir=bronze_sample_dir,
        silver_dir=silver_dir,
        gold_db_path=gold_db,
    ).executar()

    assert resumo["dim_localidade"] >= 4  # BR, 31, 35, 3170206
    assert resumo["fato_ato_legislativo"] == 8  # 3 est + 1 inc + 1 backfill + 1 senado + 1 qd + 1 almg
    assert resumo["fato_votacao"] == 5  # 3 camara (merge de 2600100-10) + 1 senado + 1 almg
    assert resumo["fato_votacao_proposicao"] == 6  # 3 oficiais + 1 camara inc + 1 senado + 1 almg

    with duckdb.connect(str(gold_db), read_only=True) as con:
        # 1. Merge inteligente de votação estática + incremental preservando placar numérico
        row_merge = con.execute(
            """
            SELECT votos_sim, votos_nao, votos_outros, resultado
            FROM fato_votacao
            WHERE votacao_id = 'CAMARA:2600100-10'
            """
        ).fetchone()
        assert row_merge == (312, 85, 4, "APROVADO")

        # 2. Placar extraído do texto na votação incremental pura
        row_texto = con.execute(
            """
            SELECT votos_sim, votos_nao, votos_outros, resultado
            FROM fato_votacao
            WHERE votacao_id = 'CAMARA:2600400-1'
            """
        ).fetchone()
        assert row_texto == (290, 110, 5, "MANTIDO")

        # 3. Relacionamento N:N (1 votação afetando 2 proposições) + descricao_efeito
        vp_rows = con.execute(
            """
            SELECT ato_id, descricao_efeito
            FROM fato_votacao_proposicao
            WHERE votacao_id = 'CAMARA:2100999-5'
            ORDER BY ato_id
            """
        ).fetchall()
        assert len(vp_rows) == 2
        assert [r[0] for r in vp_rows] == ["CAMARA:2100999", "CAMARA:2600100"]
        assert "urgência" in (vp_rows[0][1] or "").lower()

        # 4. Backfill automático de proposição histórica de 2021
        backfill = con.execute(
            """
            SELECT tipo_ato, numero, ano, ementa
            FROM fato_ato_legislativo
            WHERE ato_id = 'CAMARA:2100999'
            """
        ).fetchone()
        assert backfill is not None
        assert backfill[:3] == ("PL", "4012", 2021)
        assert "inteligência artificial" in backfill[3].lower()

        # 5. Fallback de fato_votacao_proposicao para Senado e Estaduais
        fallback_ids = {
            r[0]
            for r in con.execute(
                """
                SELECT votacao_id
                FROM fato_votacao_proposicao
                WHERE votacao_id IN ('SENADO:SV-900', 'ALMG:ALMG-VOT-1', 'CAMARA:2600400-1')
                """
            ).fetchall()
        }
        assert fallback_ids == {"SENADO:SV-900", "ALMG:ALMG-VOT-1", "CAMARA:2600400-1"}

        # 6. Taxonomia oficial Câmara (catálogo + estático + incremental) e Senado (classificacoes + assuntos)
        temas = {
            (r[0], r[1], r[2])
            for r in con.execute(
                "SELECT ato_id, tema_nome, origem FROM fato_ato_tema"
            ).fetchall()
        }
        assert ("CAMARA:2600100", "Saúde", "CAMARA_OFICIAL") in temas
        assert ("CAMARA:2600200", "Economia", "CAMARA_OFICIAL") in temas
        assert ("CAMARA:2600400", "Ciência, Tecnologia e Inovação", "CAMARA_OFICIAL") in temas
        assert ("SENADO:80001", "Meio Ambiente", "SENADO_OFICIAL") in temas
        assert ("SENADO:80001", "Mudanças Climáticas", "SENADO_OFICIAL") in temas

    # 7. Todos os Parquets esperados existem na Silver e são legíveis pelo DuckDB
    esperados = [
        "dim_localidade.parquet",
        "fato_ato_legislativo.parquet",
        "fato_votacao.parquet",
        "fato_votacao_proposicao.parquet",
        "fato_ato_tema.parquet",
        "fato_pauta_legislativa.parquet",
        "fato_alerta.parquet",
    ]
    with duckdb.connect(":memory:") as mem:
        for nome in esperados:
            pq = silver_dir / nome
            assert pq.exists(), f"Parquet ausente: {nome}"
            cnt = mem.execute(f"SELECT COUNT(*) FROM read_parquet('{pq.as_posix()}')").fetchone()[0]
            assert cnt >= 0


@pytest.mark.unit
def test_normalizer_preserva_keyword_engine_e_fato_ato_enriquecimento(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    silver_dir = tmp_path / "silver"
    gold_db = tmp_path / "gold" / "monitor.duckdb"
    normalizer = DataNormalizer(bronze_sample_dir, silver_dir, gold_db)
    normalizer.executar()

    # Simula dados gravados posteriormente pelo AlertEngine e pelo LegislativeSummarizer
    with duckdb.connect(str(gold_db)) as con:
        con.execute(
            """
            INSERT INTO fato_ato_tema (ato_id, tema_codigo, tema_nome, tema_slug, origem, relevancia)
            VALUES ('CAMARA:2600100', 'saude_educacao', 'Saúde e Educação', 'saude-e-educacao', 'KEYWORD_ENGINE', 3)
            """
        )
        con.execute(
            """
            CREATE TABLE fato_ato_enriquecimento (
                ato_id VARCHAR PRIMARY KEY,
                hash_ementa VARCHAR NOT NULL,
                titulo_amigavel VARCHAR
            );
            INSERT INTO fato_ato_enriquecimento VALUES ('CAMARA:2600100', 'abc123', 'Título preservado');
            """
        )

    # 2ª carga completa do normalizer não pode apagar KEYWORD_ENGINE nem fato_ato_enriquecimento
    normalizer.executar()

    with duckdb.connect(str(gold_db), read_only=True) as con:
        kw_count = con.execute(
            "SELECT COUNT(*) FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'"
        ).fetchone()[0]
        enriq_row = con.execute(
            "SELECT titulo_amigavel FROM fato_ato_enriquecimento WHERE ato_id = 'CAMARA:2600100'"
        ).fetchone()

    assert kw_count == 1
    assert enriq_row == ("Título preservado",)


@pytest.mark.unit
def test_normalizer_pautas_camara_senado_canceladas_e_parquet(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    camara_dir = bronze_sample_dir / "camara"
    senado_dir = bronze_sample_dir / "senado"

    # Eventos previstos da Câmara (1 ativo + 1 cancelado)
    (camara_dir / "eventos_previstos_2026-04-20_a_2026-04-27.json").write_text(
        json.dumps(
            {
                "fonte": "camara_api_v2",
                "endpoint": "/eventos",
                "dados": [
                    {
                        "id": 72001,
                        "dataHoraInicio": "2026-04-22T14:30:00",
                        "situacao": "Convocada",
                        "descricao": "Sessão Deliberativa Extraordinária",
                        "orgaos": [{"sigla": "PLEN", "nome": "Plenário"}],
                        "uri": "https://dadosabertos.camara.leg.br/api/v2/eventos/72001",
                    },
                    {
                        "id": 72002,
                        "dataHoraInicio": "2026-04-23T10:00:00",
                        "situacao": "Cancelada",
                        "orgaos": [{"sigla": "CCJC"}],
                        "uri": "https://dadosabertos.camara.leg.br/api/v2/eventos/72002",
                    },
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    # Pauta do evento ativo: 1 item com proposição, 1 item sem proposição e 1 item cancelado
    (camara_dir / "pauta_evento_72001.json").write_text(
        json.dumps(
            {
                "evento_id": "72001",
                "dados": [
                    {
                        "ordem": 1,
                        "titulo": "Discussão do PL 100/2026",
                        "situacaoItem": "Aguardando deliberação",
                        "proposicao_": {
                            "id": 2600100,
                            "siglaTipo": "PL",
                            "numero": 100,
                            "ano": 2026,
                            "ementa": "Amplia acesso a medicamentos no SUS.",
                            "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                        },
                    },
                    {
                        "ordem": 2,
                        "titulo": "Comunicações parlamentares de urgência",
                    },
                    {
                        "ordem": 3,
                        "titulo": "Item retirado/cancelado",
                        "situacaoItem": "Cancelado pela presidência",
                    },
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    # Pauta do evento cancelado: mesmo com item sem marcação cancelada, deve ser ignorada
    (camara_dir / "pauta_evento_72002.json").write_text(
        json.dumps(
            {
                "evento_id": "72002",
                "dados": [
                    {
                        "ordem": 1,
                        "titulo": "Item de reunião cancelada",
                        "situacaoItem": "Pronto para pauta",
                        "proposicao_": {"id": 2600200, "siglaTipo": "PEC", "numero": 10, "ano": 2026},
                    }
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    # Senado 1: formato XML->JSON com Sessao e Materia como dict único
    (senado_dir / "agenda_plenario_2026-04-24.json").write_text(
        json.dumps(
            {
                "AgendaPlenario": {
                    "Sessoes": {
                        "Sessao": {
                            "CodigoSessao": "901",
                            "DataSessao": "2026-04-24",
                            "HoraInicio": "14:00",
                            "SiglaCasa": "SF",
                            "Materias": {
                                "Materia": {
                                    "CodigoProcesso": "80001",
                                    "Identificacao": "PL 55/2026",
                                    "Ementa": "Dispõe sobre mudanças climáticas e mineração sustentável.",
                                }
                            },
                        }
                    }
                }
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    # Senado 2: Sessao e Materia como listas (incluindo 1 sessão cancelada)
    (senado_dir / "agenda_plenario_2026-04-25.json").write_text(
        json.dumps(
            {
                "AgendaPlenario": {
                    "Sessoes": {
                        "Sessao": [
                            {
                                "CodigoSessao": "902",
                                "HoraInicio": "16:00",
                                "Situacao": "Prevista",
                                "Materias": {
                                    "Materia": [
                                        {
                                            "CodigoMateria": "80002",
                                            "SiglaSubtipoMateria": "PEC",
                                            "NumeroMateria": "12",
                                            "AnoMateria": "2026",
                                            "Ementa": "Reforma administrativa federal.",
                                        },
                                        {
                                            "Titulo": "Requerimento de urgência em plenário",
                                            "Ementa": "Solicita tramitação urgente.",
                                        },
                                    ]
                                },
                            },
                            {
                                "CodigoSessao": "903",
                                "Situacao": "Cancelada",
                                "Materias": {
                                    "Materia": [
                                        {
                                            "CodigoProcesso": "80999",
                                            "Identificacao": "PL 999/2026",
                                            "Ementa": "Sessão cancelada não deve entrar.",
                                        }
                                    ]
                                },
                            },
                        ]
                    }
                }
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    silver_dir = tmp_path / "silver"
    gold_db = tmp_path / "gold" / "monitor.duckdb"
    resumo = DataNormalizer(bronze_sample_dir, silver_dir, gold_db).executar()

    # 2 Câmara (com e sem proposição) + 3 Senado (1 do dia 24 + 2 do dia 25); cancelados filtrados
    assert resumo["fato_pauta_legislativa"] == 5

    with duckdb.connect(str(gold_db), read_only=True) as con:
        rows = con.execute(
            """
            SELECT
                pauta_id, fonte, casa_legislativa, orgao, ato_id,
                rotulo_proposicao, data_prevista, hora_prevista, situacao
            FROM fato_pauta_legislativa
            ORDER BY pauta_id
            """
        ).fetchall()

    por_id = {r[0]: r for r in rows}
    assert set(por_id.keys()) == {
        "CAMARA:72001:2600100",
        "CAMARA:72001:ITEM-2",
        "SENADO:2026-04-24:901:80001",
        "SENADO:2026-04-25:902:80002",
        "SENADO:2026-04-25:902:ITEM-2",
    }

    cam_prop = por_id["CAMARA:72001:2600100"]
    assert cam_prop[1] == "CAMARA"
    assert cam_prop[2] == "Câmara dos Deputados"
    assert cam_prop[3] == "PLEN"
    assert cam_prop[4] == "CAMARA:2600100"
    assert cam_prop[5] == "PL 100/2026"
    assert cam_prop[6] == date(2026, 4, 22)
    assert cam_prop[7] == "14:30"
    assert cam_prop[8] == "Aguardando deliberação"

    cam_sem_prop = por_id["CAMARA:72001:ITEM-2"]
    assert cam_sem_prop[4] is None
    assert cam_sem_prop[6] == date(2026, 4, 22)

    sen_unico = por_id["SENADO:2026-04-24:901:80001"]
    assert sen_unico[1] == "SENADO"
    assert sen_unico[2] == "Senado Federal"
    assert sen_unico[4] == "SENADO:80001"
    assert sen_unico[5] == "PL 55/2026"
    assert sen_unico[6] == date(2026, 4, 24)
    assert sen_unico[7] == "14:00"

    sen_lista = por_id["SENADO:2026-04-25:902:80002"]
    assert sen_lista[5] == "PEC 12/2026"
    assert sen_lista[6] == date(2026, 4, 25)  # fallback da data do nome do arquivo

    sen_sem_cod = por_id["SENADO:2026-04-25:902:ITEM-2"]
    assert sen_sem_cod[4] is None

    # Espelho Parquet na Silver consistente
    pq_pauta = silver_dir / "fato_pauta_legislativa.parquet"
    assert pq_pauta.exists()
    with duckdb.connect(":memory:") as mem:
        qtd_pq = mem.execute(f"SELECT COUNT(*) FROM read_parquet('{pq_pauta.as_posix()}')").fetchone()[0]
        assert qtd_pq == 5
