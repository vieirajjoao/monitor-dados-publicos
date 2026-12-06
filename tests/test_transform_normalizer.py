"""Testes unitários e de integração local para src/transform/normalizer.py."""

from __future__ import annotations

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
