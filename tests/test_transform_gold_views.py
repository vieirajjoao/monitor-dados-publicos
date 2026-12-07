"""Testes da view analítica unificada vw_eventos_acessiveis (Issue #6)."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from src.transform.gold_views import (
    atualizar_views_gold,
    benchmark_consultas_view,
    criar_view_eventos_acessiveis,
)


def _criar_banco_cenario(db_path: Path) -> None:
    """Cria um banco DuckDB controlado em tmp_path com casos de borda reais."""
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)

        # Localidades (SP='35' fica propositalmente fora de dim_localidade para testar fallback UF)
        con.executemany(
            """
            INSERT INTO dim_localidade (
                codigo_ibge, nome, sigla_uf, nivel_geografico, latitude, longitude, area_km2
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                ("BR", "Brasil", "BR", "País", -15.79, -47.88, 8510417.0),
                ("31", "Minas Gerais", "MG", "Unidade da Federação", -18.45, -44.67, 586513.0),
                ("3170206", "Uberlândia", "MG", "Município", -18.91, -48.27, 4115.0),
            ],
        )

        # Atos:
        # 1) PL votado + enriquecido + 2 alertas na votação
        # 2) PL secundário ligado à mesma votação (testa deduplicação N:N sem fan-out)
        # 3) Ato municipal sem enriquecimento (testa fallback COALESCE e esfera MUNICIPAL)
        # 4) Ato histórico votado sem alerta direto (não deve duplicar como evento ATO)
        con.executemany(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "CAMARA:1001",
                    "1001",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "100",
                    2026,
                    "2026-11-10",
                    "Amplia a distribuição de medicamentos no Sistema Único de Saúde (SUS).",
                    "Em tramitação",
                    "https://dadosabertos.camara.leg.br/api/v2/proposicoes/1001",
                ),
                (
                    "CAMARA:1002",
                    "1002",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "200",
                    2025,
                    "2025-05-01",
                    "Projeto apensado secundário sobre saúde básica.",
                    "Apensado",
                    "https://dadosabertos.camara.leg.br/api/v2/proposicoes/1002",
                ),
                (
                    "QUERIDO_DIARIO:3170206:2026-12-01:1",
                    "3170206:2026-12-01:1",
                    "3170206",
                    "MUNICIPAL",
                    "QUERIDO_DIARIO",
                    "Diário Oficial - Uberlândia",
                    "DIARIO_OFICIAL",
                    "1",
                    2026,
                    "2026-12-01",
                    "Abre crédito suplementar para reformas em escolas municipais de Uberlândia.",
                    "PUBLICADO",
                    "https://queridodiario.ok.org.br/doc/1",
                ),
            ],
        )

        # Votação afetando 2 proposições (N:N)
        con.execute(
            """
            INSERT INTO fato_votacao (
                votacao_id, ato_id, codigo_ibge, esfera, fonte, orgao,
                data_votacao, descricao, aprovacao, resultado,
                votos_sim, votos_nao, votos_outros, url_origem
            ) VALUES (
                'CAMARA:1001-7', 'CAMARA:1001', 'BR', 'FEDERAL', 'CAMARA', 'PLEN',
                '2026-12-03', 'Aprovado o Requerimento de Urgência (Art. 155 do RICD).',
                1, 'APROVADO', 320, 45, 5,
                'https://dadosabertos.camara.leg.br/api/v2/votacoes/1001-7'
            )
            """
        )

        con.executemany(
            "INSERT INTO fato_votacao_proposicao VALUES (?, ?, ?)",
            [
                ("CAMARA:1001-7", "CAMARA:1001", "Aprovado requerimento de urgência"),
                ("CAMARA:1001-7", "CAMARA:1002", "Efeito secundário"),
            ],
        )

        con.executemany(
            "INSERT INTO fato_ato_tema VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("CAMARA:1001", "56", "Saúde", "saude", "CAMARA_OFICIAL", 2),
                ("CAMARA:1001", "saude_educacao", "Saúde e Educação", "saude-e-educacao", "KEYWORD_ENGINE", 3),
            ],
        )

        # Dois alertas na mesma votação com severidades diferentes (CRITICA deve vencer)
        con.executemany(
            """
            INSERT INTO fato_alerta (
                alerta_id, ato_id, votacao_id, codigo_ibge,
                palavra_chave, categoria, severidade, trecho, criado_em, enviado
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "ALT-1",
                    "CAMARA:1001",
                    "CAMARA:1001-7",
                    "BR",
                    "saúde",
                    "saude_educacao",
                    "ALTA",
                    "[PL 100/2026] Trecho saúde",
                    "2026-12-03T12:00:00",
                    True,
                ),
                (
                    "ALT-2",
                    "CAMARA:1001",
                    "CAMARA:1001-7",
                    "BR",
                    "requerimento de urgência",
                    "constitucional_urgencia",
                    "CRITICA",
                    "[PL 100/2026] Requerimento de urgência crítico",
                    "2026-12-03T12:01:00",
                    True,
                ),
            ],
        )

        # Enriquecimento cidadão apenas para CAMARA:1001
        con.execute(
            """
            INSERT INTO fato_ato_enriquecimento VALUES (
                'CAMARA:1001',
                'hash-abc',
                'Mais medicamentos gratuitos no SUS (PL 100/2026)',
                'Amplia o acesso da população a remédios distribuídos pela rede pública.',
                ['medicamento', 'sus', 'saúde pública'],
                CAST(? AS JSON),
                NULL,
                '2026-12-03T13:00:00'
            )
            """,
            [json.dumps([{"id": "requerimento_urgencia", "termo": "Requerimento de Urgência (Art. 155)"}])],
        )

        # Menções geográficas: votação federal menciona MG ('31') e SP ('35', fora de dim_localidade)
        con.executemany(
            "INSERT INTO fato_mencao_geografica VALUES (?, ?, ?, ?)",
            [
                ("VOTACAO", "CAMARA:1001-7", "BR", "DIRETO"),
                ("VOTACAO", "CAMARA:1001-7", "31", "MENCAO_TEXTUAL"),
                ("VOTACAO", "CAMARA:1001-7", "35", "MENCAO_TEXTUAL"),
                ("ATO", "QUERIDO_DIARIO:3170206:2026-12-01:1", "3170206", "DIRETO"),
            ],
        )


@pytest.mark.unit
def test_vw_eventos_acessiveis_unificacao_deduplicacao_e_coalesce(tmp_path: Path) -> None:
    db_path = tmp_path / "monitor.duckdb"
    _criar_banco_cenario(db_path)

    resumo = atualizar_views_gold(gold_db_path=db_path)

    # 1 votação (sem fan-out do N:N) + 1 ato municipal sem votação = 2 eventos
    assert resumo.total_eventos == 2
    assert resumo.eventos_votacao == 1
    assert resumo.eventos_ato == 1
    assert resumo.eventos_com_alerta == 1
    assert resumo.eventos_com_enriquecimento == 1

    with duckdb.connect(str(db_path), read_only=True) as con:
        vot = con.execute(
            """
            SELECT
                evento_id, ato_id, rotulo_oficial, titulo_amigavel, resumo_cidadao,
                severidade, peso_severidade, total_alertas, trecho_alerta,
                total_votos, topicos_slugs, palavras_chave, ufs_relacionadas,
                relevancia_regional, texto_busca_norm, estagio_evento, casa_slug
            FROM vw_eventos_acessiveis
            WHERE evento_id = 'VOT:CAMARA:1001-7'
            """
        ).fetchone()

        assert vot is not None
        assert vot[1] == "CAMARA:1001"  # priorizou proposição enriquecida
        assert vot[2] == "PL 100/2026"
        assert vot[3] == "Mais medicamentos gratuitos no SUS (PL 100/2026)"
        assert "rede pública" in vot[4]
        assert vot[5] == "CRITICA"  # venceu ALTA
        assert vot[6] == 4
        assert vot[7] == 2
        assert "crítico" in vot[8]
        assert vot[9] == 370  # 320 + 45 + 5
        assert "saude" in vot[10]
        assert "medicamento" in vot[11]
        assert set(vot[12]) == {"BR", "MG", "SP"}  # resolveu SP mesmo ausente em dim_localidade
        assert vot[13] == 1  # federal com menção regional
        assert "remedios" in vot[14]  # strip_accents aplicado
        assert "saude publica" in vot[14]
        assert vot[15] == "VOTADO"
        assert vot[16] == "camara-dos-deputados"

        # Ato municipal sem enriquecimento: valida COALESCE seguro, estagio_evento e casa_slug
        ato = con.execute(
            """
            SELECT
                evento_id, titulo_amigavel, resumo_cidadao, severidade, peso_severidade,
                sigla_uf, ufs_relacionadas, relevancia_regional, notas_glossario,
                texto_busca_norm, estagio_evento, casa_slug
            FROM vw_eventos_acessiveis
            WHERE evento_id = 'ATO:QUERIDO_DIARIO:3170206:2026-12-01:1'
            """
        ).fetchone()

        assert ato is not None
        assert "DIARIO_OFICIAL 1/2026" in ato[1]
        assert "Uberlândia" in ato[2]
        assert ato[3] is None
        assert ato[4] == 0
        assert ato[5] == "MG"
        assert ato[6] == ["MG"]
        assert ato[7] == 2  # evento municipal local
        assert json.loads(ato[8]) == []
        assert "uberlandia" in ato[9]
        assert ato[10] == "EM_TRAMITACAO"
        assert ato[11] == "diario-oficial-uberlandia"

        # Valida abertura concorrente read_only=True (checklist evoluir-gold)
        with duckdb.connect(str(db_path), read_only=True) as con_paralela:
            total_paralelo = con_paralela.execute(
                "SELECT COUNT(*) FROM vw_eventos_acessiveis"
            ).fetchone()
            assert total_paralelo == (2,)


@pytest.mark.unit
def test_vw_eventos_acessiveis_banco_vazio_e_benchmark(tmp_path: Path) -> None:
    db_path = tmp_path / "vazio.duckdb"
    resumo = atualizar_views_gold(gold_db_path=db_path)

    assert resumo.total_eventos == 0
    assert resumo.eventos_votacao == 0
    assert resumo.eventos_ato == 0

    bench = benchmark_consultas_view(db_path)
    assert len(bench) == 3
    assert all(item["tempo_ms"] >= 0.0 for item in bench)