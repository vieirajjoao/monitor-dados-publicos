"""Testes offline dos endpoints de eventos e tópicos (`/api/v1/eventos`, `/api/v1/topicos`)."""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from src.api.dependencies import get_db
from src.api.main import app, create_app
from src.api.schemas import (
    EventoDetalheSchema,
    EventoResumoSchema,
    RespostaPaginada,
    TopicosRespostaSchema,
)
from src.transform.gold_views import criar_view_eventos_acessiveis


@pytest.fixture(autouse=True)
def _limpar_estado_api(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Garante limpeza de overrides e variáveis de ambiente entre testes."""
    for env_var in (
        "MONITOR_SETTINGS_PATH",
        "MONITOR_API_HOST",
        "MONITOR_API_PORT",
        "MONITOR_CORS_ORIGINS",
    ):
        monkeypatch.delenv(env_var, raising=False)

    app.dependency_overrides.clear()
    try:
        yield
    finally:
        app.dependency_overrides.clear()


def _escrever_settings_teste(settings_path: Path, duckdb_path: Path, geojson_path: Path) -> Path:
    cfg = {
        "projeto": {
            "nome": "monitor-dados-publicos-test",
            "ambiente": "test",
            "timezone": "America/Sao_Paulo",
        },
        "paths": {
            "duckdb_path": str(duckdb_path),
            "mapa_geojson_path": str(geojson_path),
        },
        "api": {
            "titulo": "Monitor API Teste",
            "versao": "0.2.0-test",
            "cors_origins": ["http://localhost:5173"],
        },
    }
    settings_path.write_text(
        yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return settings_path


def _override_db_readonly(db_path: Path):
    def _dep() -> Iterator[duckdb.DuckDBPyConnection]:
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            yield con
        finally:
            con.close()

    return _dep


def _criar_duckdb_cenario_eventos(db_path: Path) -> Path:
    """Cria banco DuckDB controlado com 4 eventos cobrindo filtros, ordenações e tópicos."""
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)

        # Localidades (SP='35' omitida propositalmente para validar resolução via prefixo IBGE)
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

        # 4 atos:
        # 1) CAMARA:1001 -> associado à votação federal CRITICA com menção MG/SP
        # 2) SENADO:2002 -> associado à votação federal MEDIA (mais recente, tópicos Água + Meio Ambiente)
        # 3) QUERIDO_DIARIO:3170206:2026-12-01:1 -> ato municipal em Uberlândia/MG sem enriquecimento
        # 4) ESTADUAL:MG:ALMG-500 -> ato estadual em MG com severidade ALTA e "10%" na ementa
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
                    "SENADO:2002",
                    "2002",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "Senado Federal",
                    "PL",
                    "55",
                    2026,
                    "2026-12-02",
                    "Define diretrizes de orçamento público para preservação hídrica nacional.",
                    "Aprovado",
                    "https://legis.senado.leg.br/processos/2002",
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
                    "Abre crédito suplementar para reformas em postos de saúde em Uberlândia.",
                    "PUBLICADO",
                    "https://queridodiario.ok.org.br/doc/1",
                ),
                (
                    "ESTADUAL:MG:ALMG-500",
                    "ALMG-500",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "500",
                    2026,
                    "2026-12-04",
                    "Autoriza reajuste de 10% na tarifa de água e saneamento em Minas Gerais.",
                    "Em pauta",
                    "https://www.almg.gov.br/projetos/500",
                ),
            ],
        )

        # 2 votações (CAMARA:1001-7 com maior repercussão/severidade; SENADO:2002-1 mais recente)
        con.executemany(
            """
            INSERT INTO fato_votacao (
                votacao_id, ato_id, codigo_ibge, esfera, fonte, orgao,
                data_votacao, descricao, aprovacao, resultado,
                votos_sim, votos_nao, votos_outros, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "CAMARA:1001-7",
                    "CAMARA:1001",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "PLEN",
                    "2026-12-03",
                    "Aprovado o Requerimento de Urgência (Art. 155 do RICD).",
                    1,
                    "APROVADO",
                    320,
                    45,
                    5,
                    "https://dadosabertos.camara.leg.br/api/v2/votacoes/1001-7",
                ),
                (
                    "SENADO:2002-1",
                    "SENADO:2002",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "SF",
                    "2026-12-05",
                    "Votação nominal do substitutivo sobre preservação hídrica.",
                    1,
                    "APROVADO",
                    52,
                    14,
                    1,
                    "https://legis.senado.leg.br/votacoes/2002-1",
                ),
            ],
        )

        con.execute(
            """
            INSERT INTO fato_votacao_proposicao VALUES (
                'CAMARA:1001-7', 'CAMARA:1001', 'Aprovado requerimento de urgência em plenário'
            )
            """
        )

        # Temas: inclui 'Água' ('agua') + 'Meio Ambiente' ('meio-ambiente') no mesmo ato
        # para testar pareamento slug <-> nome sem desalinhamento UTF-8.
        con.executemany(
            "INSERT INTO fato_ato_tema VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("CAMARA:1001", "56", "Saúde", "saude", "CAMARA_OFICIAL", 2),
                (
                    "CAMARA:1001",
                    "saude_educacao",
                    "Saúde e Educação",
                    "saude-e-educacao",
                    "KEYWORD_ENGINE",
                    3,
                ),
                ("SENADO:2002", "901", "Água", "agua", "SENADO_OFICIAL", 2),
                ("SENADO:2002", "902", "Meio Ambiente", "meio-ambiente", "SENADO_OFICIAL", 1),
                ("QUERIDO_DIARIO:3170206:2026-12-01:1", "56", "Saúde", "saude", "KEYWORD_ENGINE", 1),
                ("ESTADUAL:MG:ALMG-500", "901", "Água", "agua", "KEYWORD_ENGINE", 2),
                ("ESTADUAL:MG:ALMG-500", "40", "Economia", "economia", "KEYWORD_ENGINE", 1),
            ],
        )

        # Alertas:
        # - VOT:CAMARA:1001-7 -> 2 alertas (ALTA + CRITICA -> severidade CRITICA)
        # - VOT:SENADO:2002-1 -> 1 alerta MEDIA
        # - ATO:ESTADUAL:MG:ALMG-500 -> 1 alerta ALTA
        # - ATO:QUERIDO_DIARIO:... -> sem alertas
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
                    "[PL 100/2026] Medicamentos no SUS",
                    "2026-12-03T12:00:00",
                    False,
                ),
                (
                    "ALT-2",
                    "CAMARA:1001",
                    "CAMARA:1001-7",
                    "BR",
                    "requerimento de urgência",
                    "constitucional_urgencia",
                    "CRITICA",
                    "[PL 100/2026] Requerimento de urgência aprovado",
                    "2026-12-03T12:01:00",
                    False,
                ),
                (
                    "ALT-3",
                    "SENADO:2002",
                    "SENADO:2002-1",
                    "BR",
                    "orçamento",
                    "orcamento_fiscal",
                    "MEDIA",
                    "[PL 55/2026] Orçamento para preservação hídrica",
                    "2026-12-05T10:00:00",
                    False,
                ),
                (
                    "ALT-4",
                    "ESTADUAL:MG:ALMG-500",
                    None,
                    "31",
                    "tarifa",
                    "economia_tarifas",
                    "ALTA",
                    "[PL 500/2026] Reajuste de 10% em Minas Gerais",
                    "2026-12-04T09:00:00",
                    False,
                ),
            ],
        )

        # Enriquecimento cidadão com notas_glossario apenas em CAMARA:1001
        notas_json = json.dumps(
            [
                {
                    "id": "requerimento_urgencia",
                    "termo": "Requerimento de Urgência (Art. 155)",
                    "categoria": "RITO",
                    "resumo_curto": "Acelera a tramitação direto para o Plenário.",
                    "explicacao_cidada": "Dispensa etapas nas comissões para votar mais rápido.",
                    "trecho_detectado": "Requerimento de Urgência",
                },
                {
                    "id": "plenario",
                    "termo": "Plenário",
                    "categoria": "ORGAO",
                    "resumo_curto": "Instância máxima de votação da casa legislativa.",
                    "explicacao_cidada": "Reúne todos os parlamentares para decisão final.",
                    "trecho_detectado": "Plenário",
                },
            ],
            ensure_ascii=False,
        )
        con.execute(
            """
            INSERT INTO fato_ato_enriquecimento VALUES (
                'CAMARA:1001',
                'hash-camara-1001',
                'Mais medicamentos gratuitos no SUS (PL 100/2026)',
                'Amplia o acesso da população a remédios distribuídos na rede pública.',
                ['medicamento', 'sus', 'saúde pública'],
                CAST(? AS JSON),
                'gemini-2.5-flash',
                '2026-12-03T13:00:00'
            )
            """,
            [notas_json],
        )

        # Menções geográficas
        con.executemany(
            "INSERT INTO fato_mencao_geografica VALUES (?, ?, ?, ?)",
            [
                ("VOTACAO", "CAMARA:1001-7", "BR", "DIRETO"),
                ("VOTACAO", "CAMARA:1001-7", "31", "MENCAO_TEXTUAL"),
                ("VOTACAO", "CAMARA:1001-7", "35", "MENCAO_TEXTUAL"),
                ("VOTACAO", "SENADO:2002-1", "BR", "DIRETO"),
                ("ATO", "QUERIDO_DIARIO:3170206:2026-12-01:1", "3170206", "DIRETO"),
                ("ATO", "ESTADUAL:MG:ALMG-500", "31", "DIRETO"),
            ],
        )

    return db_path


@pytest.fixture
def client_eventos(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[TestClient]:
    """Fornece TestClient com app configurada contra DuckDB temporário read-only."""
    db_path = _criar_duckdb_cenario_eventos(tmp_path / "eventos.duckdb")
    settings_path = _escrever_settings_teste(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        yield client


@pytest.mark.unit
def test_listar_eventos_padrao_e_contratos(client_eventos: TestClient) -> None:
    resp = client_eventos.get("/api/v1/eventos")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("application/json")
    payload = RespostaPaginada[EventoResumoSchema].model_validate(resp.json())

    assert payload.paginacao.total == 4
    assert payload.paginacao.limit == 20
    assert payload.paginacao.offset == 0
    assert payload.paginacao.tem_proxima is False
    assert payload.paginacao.tem_anterior is False

    # Ordenação padrão: data_desc
    ids = [item.evento_id for item in payload.itens]
    assert ids == [
        "VOT:SENADO:2002-1",
        "ATO:ESTADUAL:MG:ALMG-500",
        "VOT:CAMARA:1001-7",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    ]

    # Placar presente em VOTACAO e None em ATO
    por_id = {item.evento_id: item for item in payload.itens}
    vot_camara = por_id["VOT:CAMARA:1001-7"]
    assert vot_camara.placar is not None
    assert vot_camara.placar.votos_sim == 320
    assert vot_camara.placar.votos_nao == 45
    assert vot_camara.placar.votos_outros == 5
    assert vot_camara.placar.total_votos == 370
    assert vot_camara.placar.resultado == "APROVADO"
    assert vot_camara.severidade == "CRITICA"
    assert vot_camara.estagio_evento == "VOTADO"
    assert vot_camara.casa_slug == "camara-dos-deputados"
    assert set(vot_camara.ufs_relacionadas) == {"BR", "MG", "SP"}

    ato_municipal = por_id["ATO:QUERIDO_DIARIO:3170206:2026-12-01:1"]
    assert ato_municipal.placar is None
    assert ato_municipal.estagio_evento == "EM_TRAMITACAO"
    assert ato_municipal.casa_slug == "diario-oficial-uberlandia"
    assert ato_municipal.sigla_uf == "MG"
    assert ato_municipal.relevancia_regional == 2


@pytest.mark.unit
def test_listar_eventos_filtros_individuais_e_combinados(client_eventos: TestClient) -> None:
    # Tópico (aceita acento/maiúsculas normalizando para slug)
    resp_topico = client_eventos.get("/api/v1/eventos", params={"topico": "Saúde"})
    assert resp_topico.status_code == 200
    dados_topico = RespostaPaginada[EventoResumoSchema].model_validate(resp_topico.json())
    assert dados_topico.paginacao.total == 2
    assert {item.evento_id for item in dados_topico.itens} == {
        "VOT:CAMARA:1001-7",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    }

    # Esfera (case-insensitive)
    resp_esfera = client_eventos.get("/api/v1/eventos", params={"esfera": "municipal"})
    assert resp_esfera.status_code == 200
    dados_esfera = RespostaPaginada[EventoResumoSchema].model_validate(resp_esfera.json())
    assert [i.evento_id for i in dados_esfera.itens] == [
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1"
    ]

    # UF MG: inclui estadual, municipal e federal que menciona MG
    resp_uf_mg = client_eventos.get("/api/v1/eventos", params={"uf": "mg"})
    assert resp_uf_mg.status_code == 200
    dados_uf_mg = RespostaPaginada[EventoResumoSchema].model_validate(resp_uf_mg.json())
    assert dados_uf_mg.paginacao.total == 3
    assert {item.evento_id for item in dados_uf_mg.itens} == {
        "VOT:CAMARA:1001-7",
        "ATO:ESTADUAL:MG:ALMG-500",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    }

    # UF SP: encontra apenas votação federal com menção textual a SP (código 35)
    resp_uf_sp = client_eventos.get("/api/v1/eventos", params={"uf": "SP"})
    assert resp_uf_sp.status_code == 200
    dados_uf_sp = RespostaPaginada[EventoResumoSchema].model_validate(resp_uf_sp.json())
    assert [i.evento_id for i in dados_uf_sp.itens] == ["VOT:CAMARA:1001-7"]

    # codigo_ibge municipal e mencionado
    resp_ibge_mun = client_eventos.get("/api/v1/eventos", params={"codigo_ibge": "3170206"})
    assert resp_ibge_mun.status_code == 200
    assert [i["evento_id"] for i in resp_ibge_mun.json()["itens"]] == [
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1"
    ]

    resp_ibge_sp = client_eventos.get("/api/v1/eventos", params={"codigo_ibge": "35"})
    assert resp_ibge_sp.status_code == 200
    assert [i["evento_id"] for i in resp_ibge_sp.json()["itens"]] == ["VOT:CAMARA:1001-7"]

    # Severidade
    resp_sev = client_eventos.get("/api/v1/eventos", params={"severidade": "alta"})
    assert resp_sev.status_code == 200
    assert [i["evento_id"] for i in resp_sev.json()["itens"]] == ["ATO:ESTADUAL:MG:ALMG-500"]

    # Intervalo de datas inclusivo
    resp_datas = client_eventos.get(
        "/api/v1/eventos",
        params={"data_inicio": "2026-12-02", "data_fim": "2026-12-04"},
    )
    assert resp_datas.status_code == 200
    assert [i["evento_id"] for i in resp_datas.json()["itens"]] == [
        "ATO:ESTADUAL:MG:ALMG-500",
        "VOT:CAMARA:1001-7",
    ]

    # Estágio de tramitação (case-insensitive)
    resp_votado = client_eventos.get("/api/v1/eventos", params={"estagio": "votado"})
    assert resp_votado.status_code == 200
    assert {i["evento_id"] for i in resp_votado.json()["itens"]} == {
        "VOT:CAMARA:1001-7",
        "VOT:SENADO:2002-1",
    }

    resp_tram = client_eventos.get("/api/v1/eventos", params={"estagio": "EM_TRAMITACAO"})
    assert resp_tram.status_code == 200
    assert {i["evento_id"] for i in resp_tram.json()["itens"]} == {
        "ATO:ESTADUAL:MG:ALMG-500",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    }

    resp_pauta = client_eventos.get("/api/v1/eventos", params={"estagio": "PAUTADO"})
    assert resp_pauta.status_code == 200
    assert resp_pauta.json()["itens"] == []

    # Casa legislativa por slug (com normalização de acentos e maiúsculas)
    resp_casa = client_eventos.get("/api/v1/eventos", params={"casa": "Câmara dos Deputados"})
    assert resp_casa.status_code == 200
    assert [i["evento_id"] for i in resp_casa.json()["itens"]] == ["VOT:CAMARA:1001-7"]

    resp_casa_mun = client_eventos.get(
        "/api/v1/eventos", params={"casa": "diario-oficial-uberlandia"}
    )
    assert resp_casa_mun.status_code == 200
    assert [i["evento_id"] for i in resp_casa_mun.json()["itens"]] == [
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1"
    ]

    # Filtros combinados
    resp_comb = client_eventos.get(
        "/api/v1/eventos",
        params={
            "topico": "saude-e-educacao",
            "esfera": "FEDERAL",
            "uf": "MG",
            "codigo_ibge": "31",
            "severidade": "CRITICA",
            "estagio": "VOTADO",
            "casa": "camara-dos-deputados",
            "data_inicio": "2026-12-01",
            "data_fim": "2026-12-05",
            "q": "remedios sus",
        },
    )
    assert resp_comb.status_code == 200
    dados_comb = RespostaPaginada[EventoResumoSchema].model_validate(resp_comb.json())
    assert dados_comb.paginacao.total == 1
    assert [i.evento_id for i in dados_comb.itens] == ["VOT:CAMARA:1001-7"]


@pytest.mark.unit
def test_listar_eventos_busca_sem_acentos_espacos_e_escape_like(
    client_eventos: TestClient,
) -> None:
    # Busca sem acento encontra "Uberlândia"
    resp_ub = client_eventos.get("/api/v1/eventos", params={"q": "uberlandia"})
    assert resp_ub.status_code == 200
    assert [i["evento_id"] for i in resp_ub.json()["itens"]] == [
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1"
    ]

    # Busca com acento e maiúsculas encontra termo sem acento / acentuado
    resp_orc = client_eventos.get("/api/v1/eventos", params={"q": "ORÇAMENTO hídrica"})
    assert resp_orc.status_code == 200
    assert [i["evento_id"] for i in resp_orc.json()["itens"]] == ["VOT:SENADO:2002-1"]

    # Busca multi-termo não adjacente (AND entre termos)
    resp_multi = client_eventos.get("/api/v1/eventos", params={"q": "medicamentos urgencia"})
    assert resp_multi.status_code == 200
    assert [i["evento_id"] for i in resp_multi.json()["itens"]] == ["VOT:CAMARA:1001-7"]

    # q composto apenas por espaços em branco é tratado como None (sem filtro)
    resp_espacos = client_eventos.get("/api/v1/eventos", params={"q": "    \t  "})
    assert resp_espacos.status_code == 200
    assert resp_espacos.json()["paginacao"]["total"] == 4

    # Escape seguro de curingas SQL LIKE ('%' literal)
    resp_pct = client_eventos.get("/api/v1/eventos", params={"q": "10%"})
    assert resp_pct.status_code == 200
    assert [i["evento_id"] for i in resp_pct.json()["itens"]] == ["ATO:ESTADUAL:MG:ALMG-500"]

    resp_so_pct = client_eventos.get("/api/v1/eventos", params={"q": "%"})
    assert resp_so_pct.status_code == 200
    assert [i["evento_id"] for i in resp_so_pct.json()["itens"]] == ["ATO:ESTADUAL:MG:ALMG-500"]


@pytest.mark.unit
def test_listar_eventos_ordenacoes_whitelist(client_eventos: TestClient) -> None:
    resp_data = client_eventos.get("/api/v1/eventos", params={"ordenar_por": "data_desc"})
    assert [i["evento_id"] for i in resp_data.json()["itens"]] == [
        "VOT:SENADO:2002-1",
        "ATO:ESTADUAL:MG:ALMG-500",
        "VOT:CAMARA:1001-7",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    ]

    resp_sev = client_eventos.get("/api/v1/eventos", params={"ordenar_por": "severidade_desc"})
    assert [i["evento_id"] for i in resp_sev.json()["itens"]] == [
        "VOT:CAMARA:1001-7",
        "ATO:ESTADUAL:MG:ALMG-500",
        "VOT:SENADO:2002-1",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    ]

    resp_rep = client_eventos.get("/api/v1/eventos", params={"ordenar_por": "repercussao_desc"})
    assert [i["evento_id"] for i in resp_rep.json()["itens"]] == [
        "VOT:CAMARA:1001-7",
        "VOT:SENADO:2002-1",
        "ATO:ESTADUAL:MG:ALMG-500",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
    ]

    resp_reg = client_eventos.get("/api/v1/eventos", params={"ordenar_por": "relevancia_regional"})
    assert [i["evento_id"] for i in resp_reg.json()["itens"]] == [
        "ATO:ESTADUAL:MG:ALMG-500",
        "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1",
        "VOT:CAMARA:1001-7",
        "VOT:SENADO:2002-1",
    ]


@pytest.mark.unit
def test_listar_eventos_paginacao_limit_offset_total_real(client_eventos: TestClient) -> None:
    p1 = RespostaPaginada[EventoResumoSchema].model_validate(
        client_eventos.get("/api/v1/eventos", params={"limit": 2, "offset": 0}).json()
    )
    assert p1.paginacao.total == 4
    assert p1.paginacao.limit == 2
    assert p1.paginacao.offset == 0
    assert p1.paginacao.tem_proxima is True
    assert p1.paginacao.tem_anterior is False
    assert len(p1.itens) == 2

    p2 = RespostaPaginada[EventoResumoSchema].model_validate(
        client_eventos.get("/api/v1/eventos", params={"limit": 2, "offset": 2}).json()
    )
    assert p2.paginacao.total == 4
    assert p2.paginacao.tem_proxima is False
    assert p2.paginacao.tem_anterior is True
    assert len(p2.itens) == 2
    assert {i.evento_id for i in p1.itens}.isdisjoint({i.evento_id for i in p2.itens})

    # offset além do total deve preservar total real
    p3 = RespostaPaginada[EventoResumoSchema].model_validate(
        client_eventos.get("/api/v1/eventos", params={"limit": 2, "offset": 10}).json()
    )
    assert p3.paginacao.total == 4
    assert p3.itens == []
    assert p3.paginacao.tem_proxima is False
    assert p3.paginacao.tem_anterior is True


@pytest.mark.unit
def test_obter_evento_detalhe_com_dois_pontos_glossario_e_404(
    client_eventos: TestClient,
) -> None:
    # 1. ID real de votação com dois pontos + notas_glossario parseado
    resp_vot = client_eventos.get("/api/v1/eventos/VOT:CAMARA:1001-7")
    assert resp_vot.status_code == 200
    detalhe_vot = EventoDetalheSchema.model_validate(resp_vot.json())
    assert detalhe_vot.evento_id == "VOT:CAMARA:1001-7"
    assert detalhe_vot.tipo_evento == "VOTACAO"
    assert detalhe_vot.rotulo_oficial == "PL 100/2026"
    assert detalhe_vot.descricao_efeito == "Aprovado requerimento de urgência em plenário"
    assert detalhe_vot.modelo_llm == "gemini-2.5-flash"
    assert set(detalhe_vot.codigos_ibge_relacionados) == {"BR", "31", "35"}
    assert detalhe_vot.placar is not None
    assert detalhe_vot.placar.total_votos == 370
    assert len(detalhe_vot.notas_glossario) == 2
    assert detalhe_vot.notas_glossario[0].id == "requerimento_urgencia"
    assert detalhe_vot.notas_glossario[0].explicacao_cidada is not None

    # 2. ID real de ato municipal com múltiplos dois pontos e sem enriquecimento
    resp_ato = client_eventos.get("/api/v1/eventos/ATO:QUERIDO_DIARIO:3170206:2026-12-01:1")
    assert resp_ato.status_code == 200
    detalhe_ato = EventoDetalheSchema.model_validate(resp_ato.json())
    assert detalhe_ato.evento_id == "ATO:QUERIDO_DIARIO:3170206:2026-12-01:1"
    assert detalhe_ato.tipo_evento == "ATO"
    assert detalhe_ato.placar is None
    assert detalhe_ato.notas_glossario == []
    assert detalhe_ato.ementa_oficial is not None
    assert "Uberlândia" in detalhe_ato.ementa_oficial

    # 3. Evento inexistente -> HTTP 404
    resp_404 = client_eventos.get("/api/v1/eventos/VOT:CAMARA:INEXISTENTE-999")
    assert resp_404.status_code == 404
    assert "não encontrado" in resp_404.json()["detail"].lower()


@pytest.mark.unit
def test_listar_topicos_agregacao_filtros_e_pareamento_acento(
    client_eventos: TestClient,
) -> None:
    # Sem filtros: valida contagem, alertas críticos e pareamento correto 'agua' -> 'Água'
    resp_all = client_eventos.get("/api/v1/topicos")
    assert resp_all.status_code == 200
    topicos = TopicosRespostaSchema.model_validate(resp_all.json())

    assert topicos.total_topicos == 5
    por_slug = {item.slug: item for item in topicos.itens}
    assert por_slug["saude"].nome == "Saúde"
    assert por_slug["saude"].total_eventos == 2
    assert por_slug["saude"].total_alertas_criticos == 1

    # Caso crítico de ordenação UTF-8: 'Água' (U+00C1) vs 'Meio Ambiente' ('M')
    assert por_slug["agua"].nome == "Água"
    assert por_slug["agua"].total_eventos == 2
    assert por_slug["agua"].total_alertas_criticos == 0
    assert por_slug["meio-ambiente"].nome == "Meio Ambiente"
    assert por_slug["meio-ambiente"].total_eventos == 1

    # Ordenação: maior total_eventos, depois maior total_alertas_criticos, depois slug ASC
    assert topicos.itens[0].slug == "saude"
    assert topicos.itens[1].slug == "agua"

    # Filtro por UF=MG (exclui meio-ambiente, que só existe no evento federal sem MG)
    resp_mg = client_eventos.get("/api/v1/topicos", params={"uf": "MG"})
    assert resp_mg.status_code == 200
    topicos_mg = TopicosRespostaSchema.model_validate(resp_mg.json())
    slugs_mg = {item.slug: item.total_eventos for item in topicos_mg.itens}
    assert slugs_mg == {
        "saude": 2,
        "agua": 1,
        "economia": 1,
        "saude-e-educacao": 1,
    }

    # Filtro por esfera=FEDERAL
    resp_fed = client_eventos.get("/api/v1/topicos", params={"esfera": "FEDERAL"})
    assert resp_fed.status_code == 200
    topicos_fed = TopicosRespostaSchema.model_validate(resp_fed.json())
    assert {item.slug for item in topicos_fed.itens} == {
        "agua",
        "meio-ambiente",
        "saude",
        "saude-e-educacao",
    }

    # Filtro combinado UF + esfera
    resp_mg_est = client_eventos.get(
        "/api/v1/topicos",
        params={"uf": "MG", "esfera": "ESTADUAL"},
    )
    assert resp_mg_est.status_code == 200
    topicos_mg_est = TopicosRespostaSchema.model_validate(resp_mg_est.json())
    assert {item.slug for item in topicos_mg_est.itens} == {"agua", "economia"}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("endpoint", "params"),
    [
        ("/api/v1/eventos", {"ordenar_por": "sql_injection"}),
        ("/api/v1/eventos", {"limit": 0}),
        ("/api/v1/eventos", {"limit": 101}),
        ("/api/v1/eventos", {"offset": -1}),
        ("/api/v1/eventos", {"esfera": "INTERNACIONAL"}),
        ("/api/v1/eventos", {"uf": "XX"}),
        ("/api/v1/eventos", {"uf": "MINAS"}),
        ("/api/v1/eventos", {"codigo_ibge": "1234"}),
        ("/api/v1/eventos", {"severidade": "EXTREMA"}),
        ("/api/v1/eventos", {"estagio": "ARQUIVADO"}),
        ("/api/v1/eventos", {"data_inicio": "2026-12-10", "data_fim": "2026-12-01"}),
        ("/api/v1/eventos", {"data_inicio": "nao-e-data"}),
        ("/api/v1/eventos", {"parametro_invalido": "1"}),
        ("/api/v1/topicos", {"uf": "ZZ"}),
        ("/api/v1/topicos", {"esfera": "DISTRITAL"}),
    ],
)
def test_parametros_invalidos_retornam_422(
    client_eventos: TestClient,
    endpoint: str,
    params: dict[str, object],
) -> None:
    resp = client_eventos.get(endpoint, params=params)
    assert resp.status_code == 422


@pytest.mark.unit
def test_todas_rotas_da_aplicacao_sao_funcoes_sincronas_def() -> None:
    rotas_coletadas: list[tuple[str, object]] = []
    for route in app.routes:
        if isinstance(route, APIRoute):
            rotas_coletadas.append((route.path, route.endpoint))
        elif hasattr(route, "effective_route_contexts"):
            for ctx in route.effective_route_contexts():
                rotas_coletadas.append((ctx.path, ctx.endpoint))

    rotas_aplicacao = [
        (path, endpoint)
        for path, endpoint in rotas_coletadas
        if path == "/health" or path.startswith("/api/")
    ]

    caminhos = {path for path, _ in rotas_aplicacao}
    assert {
        "/health",
        "/api/v1/eventos",
        "/api/v1/eventos/{evento_id}",
        "/api/v1/topicos",
        "/api/v1/casas",
        "/api/v1/casas/{casa_slug}",
    }.issubset(caminhos)

    for path, endpoint in rotas_aplicacao:
        assert not inspect.iscoroutinefunction(endpoint), (
            f"Rota '{path}' deve ser declarada como 'def' síncrona para não "
            "bloquear o event loop ao consultar o DuckDB."
        )


@pytest.mark.unit
def test_view_ausente_retorna_503_em_eventos_e_topicos(tmp_path: Path) -> None:
    db_vazio = tmp_path / "sem_view.duckdb"
    duckdb.connect(str(db_vazio)).close()

    settings_path = _escrever_settings_teste(
        tmp_path / "settings.yaml",
        duckdb_path=db_vazio,
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    test_app = create_app(settings_path=settings_path)

    with TestClient(test_app) as client:
        assert client.get("/api/v1/eventos").status_code == 503
        assert client.get("/api/v1/eventos/VOT:CAMARA:1001-7").status_code == 503
        assert client.get("/api/v1/topicos").status_code == 503


@pytest.mark.unit
def test_listar_e_obter_eventos_em_pauta_enriquecidos_e_filtro_canceladas(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = _criar_duckdb_cenario_eventos(tmp_path / "eventos_pauta.duckdb")
    with duckdb.connect(str(db_path)) as con:
        con.executemany(
            """
            INSERT INTO fato_pauta_legislativa (
                pauta_id, fonte, esfera, casa_legislativa, codigo_ibge, orgao,
                ato_id, rotulo_proposicao, titulo_item, ementa_item,
                data_prevista, hora_prevista, situacao, url_origem, atualizado_em
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "CAMARA:7001:1001",
                    "CAMARA",
                    "FEDERAL",
                    "Câmara dos Deputados",
                    "BR",
                    "PLEN",
                    "CAMARA:1001",
                    "PL 100/2026",
                    "Pauta do PL 100/2026",
                    "Amplia a distribuição de medicamentos no SUS.",
                    "2026-12-10",
                    "14:00",
                    "Convocada",
                    "https://dadosabertos.camara.leg.br/api/v2/eventos/7001",
                    "2026-12-07T00:00:00",
                ),
                (
                    "SENADO:2026-12-11:900:ITEM-1",
                    "SENADO",
                    "FEDERAL",
                    "Senado Federal",
                    "BR",
                    "SF",
                    None,
                    "PEC 12/2026",
                    "Sessão deliberativa da PEC 12/2026",
                    "Discute reforma tributária no Senado.",
                    "2026-12-11",
                    "16:00",
                    "Prevista",
                    "https://www25.senado.leg.br/web/atividade/sessao-plenaria",
                    "2026-12-07T00:00:00",
                ),
                (
                    "CAMARA:7002:CANCELADA",
                    "CAMARA",
                    "FEDERAL",
                    "Câmara dos Deputados",
                    "BR",
                    "CCJC",
                    None,
                    "PL 888/2026",
                    "Reunião cancelada",
                    "Não deve aparecer em PAUTADO.",
                    "2026-12-12",
                    "09:00",
                    "Cancelada",
                    "https://dadosabertos.camara.leg.br/api/v2/eventos/7002",
                    "2026-12-07T00:00:00",
                ),
            ],
        )

    settings_path = _escrever_settings_teste(
        tmp_path / "settings_pauta.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        # 1. Filtro estagio=PAUTADO e case-insensitive 'pautado'
        resp_upper = client.get("/api/v1/eventos", params={"estagio": "PAUTADO"})
        assert resp_upper.status_code == 200
        dados = RespostaPaginada[EventoResumoSchema].model_validate(resp_upper.json())
        assert dados.paginacao.total == 2
        assert [item.evento_id for item in dados.itens] == [
            "PAUTA:SENADO:2026-12-11:900:ITEM-1",
            "PAUTA:CAMARA:7001:1001",
        ]

        resp_lower = client.get("/api/v1/eventos", params={"estagio": "pautado"})
        assert resp_lower.status_code == 200
        assert [i["evento_id"] for i in resp_lower.json()["itens"]] == [
            "PAUTA:SENADO:2026-12-11:900:ITEM-1",
            "PAUTA:CAMARA:7001:1001",
        ]

        por_id = {item.evento_id: item for item in dados.itens}
        camara_pauta = por_id["PAUTA:CAMARA:7001:1001"]
        assert camara_pauta.tipo_evento == "PAUTA"
        assert camara_pauta.estagio_evento == "PAUTADO"
        assert camara_pauta.placar is None
        assert camara_pauta.casa_legislativa == "Câmara dos Deputados"
        assert camara_pauta.casa_slug == "camara-dos-deputados"
        assert camara_pauta.titulo_amigavel == "Mais medicamentos gratuitos no SUS (PL 100/2026)"
        assert "saude" in camara_pauta.topicos_slugs

        senado_pauta = por_id["PAUTA:SENADO:2026-12-11:900:ITEM-1"]
        assert senado_pauta.tipo_evento == "PAUTA"
        assert senado_pauta.estagio_evento == "PAUTADO"
        assert senado_pauta.placar is None
        assert senado_pauta.casa_legislativa == "Senado Federal"
        assert senado_pauta.casa_slug == "senado-federal"

        # 2. Detalhe de pauta enriquecida via ato_id
        resp_det = client.get("/api/v1/eventos/PAUTA:CAMARA:7001:1001")
        assert resp_det.status_code == 200
        detalhe = EventoDetalheSchema.model_validate(resp_det.json())
        assert detalhe.tipo_evento == "PAUTA"
        assert detalhe.estagio_evento == "PAUTADO"
        assert detalhe.placar is None
        assert len(detalhe.notas_glossario) == 2

        # 3. Reunião cancelada não exposta na API
        resp_cancelada = client.get("/api/v1/eventos/PAUTA:CAMARA:7002:CANCELADA")
        assert resp_cancelada.status_code == 404
