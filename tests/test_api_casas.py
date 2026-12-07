"""Testes offline dos endpoints de Casas Legislativas (`/api/v1/casas`, `/api/v1/casas/{slug}`)."""

from __future__ import annotations

import inspect
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from src.api.dependencies import get_db
from src.api.main import app, create_app
from src.api.schemas import CasaDetalheSchema, CasasRespostaSchema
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
            "titulo": "Monitor API Casas Teste",
            "versao": "0.5.0-test",
            "cors_origins": ["http://localhost:8080"],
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


def _criar_duckdb_cenario_casas(db_path: Path) -> Path:
    """Cria DuckDB Gold isolado com múltiplas Casas, placares Câmara/Senado e menções UFs."""
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)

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

        # Atos distribuídos entre 4 Casas:
        # - Câmara dos Deputados (FEDERAL, BR): 1 votação aprovada (2 alertas, 1 CRITICA),
        #   1 votação rejeitada, 1 ato em tramitação (com situacao='APROVADO' para provar que
        #   total_aprovados exige estagio_evento='VOTADO') -> 3 eventos.
        # - Senado Federal (FEDERAL, BR): 1 votação com resultado 'A' e 1 votação com 'R' -> 2 eventos.
        # - Diário Oficial - Uberlândia (MUNICIPAL, MG): 1 ato em tramitação -> 1 evento.
        # - Assembleia Legislativa de MG (ESTADUAL, MG): 1 ato em tramitação (ALTA) -> 1 evento.
        con.executemany(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "CAMARA:1",
                    "1",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "10",
                    2026,
                    "2026-12-01",
                    "Amplia distribuição de remédios no SUS com impacto em Minas Gerais.",
                    "Em tramitação",
                    "https://camara.example/1",
                ),
                (
                    "CAMARA:2",
                    "2",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "20",
                    2026,
                    "2026-12-02",
                    "Altera alíquota de tributos federais.",
                    "Arquivado",
                    "https://camara.example/2",
                ),
                (
                    "CAMARA:3",
                    "3",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Camara dos Deputados",  # variação sem acento -> mesmo casa_slug!
                    "PL",
                    "30",
                    2026,
                    "2026-12-04",
                    "Novo marco de transparência orçamentária.",
                    "APROVADO",  # ato sem votação -> NÃO deve contar em total_aprovados!
                    "https://camara.example/3",
                ),
                (
                    "SENADO:1",
                    "S1",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "Senado Federal",
                    "PL",
                    "100",
                    2026,
                    "2026-12-03",
                    "Diretrizes hídricas nacionais.",
                    "Aprovado",
                    "https://senado.example/1",
                ),
                (
                    "SENADO:2",
                    "S2",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "Senado Federal",
                    "PL",
                    "101",
                    2026,
                    "2026-12-05",
                    "Regras de licenciamento ambiental.",
                    "Rejeitado",
                    "https://senado.example/2",
                ),
                (
                    "QD:1",
                    "Q1",
                    "3170206",
                    "MUNICIPAL",
                    "QUERIDO_DIARIO",
                    "Diário Oficial - Uberlândia",
                    "DIARIO_OFICIAL",
                    "1",
                    2026,
                    "2026-12-02",
                    "Reforma de postos de saúde em Uberlândia.",
                    "PUBLICADO",
                    "https://qd.example/1",
                ),
                (
                    "ALMG:1",
                    "A1",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "500",
                    2026,
                    "2026-12-03",
                    "Tarifa de saneamento estadual em Minas Gerais.",
                    "Em tramitação",
                    "https://almg.example/1",
                ),
            ],
        )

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
                    "CAMARA:V1",
                    "CAMARA:1",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "PLEN",
                    "2026-12-03",
                    "Aprovado o requerimento de urgência.",
                    1,
                    "APROVADO",
                    310,
                    40,
                    2,
                    "https://camara.example/v1",
                ),
                (
                    "CAMARA:V2",
                    "CAMARA:2",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "PLEN",
                    "2026-12-02",
                    "Rejeitado o substitutivo tributário.",
                    0,
                    "REJEITADO",
                    120,
                    250,
                    5,
                    "https://camara.example/v2",
                ),
                (
                    "SENADO:V1",
                    "SENADO:1",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "SF",
                    "2026-12-03",
                    "Votação nominal aprovada.",
                    1,
                    "A",  # formato curto do Senado
                    50,
                    12,
                    1,
                    "https://senado.example/v1",
                ),
                (
                    "SENADO:V2",
                    "SENADO:2",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "SF",
                    "2026-12-05",
                    "Votação nominal rejeitada.",
                    0,
                    "R",  # formato curto do Senado
                    18,
                    48,
                    0,
                    "https://senado.example/v2",
                ),
            ],
        )

        con.executemany(
            "INSERT INTO fato_ato_tema VALUES (?, ?, ?, ?, ?, ?)",
            [
                ("CAMARA:1", "56", "Saúde", "saude", "CAMARA_OFICIAL", 2),
                ("CAMARA:1", "40", "Economia", "economia", "CAMARA_OFICIAL", 1),
                ("CAMARA:2", "40", "Economia", "economia", "CAMARA_OFICIAL", 2),
                ("CAMARA:3", "40", "Economia", "economia", "KEYWORD_ENGINE", 1),
                ("SENADO:1", "901", "Água", "agua", "SENADO_OFICIAL", 2),
                ("SENADO:2", "902", "Meio Ambiente", "meio-ambiente", "SENADO_OFICIAL", 1),
                ("QD:1", "56", "Saúde", "saude", "KEYWORD_ENGINE", 1),
                ("ALMG:1", "901", "Água", "agua", "KEYWORD_ENGINE", 1),
            ],
        )

        # Alertas:
        # - CAMARA:V1 -> 2 alertas (ALTA + CRITICA -> 1 evento crítico, soma total_alertas=2)
        # - CAMARA:3 -> 1 alerta CRITICA (2º evento crítico da Câmara, soma total_alertas=3)
        # - ALMG:1 -> 1 alerta ALTA
        con.executemany(
            """
            INSERT INTO fato_alerta (
                alerta_id, ato_id, votacao_id, codigo_ibge,
                palavra_chave, categoria, severidade, trecho, criado_em, enviado
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "ALT-C1",
                    "CAMARA:1",
                    "CAMARA:V1",
                    "BR",
                    "sus",
                    "saude_educacao",
                    "ALTA",
                    "SUS",
                    "2026-12-03T10:00:00",
                    False,
                ),
                (
                    "ALT-C2",
                    "CAMARA:1",
                    "CAMARA:V1",
                    "BR",
                    "urgência",
                    "constitucional_urgencia",
                    "CRITICA",
                    "Urgência",
                    "2026-12-03T10:01:00",
                    False,
                ),
                (
                    "ALT-C3",
                    "CAMARA:3",
                    None,
                    "BR",
                    "orçamento",
                    "orcamento_fiscal",
                    "CRITICA",
                    "Orçamento",
                    "2026-12-04T11:00:00",
                    False,
                ),
                (
                    "ALT-A1",
                    "ALMG:1",
                    None,
                    "31",
                    "tarifa",
                    "economia_tarifas",
                    "ALTA",
                    "Tarifa",
                    "2026-12-03T09:00:00",
                    False,
                ),
            ],
        )

        # Menção geográfica: CAMARA:V1 (FEDERAL/BR) menciona MG ('31'),
        # mas filtro GET /api/v1/casas?uf=MG NÃO deve retornar Câmara dos Deputados!
        con.executemany(
            "INSERT INTO fato_mencao_geografica VALUES (?, ?, ?, ?)",
            [
                ("VOTACAO", "CAMARA:V1", "BR", "DIRETO"),
                ("VOTACAO", "CAMARA:V1", "31", "MENCAO_TEXTUAL"),
                ("ATO", "QD:1", "3170206", "DIRETO"),
                ("ATO", "ALMG:1", "31", "DIRETO"),
            ],
        )

    return db_path


@pytest.fixture
def client_casas(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[TestClient]:
    db_path = _criar_duckdb_cenario_casas(tmp_path / "casas.duckdb")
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
def test_listar_casas_unicidade_slug_metricas_e_filtros_canonicos(
    client_casas: TestClient,
) -> None:
    resp = client_casas.get("/api/v1/casas")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("application/json")

    payload = CasasRespostaSchema.model_validate(resp.json())
    assert payload.total_casas == 4
    slugs = [item.casa_slug for item in payload.itens]
    assert len(slugs) == len(set(slugs))  # unicidade estrita por casa_slug

    # Ordenação: total_eventos DESC, total_alertas DESC, casa_slug ASC
    assert slugs == [
        "camara-dos-deputados",
        "senado-federal",
        "assembleia-legislativa-de-mg",
        "diario-oficial-uberlandia",
    ]

    por_slug = {item.casa_slug: item for item in payload.itens}

    # Câmara: 2 votações (1 aprovada, 1 rejeitada) + 1 ato em tramitação (situacao='APROVADO'
    # não deve inflar total_aprovados!); 3 alertas no total, 2 eventos críticos
    camara = por_slug["camara-dos-deputados"]
    assert camara.casa_legislativa == "Câmara dos Deputados"  # moda (2 vs 1 sem acento)
    assert camara.esfera == "FEDERAL"
    assert camara.sigla_uf == "BR"
    assert camara.total_eventos == 3
    assert camara.total_votacoes == 2
    assert camara.total_aprovados == 1
    assert camara.total_rejeitados == 1
    assert camara.total_em_tramitacao == 1
    assert camara.total_em_pauta == 0
    assert camara.total_alertas == 3
    assert camara.total_alertas_criticos == 2
    assert str(camara.ultimo_evento_em) == "2026-12-04"

    # Senado: resultados curtos 'A' e 'R' contabilizados corretamente
    senado = por_slug["senado-federal"]
    assert senado.esfera == "FEDERAL"
    assert senado.sigla_uf == "BR"
    assert senado.total_eventos == 2
    assert senado.total_votacoes == 2
    assert senado.total_aprovados == 1
    assert senado.total_rejeitados == 1
    assert senado.total_em_tramitacao == 0
    assert senado.total_em_pauta == 0
    assert senado.total_alertas == 0
    assert senado.total_alertas_criticos == 0

    # Filtro por UF canônica (MG): NÃO deve incluir Câmara dos Deputados mesmo com menção MG
    resp_mg = client_casas.get("/api/v1/casas", params={"uf": "mg"})
    assert resp_mg.status_code == 200
    casas_mg = CasasRespostaSchema.model_validate(resp_mg.json())
    assert [c.casa_slug for c in casas_mg.itens] == [
        "assembleia-legislativa-de-mg",
        "diario-oficial-uberlandia",
    ]

    # Filtro por esfera canônica
    resp_fed = client_casas.get("/api/v1/casas", params={"esfera": "federal"})
    assert resp_fed.status_code == 200
    casas_fed = CasasRespostaSchema.model_validate(resp_fed.json())
    assert [c.casa_slug for c in casas_fed.itens] == [
        "camara-dos-deputados",
        "senado-federal",
    ]

    # Filtro combinado esfera + uf
    resp_mun_mg = client_casas.get(
        "/api/v1/casas",
        params={"esfera": "MUNICIPAL", "uf": "MG"},
    )
    assert resp_mun_mg.status_code == 200
    casas_mun_mg = CasasRespostaSchema.model_validate(resp_mun_mg.json())
    assert [c.casa_slug for c in casas_mun_mg.itens] == ["diario-oficial-uberlandia"]


@pytest.mark.unit
def test_obter_casa_detalhe_top_topicos_normalizacao_e_404(
    client_casas: TestClient,
) -> None:
    # Busca por slug canônico
    resp = client_casas.get("/api/v1/casas/camara-dos-deputados")
    assert resp.status_code == 200
    detalhe = CasaDetalheSchema.model_validate(resp.json())
    assert detalhe.casa_slug == "camara-dos-deputados"
    assert detalhe.total_eventos == 3
    assert [t.slug for t in detalhe.top_topicos] == ["economia", "saude"]
    assert detalhe.top_topicos[0].nome == "Economia"
    assert detalhe.top_topicos[0].total_eventos == 3
    assert detalhe.top_topicos[0].total_alertas_criticos == 2
    assert detalhe.top_topicos[1].total_eventos == 1
    assert detalhe.top_topicos[1].total_alertas_criticos == 1

    # Normalização de maiúsculas/acentos na rota
    resp_norm = client_casas.get("/api/v1/casas/Câmara dos Deputados")
    assert resp_norm.status_code == 200
    assert resp_norm.json()["casa_slug"] == "camara-dos-deputados"

    # Casa inexistente -> HTTP 404
    resp_404 = client_casas.get("/api/v1/casas/casa-inexistente")
    assert resp_404.status_code == 404
    assert "não encontrada" in resp_404.json()["detail"].lower()


@pytest.mark.unit
@pytest.mark.parametrize(
    "params",
    [
        {"esfera": "INTERNACIONAL"},
        {"uf": "ZZ"},
        {"parametro_invalido": "1"},
    ],
)
def test_casas_parametros_invalidos_retornam_422(
    client_casas: TestClient,
    params: dict[str, object],
) -> None:
    resp = client_casas.get("/api/v1/casas", params=params)
    assert resp.status_code == 422


@pytest.mark.unit
def test_casas_view_ausente_retorna_503_openapi_e_rotas_sincronas(tmp_path: Path) -> None:
    db_vazio = tmp_path / "sem_view.duckdb"
    duckdb.connect(str(db_vazio)).close()

    settings_path = _escrever_settings_teste(
        tmp_path / "settings.yaml",
        duckdb_path=db_vazio,
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    test_app = create_app(settings_path=settings_path)

    with TestClient(test_app) as client:
        assert client.get("/api/v1/casas").status_code == 503
        assert client.get("/api/v1/casas/camara-dos-deputados").status_code == 503

        spec = client.get("/openapi.json").json()
        assert "/api/v1/casas" in spec["paths"]
        assert "/api/v1/casas/{casa_slug}" in spec["paths"]
        assert "Casas" in spec["paths"]["/api/v1/casas"]["get"]["tags"]
        assert "Casas" in spec["paths"]["/api/v1/casas/{casa_slug}"]["get"]["tags"]

    rotas_casas: list[tuple[str, object]] = []
    for route in test_app.routes:
        if isinstance(route, APIRoute) and route.path.startswith("/api/v1/casas"):
            rotas_casas.append((route.path, route.endpoint))
        elif hasattr(route, "effective_route_contexts"):
            for ctx in route.effective_route_contexts():
                if ctx.path.startswith("/api/v1/casas"):
                    rotas_casas.append((ctx.path, ctx.endpoint))
    assert {path for path, _ in rotas_casas} == {
        "/api/v1/casas",
        "/api/v1/casas/{casa_slug}",
    }
    for path, endpoint in rotas_casas:
        assert not inspect.iscoroutinefunction(endpoint), (
            f"Rota '{path}' deve ser declarada como 'def' síncrona."
        )


@pytest.mark.unit
def test_listar_e_obter_casas_reflete_total_em_pauta_e_ignora_canceladas(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = _criar_duckdb_cenario_casas(tmp_path / "casas_pautas.duckdb")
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
                    "CAMARA:7101:1",
                    "CAMARA",
                    "FEDERAL",
                    "Câmara dos Deputados",
                    "BR",
                    "PLEN",
                    "CAMARA:1",
                    "PL 10/2026",
                    "Pauta 1 da Câmara",
                    "Discussão sobre SUS.",
                    "2026-12-10",
                    "14:00",
                    "Convocada",
                    "https://camara.example/evento/7101",
                    "2026-12-07T00:00:00",
                ),
                (
                    "CAMARA:7102:ITEM-1",
                    "CAMARA",
                    "FEDERAL",
                    "Câmara dos Deputados",
                    "BR",
                    "CCJC",
                    None,
                    "PL 40/2026",
                    "Pauta 2 da Câmara",
                    "Discussão na CCJC.",
                    "2026-12-09",
                    "10:00",
                    "Prevista",
                    "https://camara.example/evento/7102",
                    "2026-12-07T00:00:00",
                ),
                (
                    "CAMARA:7103:CANCELADA",
                    "CAMARA",
                    "FEDERAL",
                    "Câmara dos Deputados",
                    "BR",
                    "PLEN",
                    None,
                    "PL 99/2026",
                    "Sessão cancelada da Câmara",
                    "Não deve contar em total_em_pauta.",
                    "2026-12-15",
                    "15:00",
                    "Cancelada",
                    "https://camara.example/evento/7103",
                    "2026-12-07T00:00:00",
                ),
                (
                    "SENADO:2026-12-12:900:1",
                    "SENADO",
                    "FEDERAL",
                    "Senado Federal",
                    "BR",
                    "SF",
                    "SENADO:1",
                    "PL 100/2026",
                    "Pauta do Senado Federal",
                    "Votação prevista em plenário.",
                    "2026-12-12",
                    "16:00",
                    "Prevista",
                    "https://senado.example/agenda/2026-12-12",
                    "2026-12-07T00:00:00",
                ),
            ],
        )

    settings_path = _escrever_settings_teste(
        tmp_path / "settings_casas_pautas.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        resp = client.get("/api/v1/casas")
        assert resp.status_code == 200
        payload = CasasRespostaSchema.model_validate(resp.json())

        # Nenhuma Casa duplicada; nomes canônicos preservados
        assert payload.total_casas == 4
        por_slug = {item.casa_slug: item for item in payload.itens}

        camara = por_slug["camara-dos-deputados"]
        assert camara.casa_legislativa == "Câmara dos Deputados"
        assert camara.total_em_pauta == 2
        assert camara.total_eventos == 5  # 3 originais + 2 pautas ativas (cancelada ignorada)
        assert str(camara.ultimo_evento_em) == "2026-12-10"

        senado = por_slug["senado-federal"]
        assert senado.casa_legislativa == "Senado Federal"
        assert senado.total_em_pauta == 1
        assert senado.total_eventos == 3  # 2 originais + 1 pauta ativa
        assert str(senado.ultimo_evento_em) == "2026-12-12"

        # Detalhe individual da Casa também reflete total_em_pauta
        resp_cam = client.get("/api/v1/casas/camara-dos-deputados")
        assert resp_cam.status_code == 200
        det_cam = CasaDetalheSchema.model_validate(resp_cam.json())
        assert det_cam.total_em_pauta == 2

        resp_sen = client.get("/api/v1/casas/senado-federal")
        assert resp_sen.status_code == 200
        det_sen = CasaDetalheSchema.model_validate(resp_sen.json())
        assert det_sen.total_em_pauta == 1
