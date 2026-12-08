"""Testes offline do servimento da camada web SSR e assets estáticos no FastAPI (Issues #10 e #28)."""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.testclient import TestClient

from src.api.dependencies import get_db
from src.api.main import STATIC_DIR, app, create_app
from src.transform.gold_views import criar_view_eventos_acessiveis
from src.web.routers.home import explorar_eventos, pagina_inicial


@pytest.fixture(autouse=True)
def _limpar_estado_api(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Garante limpeza de dependency_overrides e variáveis de ambiente entre testes."""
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


def _escrever_settings_frontend(
    settings_path: Path,
    duckdb_path: Path,
    geojson_path: Path,
) -> Path:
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
            "titulo": "Monitor API Teste Frontend",
            "versao": "0.2.0-test",
            "cors_origins": ["http://localhost:8080"],
        },
    }
    settings_path.write_text(
        yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return settings_path


def _criar_duckdb_minimo(db_path: Path) -> Path:
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)
        con.execute(
            """
            CREATE OR REPLACE VIEW vw_resumo_regional AS
            SELECT
                l.codigo_ibge,
                l.nome,
                l.sigla_uf,
                l.nivel_geografico,
                l.latitude,
                l.longitude,
                l.area_km2,
                0::BIGINT AS atos_diretos,
                0::BIGINT AS atos_mencionados,
                0::BIGINT AS votacoes_diretas,
                0::BIGINT AS votacoes_mencionadas,
                0::BIGINT AS total_alertas,
                0::BIGINT AS total_ocorrencias
            FROM dim_localidade l
            """
        )
        con.execute(
            """
            INSERT INTO dim_localidade (
                codigo_ibge, nome, sigla_uf, nivel_geografico, latitude, longitude, area_km2
            ) VALUES
                ('31', 'Minas Gerais', 'MG', 'Unidade da Federação', -18.45, -44.67, 586513.0),
                ('3170206', 'Uberlândia', 'MG', 'Município', -18.91, -48.27, 4115.0)
            """
        )
    return db_path


def _escrever_geojson_minimo(geojson_path: Path) -> Path:
    payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {"codigo_ibge": "31", "sigla_uf": "MG", "nome": "Minas Gerais"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-46.0, -20.0], [-42.0, -20.0], [-42.0, -16.0], [-46.0, -20.0]]
                    ],
                },
            }
        ],
    }
    geojson_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return geojson_path


def _override_db_readonly(db_path: Path):
    def _dep() -> Iterator[duckdb.DuckDBPyConnection]:
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            yield con
        finally:
            con.close()

    return _dep


@pytest.mark.unit
def test_raiz_entrega_home_ssr_editorial_e_contrato_basico(tmp_path: Path) -> None:
    db_path = _criar_duckdb_minimo(tmp_path / "gold.duckdb")
    geojson_path = _escrever_geojson_minimo(tmp_path / "mapa.geojson")
    settings_path = _escrever_settings_frontend(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=geojson_path,
    )

    test_app = create_app(settings_path=settings_path)
    test_app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    try:
        with TestClient(test_app) as client:
            resp = client.get("/")
    finally:
        test_app.dependency_overrides.clear()

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")

    html = resp.text
    assert "<!DOCTYPE html>" in html
    assert 'lang="pt-BR"' in html
    assert 'data-theme="light"' in html
    assert 'href="/static/styles/tokens.css"' in html
    assert 'href="/static/styles/base.css"' in html
    assert 'href="/static/styles/components.css"' in html
    assert 'src="/static/js/vendor/htmx.min.js"' in html
    assert 'action="/explorar"' in html
    assert "Destaques da semana" in html
    assert "Próximas votações" in html
    assert "Casas Legislativas monitoradas" in html

    # Handlers SSR da raiz e do feed devem ser estritamente síncronos (def)
    assert not inspect.iscoroutinefunction(pagina_inicial)
    assert not inspect.iscoroutinefunction(explorar_eventos)
    assert (STATIC_DIR / "styles" / "components.css").is_file()


@pytest.mark.unit
def test_assets_estaticos_servidos_com_mime_correto_e_404_para_ausente(tmp_path: Path) -> None:
    db_path = _criar_duckdb_minimo(tmp_path / "gold.duckdb")
    settings_path = _escrever_settings_frontend(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=tmp_path / "ausente.geojson",
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        resp_css = client.get("/static/styles.css")
        resp_components = client.get("/static/styles/components.css")
        resp_htmx = client.get("/static/js/vendor/htmx.min.js")
        resp_js = client.get("/static/app.js")
        resp_404 = client.get("/static/nao_existe.js")

    assert resp_css.status_code == 200
    assert "text/css" in resp_css.headers["content-type"]
    assert ":root" in resp_css.text
    assert ".modal-drawer" in resp_css.text

    assert resp_components.status_code == 200
    assert "text/css" in resp_components.headers["content-type"]
    assert ".home-casas-grid" in resp_components.text
    assert ".home-casa-card" in resp_components.text

    assert resp_htmx.status_code == 200
    assert "javascript" in resp_htmx.headers["content-type"]

    assert resp_js.status_code == 200
    assert "javascript" in resp_js.headers["content-type"]
    assert len(resp_js.text) > 500

    assert resp_404.status_code == 404


@pytest.mark.unit
def test_app_js_conecta_endpoints_reais_e_previne_xss(tmp_path: Path) -> None:
    db_path = _criar_duckdb_minimo(tmp_path / "gold.duckdb")
    settings_path = _escrever_settings_frontend(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=tmp_path / "ausente.geojson",
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        js = client.get("/static/app.js").text

    # 1. Consumo dinâmico dos 5 endpoints reais da API
    assert "/api/v1" in js
    assert "/regioes/resumo" in js
    assert "/mapa/geojson" in js
    assert "/topicos" in js
    assert "/eventos?" in js
    assert "/eventos/${encodedId}" in js
    assert "encodeURIComponent" in js

    # 2. Diferenciação município (7 dígitos) vs UF (2 dígitos) e reset de paginação
    assert r"/^\d{7}$/" in js
    assert r"/^\d{2}$/" in js
    assert "codigo_ibge" in js
    assert "resetarPaginacao" in js
    assert "state.offset = 0" in js

    # 3. Proteção explícita contra XSS (renderização exclusivamente via DOM seguro)
    assert "document.createElement" in js
    assert ".textContent" in js
    assert "sanitizarUrlExterna" in js
    assert 'parsed.protocol === "http:" || parsed.protocol === "https:"' in js
    for padrao_perigoso in (
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
    ):
        assert padrao_perigoso not in js


@pytest.mark.unit
def test_coexistencia_frontend_docs_health_e_api_v1(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = _criar_duckdb_minimo(tmp_path / "gold.duckdb")
    geojson_path = _escrever_geojson_minimo(tmp_path / "mapa.geojson")
    settings_path = _escrever_settings_frontend(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=geojson_path,
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        resp_root = client.get("/")
        resp_explorar = client.get("/explorar")
        resp_docs = client.get("/docs")
        resp_openapi = client.get("/openapi.json")
        resp_health = client.get("/health")
        resp_resumo = client.get("/api/v1/regioes/resumo")
        resp_geo = client.get("/api/v1/mapa/geojson")
        resp_topicos = client.get("/api/v1/topicos")
        resp_eventos = client.get("/api/v1/eventos")

    assert resp_root.status_code == 200
    assert resp_explorar.status_code == 200
    assert resp_docs.status_code == 200
    assert resp_openapi.status_code == 200
    assert resp_health.status_code == 200
    assert resp_resumo.status_code == 200
    assert resp_geo.status_code == 200
    assert resp_topicos.status_code == 200
    assert resp_eventos.status_code == 200

    # OPENAPI_TAGS e schema preservados intactos (rotas SSR fora do schema OpenAPI)
    spec = resp_openapi.json()
    assert [tag["name"] for tag in spec["tags"]] == ["Saúde", "Eventos", "Tópicos", "Mapa", "Casas"]
    assert "/" not in spec["paths"]
    assert "/explorar" not in spec["paths"]
