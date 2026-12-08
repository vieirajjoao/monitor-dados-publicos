"""Testes offline da página de mapa interativo e gaveta territorial HTMX (Issue #30).

Valida 100% offline (sem rede nem acesso a `data/`):
- `GET /mapa`: página full-bleed com `<mapa-leaflet>`, barra flutuante (tópico + impacto),
  gaveta lateral contextual `#territorio-drawer-body` e fallback 503 via `_empty_state.html`.
- `GET /partials/territorio/{codigo_ibge}`: resumo cidadão (`Decisões locais`,
  `Projetos federais que citam este território`, `Alertas ativos`), top 5 eventos recentes,
  CTA `"Ver todos os eventos de <Nome>"` para UF (`/explorar?uf=...`), município
  (`/explorar?codigo_ibge=...`), `BR`, estado vazio, `404` amigável, proteção anti-XSS e `503`.
- Web Component `mapa-leaflet.js`: Light DOM, `disconnectedCallback()`, `AbortController`,
  `CustomEvent("territorio-selecionado", ...)`, `htmx.ajax(..., { swap: "innerHTML" })` e
  ausência de manipulação DOM via `.innerHTML`, `attachShadow`, `outerHTML`,
  `insertAdjacentHTML`, `document.write` e `eval(`.
- Coexistência arquitetural: rotas SSR síncronas (`def`) e fora de `/openapi.json`.
"""

from __future__ import annotations

import inspect
import json
import re
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from src.api.main import STATIC_DIR, create_app
from src.api.services import mapa_service
from src.transform.geo_enrichment import GeoEnricher
from src.transform.gold_views import criar_view_eventos_acessiveis
from src.web.routers.mapa import pagina_mapa, parcial_territorio


def _escrever_settings_mapa_web(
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
            "titulo": "Monitor Web Mapa Teste",
            "versao": "0.3.0-test",
            "descricao": "Instância isolada para testes da Issue #30.",
            "host": "127.0.0.1",
            "port": 8080,
            "cors_origins": ["http://localhost:8080"],
        },
    }
    settings_path.write_text(
        yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return settings_path


def _escrever_geojson_minimo(geojson_path: Path) -> Path:
    payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {"codigo_ibge": "31", "nome": "Minas Gerais", "sigla_uf": "MG"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-46.0, -20.0], [-42.0, -20.0], [-42.0, -16.0], [-46.0, -20.0]]
                    ],
                },
            },
            {
                "type": "Feature",
                "properties": {"codigo_ibge": "3170206", "nome": "Uberlândia", "sigla_uf": "MG"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-48.5, -19.1], [-48.0, -19.1], [-48.0, -18.7], [-48.5, -19.1]]
                    ],
                },
            },
        ],
    }
    geojson_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return geojson_path


def _criar_duckdb_web_mapa(tmp_path: Path, nome: str = "gold_web_mapa.duckdb") -> Path:
    """Cria banco Gold isolado com UFs, município, >5 eventos em MG e payload XSS."""
    db_path = tmp_path / nome
    silver_dir = tmp_path / "silver_aux"
    gold_dir = tmp_path / "gold_aux"
    bronze_ibge_dir = tmp_path / "bronze_ibge_aux"

    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)

        con.executemany(
            """
            INSERT INTO dim_localidade (
                codigo_ibge, nome, sigla_uf, nivel_geografico, latitude, longitude, area_km2
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                ("BR", "Brasil", "BR", "País", -15.79, -47.88, 8510417.7),
                ("31", "Minas Gerais", "MG", "Unidade da Federação", -18.45, -44.67, 586513.9),
                ("33", "Rio de Janeiro", "RJ", "Unidade da Federação", -22.90, -43.17, 43750.4),
                ("3170206", "Uberlândia", "MG", "Município", -18.91, -48.27, 4115.2),
            ],
        )

        # 6 atos ligados a MG (4 diretos estaduais, 1 federal citando MG, 1 municipal em Uberlândia)
        # + 1 votação estadual direta em MG -> garante >5 eventos na UF para validar limite top 5.
        con.executemany(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem, atualizado_em
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TIMESTAMP '2026-12-06 12:00:00')
            """,
            [
                (
                    "ALMG:1",
                    "1",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "10",
                    2026,
                    "2026-12-01",
                    "Orçamento estadual para hospitais regionais.",
                    "Em tramitação",
                    "https://almg.example/1",
                ),
                (
                    "ALMG:2",
                    "2",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "11",
                    2026,
                    "2026-12-02",
                    "Programa estadual de educação básica.",
                    "Pronta para pauta",
                    "https://almg.example/2",
                ),
                (
                    "ALMG:3",
                    "3",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "12",
                    2026,
                    "2026-12-03",
                    "Amplia transporte intermunicipal seguro.",
                    "Em tramitação",
                    "https://almg.example/3",
                ),
                (
                    "ALMG:4",
                    "4",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "13",
                    2026,
                    "2026-12-04",
                    "Incentivo a energia solar rural.",
                    "Aprovado",
                    "https://almg.example/4",
                ),
                (
                    "CAMARA:5",
                    "5",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "500",
                    2026,
                    "2026-12-05",
                    "Repasse federal do SUS para Minas Gerais <script>alert(1)</script>.",
                    "Pronta para pauta",
                    "https://camara.example/5",
                ),
                (
                    "QD:6",
                    "6",
                    "3170206",
                    "MUNICIPAL",
                    "QUERIDO_DIARIO",
                    "Diário Oficial de Uberlândia",
                    "DIARIO",
                    "6801",
                    2026,
                    "2026-12-06",
                    "Licitação de medicamentos básicos em Uberlândia.",
                    "Publicado",
                    "https://qd.example/6",
                ),
            ],
        )

        con.execute(
            """
            INSERT INTO fato_votacao (
                votacao_id, ato_id, codigo_ibge, esfera, fonte, orgao,
                data_votacao, descricao, aprovacao, resultado,
                votos_sim, votos_nao, votos_outros, url_origem, atualizado_em
            ) VALUES (
                'ALMG:VOT-4', 'ALMG:4', '31', 'ESTADUAL', 'ALMG', 'PLEN',
                '2026-12-04', 'Votação aprovada sobre energia solar em Minas Gerais.',
                1, 'APROVADO', 54, 8, 1, 'https://almg.example/vot/4',
                TIMESTAMP '2026-12-06 13:00:00'
            )
            """
        )

        con.executemany(
            """
            INSERT INTO fato_ato_tema (
                ato_id, tema_codigo, tema_nome, tema_slug, origem, relevancia
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                ("ALMG:1", "56", "Saúde", "saude", "CAMARA_OFICIAL", 1),
                ("ALMG:2", "46", "Educação", "educacao", "CAMARA_OFICIAL", 1),
                ("ALMG:3", "61", "Transporte", "transporte", "CAMARA_OFICIAL", 1),
                ("ALMG:4", "40", "Economia", "economia", "CAMARA_OFICIAL", 1),
                ("CAMARA:5", "56", "Saúde", "saude", "CAMARA_OFICIAL", 1),
                ("QD:6", "56", "Saúde", "saude", "KEYWORD_ENGINE", 1),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_alerta (
                alerta_id, ato_id, votacao_id, codigo_ibge,
                palavra_chave, categoria, severidade, trecho, criado_em, enviado
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, TIMESTAMP '2026-12-06 13:10:00', FALSE)
            """,
            [
                (
                    "ALT-1",
                    "ALMG:1",
                    None,
                    "31",
                    "hospitais",
                    "saude_educacao",
                    "ALTA",
                    "Orçamento estadual para hospitais regionais.",
                ),
                (
                    "ALT-5",
                    "CAMARA:5",
                    None,
                    "BR",
                    "sus",
                    "saude_educacao",
                    "CRITICA",
                    "Repasse federal do SUS para Minas Gerais.",
                ),
                (
                    "ALT-6",
                    "QD:6",
                    None,
                    "3170206",
                    "medicamentos",
                    "saude_educacao",
                    "ALTA",
                    "Licitação de medicamentos básicos em Uberlândia.",
                ),
            ],
        )

        enricher = GeoEnricher(
            bronze_ibge_dir=bronze_ibge_dir,
            silver_dir=silver_dir,
            gold_dir=gold_dir,
            gold_db_path=db_path,
        )
        enricher.construir_mencoes_geograficas(con)

    return db_path


def _criar_client_mapa(tmp_path: Path) -> TestClient:
    db_path = _criar_duckdb_web_mapa(tmp_path)
    geojson_path = _escrever_geojson_minimo(tmp_path / "mapa_regionalizado.geojson")
    settings_path = _escrever_settings_mapa_web(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=geojson_path,
    )
    test_app = create_app(settings_path=settings_path)
    return TestClient(test_app)


# ---------------------------------------------------------------------------
# Página GET /mapa
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_get_mapa_renderiza_pagina_completa_barra_flutuante_e_gaveta(tmp_path: Path) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp = client.get("/mapa")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")

    html = resp.text
    assert "<!DOCTYPE html>" in html
    assert 'data-theme="light"' in html
    assert 'class="navbar__link is-active"' in html
    assert 'aria-current="page"' in html
    assert "<mapa-leaflet" in html
    assert 'id="mapa-interativo"' in html
    assert 'id="mapa-filtros-form"' in html
    assert 'id="mapa-filtro-topico"' in html
    assert 'id="mapa-filtro-severidade"' in html
    assert 'id="territorio-drawer"' in html
    assert 'id="territorio-drawer-body"' in html
    assert "leaflet.css" in html
    assert "leaflet.js" in html
    assert "/static/js/components/mapa-leaflet.js" in html
    assert "Saúde" in html
    assert "Urgente" in html
    assert "Alta atenção" in html
    assert "Em destaque" in html
    assert "Informativo" in html


@pytest.mark.unit
def test_get_mapa_preserva_filtros_iniciais_e_ignora_severidade_invalida(tmp_path: Path) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp = client.get("/mapa", params={"topico": "Saúde", "severidade": "critica"})
        resp_invalido = client.get("/mapa", params={"topico": "   ", "severidade": "INVALIDA"})

    assert resp.status_code == 200
    assert 'topico="saude"' in resp.text
    assert 'severidade="CRITICA"' in resp.text

    assert resp_invalido.status_code == 200
    assert 'severidade="INVALIDA"' not in resp_invalido.text


# ---------------------------------------------------------------------------
# Gaveta HTMX GET /partials/territorio/{codigo_ibge}
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_parcial_territorio_uf_exibe_metricas_cidadas_top_5_xss_seguro_e_cta_uf(
    tmp_path: Path,
) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp = client.get("/partials/territorio/31")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")
    html = resp.text

    # Fragmento HTMX (sem shell HTML completo)
    assert "<!DOCTYPE html>" not in html
    assert "Minas Gerais" in html
    assert "Decisões locais" in html
    assert "Projetos federais que citam este território" in html
    assert "Alertas ativos" in html

    # Contagem rigorosa de top 5 eventos (mesmo com 6+ eventos ligados a MG)
    assert html.count('class="territorio-evento"') == 5

    # Botão CTA para UF (2 dígitos) apontando para /explorar?uf=MG
    assert "Ver todos os eventos de Minas Gerais" in html
    assert 'href="/explorar?uf=MG"' in html

    # Proteção anti-XSS e linguagem cidadã (sem jargão técnico)
    assert "<script>alert(1)</script>" not in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "Urgente" in html
    assert "CRITICA" not in html
    assert "atos_diretos" not in html
    assert "MENCAO_TEXTUAL" not in html


@pytest.mark.unit
def test_parcial_territorio_uf_propaga_filtros_topico_e_severidade(tmp_path: Path) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp = client.get(
            "/partials/territorio/31",
            params={"topico": "saude", "severidade": "CRITICA"},
        )

    assert resp.status_code == 200
    html = resp.text
    assert html.count('class="territorio-evento"') == 1
    assert 'href="/explorar?uf=MG&amp;topico=saude&amp;severidade=CRITICA"' in html


@pytest.mark.unit
def test_parcial_territorio_municipio_7_digitos_aponta_cta_para_codigo_ibge(
    tmp_path: Path,
) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp = client.get("/partials/territorio/3170206")

    assert resp.status_code == 200
    html = resp.text

    assert "Uberlândia" in html
    assert "Decisões locais" in html
    assert "Projetos federais que citam este território" in html
    assert "Alertas ativos" in html
    assert "Licitação de medicamentos básicos em Uberlândia" in html
    assert "Ver todos os eventos de Uberlândia" in html
    assert 'href="/explorar?codigo_ibge=3170206"' in html


@pytest.mark.unit
def test_parcial_territorio_brasil_e_territorio_sem_eventos(tmp_path: Path) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp_br = client.get("/partials/territorio/BR")
        resp_rj = client.get("/partials/territorio/33")

    assert resp_br.status_code == 200
    assert "Brasil" in resp_br.text
    assert "Ver todos os eventos de Brasil" in resp_br.text
    assert 'href="/explorar?uf=BR"' in resp_br.text

    assert resp_rj.status_code == 200
    assert "Rio de Janeiro" in resp_rj.text
    assert "Ainda não há eventos recentes registrados" in resp_rj.text
    assert "Ver todos os eventos de Rio de Janeiro" in resp_rj.text
    assert 'href="/explorar?uf=RJ"' in resp_rj.text


@pytest.mark.unit
@pytest.mark.parametrize("codigo_inexistente", ["99", "9999999", "invalido", "MG123"])
def test_parcial_territorio_inexistente_ou_invalido_retorna_404_amigavel(
    tmp_path: Path,
    codigo_inexistente: str,
) -> None:
    with _criar_client_mapa(tmp_path) as client:
        resp = client.get(f"/partials/territorio/{codigo_inexistente}")

    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith("text/html")
    assert "Território não encontrado" in resp.text
    assert "empty-state" in resp.text


@pytest.mark.unit
def test_mapa_e_parcial_retornam_503_amigavel_quando_views_gold_ausentes(tmp_path: Path) -> None:
    db_cru = tmp_path / "cru.duckdb"
    duckdb.connect(str(db_cru)).close()
    settings_path = _escrever_settings_mapa_web(
        tmp_path / "settings_cru.yaml",
        duckdb_path=db_cru,
        geojson_path=tmp_path / "ausente.geojson",
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        resp_mapa = client.get("/mapa")
        resp_parcial = client.get("/partials/territorio/31")

    assert resp_mapa.status_code == 503
    assert "Mapa temporariamente indisponível" in resp_mapa.text
    assert "empty-state" in resp_mapa.text

    assert resp_parcial.status_code == 503
    assert "Dados territoriais temporariamente indisponíveis" in resp_parcial.text
    assert "empty-state" in resp_parcial.text


@pytest.mark.unit
def test_obter_resumo_territorio_retorna_none_para_codigo_vazio(tmp_path: Path) -> None:
    db_path = _criar_duckdb_web_mapa(tmp_path)
    with duckdb.connect(str(db_path), read_only=True) as con:
        assert mapa_service.obter_resumo_territorio(con, "   ") is None
        mg = mapa_service.obter_resumo_territorio(con, "31")
        assert mg is not None
        assert mg.nome == "Minas Gerais"


# ---------------------------------------------------------------------------
# Web Component <mapa-leaflet> em Light DOM e Segurança Anti-XSS
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_mapa_leaflet_js_light_dom_sem_innerhtml_dom_e_com_disconnected_callback(
    tmp_path: Path,
) -> None:
    caminho = STATIC_DIR / "js" / "components" / "mapa-leaflet.js"
    assert caminho.is_file()
    js = caminho.read_text(encoding="utf-8")

    # Registro Light DOM, ciclo de vida e limpeza de recursos
    assert 'customElements.define("mapa-leaflet"' in js
    assert "connectedCallback()" in js
    assert "disconnectedCallback()" in js
    assert "AbortController" in js
    assert "this._map.remove()" in js
    assert "this.replaceChildren()" in js
    assert "document.createElement" in js
    assert ".textContent" in js

    # Tema adaptativo, endpoints API, evento customizado e integração HTMX
    assert "document.documentElement.dataset.theme" in js
    assert "/api/v1/mapa/geojson" in js
    assert "/api/v1/regioes/resumo" in js
    assert 'new CustomEvent("territorio-selecionado"' in js
    assert "window.htmx.ajax" in js
    assert '"/partials/territorio/" + encodeURIComponent(codigoIbge)' in js
    assert 'swap: "innerHTML"' in js
    assert "BR|\\d{2}|\\d{7}" in js

    # Proibição estrita de manipulação DOM via .innerHTML e padrões perigosos
    assert not re.search(r"\.\s*innerHTML\b", js), (
        "Uso proibido de atribuição/leitura DOM '.innerHTML' encontrado em mapa-leaflet.js"
    )
    for padrao_proibido in (
        "attachShadow",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
    ):
        assert padrao_proibido not in js, (
            f"Padrão proibido '{padrao_proibido}' encontrado em mapa-leaflet.js"
        )

    # Servido corretamente por StaticFiles
    with _criar_client_mapa(tmp_path) as client:
        resp_js = client.get("/static/js/components/mapa-leaflet.js")
    assert resp_js.status_code == 200
    assert "javascript" in resp_js.headers["content-type"]


# ---------------------------------------------------------------------------
# Arquitetura FastAPI: rotas síncronas e OpenAPI limpo
# ---------------------------------------------------------------------------


def _coletar_api_routes(routes: list[object], prefix: str = "") -> list[tuple[str, APIRoute]]:
    """Coleta recursivamente todas as APIRoute (compatível com FastAPI _IncludedRouter)."""
    coletadas: list[tuple[str, APIRoute]] = []
    for rota in routes:
        if isinstance(rota, APIRoute):
            coletadas.append((f"{prefix}{rota.path}", rota))
        elif hasattr(rota, "original_router") and hasattr(rota, "include_context"):
            sub_prefix = str(getattr(rota.include_context, "prefix", "") or "")
            sub_routes = list(getattr(rota.original_router, "routes", []))
            coletadas.extend(_coletar_api_routes(sub_routes, prefix=f"{prefix}{sub_prefix}"))
    return coletadas


@pytest.mark.unit
def test_rotas_web_mapa_sao_sincronas_e_fora_do_openapi(tmp_path: Path) -> None:
    assert not inspect.iscoroutinefunction(pagina_mapa)
    assert not inspect.iscoroutinefunction(parcial_territorio)

    with _criar_client_mapa(tmp_path) as client:
        resp_openapi = client.get("/openapi.json")
        rotas_mapa = [
            rota
            for full_path, rota in _coletar_api_routes(list(client.app.routes))  # type: ignore[union-attr]
            if full_path in {"/mapa", "/partials/territorio/{codigo_ibge}"}
        ]

    assert len(rotas_mapa) == 2
    for rota in rotas_mapa:
        assert not inspect.iscoroutinefunction(rota.endpoint)
        assert rota.include_in_schema is False

    spec = resp_openapi.json()
    assert "/mapa" not in spec["paths"]
    assert "/partials/territorio/{codigo_ibge}" not in spec["paths"]
    assert [tag["name"] for tag in spec["tags"]] == ["Saúde", "Eventos", "Tópicos", "Mapa", "Casas"]
