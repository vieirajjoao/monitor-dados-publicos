"""Testes offline da fundação SSR (Jinja2 + HTMX), Design System e Web Components (Issue #27).

Valida 100% offline (sem rede nem acesso a `data/`):
- Filtros Jinja2 pt-BR (`data_relativa`, `label_impacto`, `label_estagio`, `label_esfera`,
  `safe_url`, `urlencode_path` e `montar_query`).
- Helper `render_template` com assinatura moderna do Starlette/FastAPI e cabeçalho
  `Vary: HX-Request`, além de `is_htmx_request`.
- Proteção estrita contra XSS (`<script>alert(1)</script>` e `javascript:` em `_evento_card.html`)
  e proibição de `| safe` nos templates.
- Renderização de `base.html` e dos 7 parciais reutilizáveis com HTMX (`hx-push-url="true"`).
- Integridade do `htmx.min.js` vendored, tokens do tema claro editorial + dark mode e
  Web Components idempotentes em Light DOM sem `innerHTML`.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient

from src.api.main import STATIC_DIR
from src.api.schemas import EventoResumoSchema, PaginacaoMeta, PlacarVotacaoSchema
from src.web import (
    TEMPLATES_DIR,
    classe_estagio,
    classe_impacto,
    data_relativa,
    is_htmx_request,
    label_esfera,
    label_estagio,
    label_impacto,
    montar_query,
    render_template,
    safe_url,
    templates,
    urlencode_path,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Filtros Jinja2 em pt-BR e utilitários de URL
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_filtro_data_relativa_cobre_passado_futuro_formatacao_e_invalidos() -> None:
    ref = date(2026, 4, 20)

    assert data_relativa(date(2026, 4, 20), referencia=ref) == "Hoje"
    assert data_relativa(date(2026, 4, 19), referencia=ref) == "Ontem"
    assert data_relativa(date(2026, 4, 17), referencia=ref) == "Há 3 dias"
    assert data_relativa(date(2026, 4, 14), referencia=ref) == "Há 6 dias"
    assert data_relativa(date(2026, 4, 13), referencia=ref) == "13 abr. 2026"

    assert data_relativa(date(2026, 4, 21), referencia=ref) == "Amanhã"
    assert data_relativa(date(2026, 4, 24), referencia=ref) == "Em 4 dias"
    assert data_relativa(date(2026, 4, 27), referencia=ref) == "Em 7 dias"
    assert data_relativa(date(2026, 5, 1), referencia=ref) == "1 mai. 2026"

    assert data_relativa(datetime(2026, 4, 19, 15, 30, tzinfo=UTC), referencia=ref) == "Ontem"
    assert data_relativa("2026-04-20", referencia=ref) == "Hoje"
    assert data_relativa("2026-04-15T12:00:00Z", referencia=ref) == "Há 5 dias"

    assert data_relativa(None, referencia=ref) == "Sem data"
    assert data_relativa("", referencia=ref) == "Sem data"
    assert data_relativa("data-invalida", referencia=ref) == "Sem data"


@pytest.mark.unit
@pytest.mark.parametrize(
    ("entrada", "rotulo_esperado", "classe_esperada"),
    [
        ("CRITICA", "Urgente", "urgente"),
        ("critica", "Urgente", "urgente"),
        ("ALTA", "Alta atenção", "alta"),
        ("MEDIA", "Em destaque", "destaque"),
        ("BAIXA", "Informativo", "informativo"),
        (None, "Informativo", "informativo"),
        ("DESCONHECIDA", "Informativo", "informativo"),
    ],
)
def test_filtros_impacto(
    entrada: str | None,
    rotulo_esperado: str,
    classe_esperada: str,
) -> None:
    assert label_impacto(entrada) == rotulo_esperado
    assert classe_impacto(entrada) == classe_esperada


@pytest.mark.unit
@pytest.mark.parametrize(
    ("entrada", "rotulo_esperado", "classe_esperada"),
    [
        ("PAUTADO", "Em pauta", "pautado"),
        ("pautado", "Em pauta", "pautado"),
        ("VOTADO", "Já votado", "votado"),
        ("EM_TRAMITACAO", "Em tramitação", "tramitacao"),
        (None, "Em tramitação", "tramitacao"),
        ("OUTRO", "Em tramitação", "tramitacao"),
    ],
)
def test_filtros_estagio(
    entrada: str | None,
    rotulo_esperado: str,
    classe_esperada: str,
) -> None:
    assert label_estagio(entrada) == rotulo_esperado
    assert classe_estagio(entrada) == classe_esperada


@pytest.mark.unit
@pytest.mark.parametrize(
    ("entrada", "esperado"),
    [
        ("FEDERAL", "Federal"),
        ("federal", "Federal"),
        ("ESTADUAL", "Estadual"),
        ("MUNICIPAL", "Municipal"),
        (None, "Não informada"),
        ("", "Não informada"),
    ],
)
def test_filtro_label_esfera(entrada: str | None, esperado: str) -> None:
    assert label_esfera(entrada) == esperado


@pytest.mark.unit
@pytest.mark.parametrize(
    "url_valida",
    [
        "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=123",
        "http://www25.senado.leg.br/web/atividade/materias/-/materia/999",
        "  https://queridodiario.ok.org.br/  ",
    ],
)
def test_safe_url_aceita_http_e_https(url_valida: str) -> None:
    assert safe_url(url_valida) == url_valida.strip()


@pytest.mark.unit
@pytest.mark.parametrize(
    "url_invalida",
    [
        None,
        "",
        "   ",
        "javascript:alert(1)",
        "JAVASCRIPT:alert(1)",
        "  javascript:void(0) ",
        "data:text/html,<script>alert(1)</script>",
        "vbscript:msgbox(1)",
        "file:///etc/passwd",
        "/caminho/relativo",
        "https://",
        "http://exemplo.com/a\nb",
    ],
)
def test_safe_url_bloqueia_esquemas_inseguros_e_retorna_string_vazia(
    url_invalida: str | None,
) -> None:
    resultado = safe_url(url_invalida)
    assert resultado == ""
    assert not resultado


@pytest.mark.unit
def test_urlencode_path_codifica_ids_com_dois_pontos_e_caracteres_especiais() -> None:
    assert urlencode_path("CAMARA:12345") == "CAMARA%3A12345"
    assert urlencode_path("VOTACAO:2026/99") == "VOTACAO%3A2026%2F99"
    assert urlencode_path("saúde pública") == "sa%C3%BAde%20p%C3%BAblica"
    assert urlencode_path(None) == ""


@pytest.mark.unit
def test_montar_query_preserva_atualiza_e_remove_filtros() -> None:
    filtros = {"esfera": "FEDERAL", "uf": "MG", "offset": 20, "q": ""}
    assert montar_query(filtros, atualizar={"estagio": "VOTADO"}, remover=["offset"]) == (
        "?esfera=FEDERAL&uf=MG&estagio=VOTADO"
    )
    assert montar_query(filtros, atualizar={"esfera": None, "uf": ""}, remover=["offset"]) == ""


# ---------------------------------------------------------------------------
# Motor Jinja2, render_template e cabeçalho Vary: HX-Request
# ---------------------------------------------------------------------------


def _criar_app_ssr_teste() -> FastAPI:
    app_teste = FastAPI()
    app_teste.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app_teste.get("/pagina", response_class=HTMLResponse)
    def rota_pagina(request: Request) -> HTMLResponse:
        if is_htmx_request(request):
            return render_template(
                request,
                "partials/_empty_state.html",
                {"empty_titulo": "Fragmento HTMX"},
                vary_htmx=True,
            )
        return render_template(
            request,
            "base.html",
            {"pagina_ativa": "inicio"},
            vary_htmx=True,
        )

    @app_teste.get("/sem-vary", response_class=HTMLResponse)
    def rota_sem_vary(request: Request) -> HTMLResponse:
        return render_template(
            request,
            "partials/_empty_state.html",
            {"empty_titulo": "Sem Vary"},
            status_code=404,
            vary_htmx=False,
        )

    @app_teste.get("/vary-existente", response_class=HTMLResponse)
    def rota_vary_existente(request: Request) -> HTMLResponse:
        return render_template(
            request,
            "partials/_empty_state.html",
            {"empty_titulo": "Vary Mesclado"},
            vary_htmx=True,
            headers={"Vary": "Accept-Encoding"},
        )

    return app_teste


@pytest.mark.unit
def test_render_template_envia_vary_hx_request_e_respeita_status_code() -> None:
    assert templates.env.autoescape is True

    client = TestClient(_criar_app_ssr_teste())

    resp_full = client.get("/pagina")
    assert resp_full.status_code == 200
    assert resp_full.headers["content-type"].startswith("text/html")
    assert resp_full.headers.get("vary") == "HX-Request"
    assert "<!DOCTYPE html>" in resp_full.text
    assert 'data-theme="light"' in resp_full.text
    assert "/static/js/vendor/htmx.min.js" in resp_full.text
    assert "/static/styles/tokens.css" in resp_full.text
    assert "/static/styles/base.css" in resp_full.text
    assert "/static/styles/components.css" in resp_full.text
    assert "/static/js/components/theme-toggle.js" in resp_full.text
    assert "/static/js/components/glossario-popover.js" in resp_full.text

    resp_htmx = client.get("/pagina", headers={"HX-Request": "true"})
    assert resp_htmx.status_code == 200
    assert resp_htmx.headers.get("vary") == "HX-Request"
    assert "<!DOCTYPE html>" not in resp_htmx.text
    assert "Fragmento HTMX" in resp_htmx.text

    resp_404 = client.get("/sem-vary")
    assert resp_404.status_code == 404
    assert "vary" not in resp_404.headers
    assert "Sem Vary" in resp_404.text

    resp_mesclado = client.get("/vary-existente")
    assert resp_mesclado.status_code == 200
    assert resp_mesclado.headers.get("vary") == "Accept-Encoding, HX-Request"


# ---------------------------------------------------------------------------
# Templates parciais e proteção Anti-XSS
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_evento_card_escapa_xss_e_bloqueia_javascript_url() -> None:
    payload_xss = "<script>alert(1)</script>"
    evento = EventoResumoSchema(
        evento_id="CAMARA:98765",
        tipo_evento="VOTACAO",
        estagio_evento="VOTADO",
        esfera="FEDERAL",
        casa_legislativa=f"Câmara {payload_xss}",
        rotulo_oficial="PL 100/2026",
        data_evento=date(2026, 4, 15),
        titulo_amigavel=f"Projeto de saúde {payload_xss}",
        resumo_cidadao=f"Resumo cidadão {payload_xss}",
        severidade="CRITICA",
        topicos=[f"Saúde {payload_xss}"],
        localidade_nome=f"Uberlândia {payload_xss}",
        sigla_uf="MG",
        placar=PlacarVotacaoSchema(
            votos_sim=310,
            votos_nao=90,
            votos_outros=10,
            total_votos=410,
            resultado="Aprovado",
        ),
        url_origem="javascript:alert(1)",
    )

    html = templates.env.get_template("partials/_evento_card.html").render(evento=evento)

    assert payload_xss not in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "javascript:" not in html.lower()
    assert 'href="/eventos/CAMARA%3A98765"' in html
    assert "Urgente" in html
    assert "Já votado" in html
    assert "CRITICA" not in html
    assert "Aprovado" in html
    assert "410 votos" in html
    assert "Fonte oficial" not in html


@pytest.mark.unit
def test_evento_card_renderiza_fonte_oficial_segura_com_noopener() -> None:
    evento = EventoResumoSchema(
        evento_id="SENADO:555",
        tipo_evento="ATO",
        estagio_evento="PAUTADO",
        esfera="FEDERAL",
        casa_legislativa="Senado Federal",
        rotulo_oficial="PEC 12/2026",
        data_evento=date(2026, 4, 18),
        titulo_amigavel="Ampliação de recursos para hospitais",
        resumo_cidadao="Proposta prevê reforço no orçamento do SUS.",
        severidade="ALTA",
        topicos=["Saúde", "Orçamento"],
        localidade_nome="Brasil",
        sigla_uf="BR",
        url_origem="https://www25.senado.leg.br/web/atividade/materias/-/materia/555",
    )

    html = templates.env.get_template("partials/_evento_card.html").render(evento=evento)

    assert 'href="https://www25.senado.leg.br/web/atividade/materias/-/materia/555"' in html
    assert 'target="_blank"' in html
    assert 'rel="noopener noreferrer"' in html
    assert "Alta atenção" in html
    assert "Em pauta" in html
    assert "(BR)" not in html


@pytest.mark.unit
def test_parciais_navbar_tabs_paginacao_filtros_placar_e_empty_state() -> None:
    navbar_html = templates.env.get_template("partials/_navbar.html").render(
        pagina_ativa="explorar"
    )
    for link_esperado in ('href="/"', 'href="/explorar"', 'href="/casas"', 'href="/mapa"', 'href="/docs"'):
        assert link_esperado in navbar_html
    assert 'aria-current="page"' in navbar_html
    assert "<theme-toggle></theme-toggle>" in navbar_html

    tabs_html = templates.env.get_template("partials/_estagio_tabs.html").render(
        estagio_atual="PAUTADO",
        filtros_ativos={"esfera": "FEDERAL", "offset": 40},
        estagio_contagens={"": 100, "PAUTADO": 12, "VOTADO": 50, "EM_TRAMITACAO": 38},
    )
    assert "Em pauta" in tabs_html
    assert "Já votado" in tabs_html
    assert "Em tramitação" in tabs_html
    assert 'hx-push-url="true"' in tabs_html
    assert "offset=" not in tabs_html
    assert 'aria-current="page"' in tabs_html

    pag_html = templates.env.get_template("partials/_paginacao.html").render(
        paginacao=PaginacaoMeta.construir(limit=20, offset=20, total=55),
        filtros_ativos={"uf": "MG"},
    )
    assert "Página <strong>2</strong> de <strong>3</strong>" in pag_html
    assert "55 registros" in pag_html
    assert "offset=40" in pag_html
    assert 'hx-push-url="true"' in pag_html

    filtros_html = templates.env.get_template("partials/_filtros_drawer.html").render(
        filtros_ativos={"esfera": "MUNICIPAL", "severidade": "CRITICA", "topico": "saude"},
        topicos_disponiveis=[{"slug": "saude", "nome": "Saúde", "total_eventos": 14}],
    )
    assert "Urgente" in filtros_html
    assert "Mais relevantes" in filtros_html
    assert "Mais próximos da região" in filtros_html
    assert "repercussao_score" not in filtros_html
    assert "Saúde (14)" in filtros_html
    assert 'hx-push-url="true"' in filtros_html

    placar_sem_votos = templates.env.get_template("partials/_placar_barra.html").render(
        placar=PlacarVotacaoSchema(total_votos=0, resultado="Votação simbólica aprovada")
    )
    assert "Votação simbólica aprovada" in placar_sem_votos
    assert "placar-barra__trilha" not in placar_sem_votos

    empty_html = templates.env.get_template("partials/_empty_state.html").render(
        empty_titulo="Sem resultados para este filtro",
        empty_acao_url="/explorar",
        hx_target="#feed-eventos",
    )
    assert "Sem resultados para este filtro" in empty_html
    assert 'hx-get="/explorar"' in empty_html


@pytest.mark.unit
def test_templates_html_nao_utilizam_filtro_safe() -> None:
    arquivos_html = sorted(TEMPLATES_DIR.rglob("*.html"))
    assert len(arquivos_html) >= 8

    padrao_safe = re.compile(r"\|\s*safe\b")
    for arquivo in arquivos_html:
        conteudo = arquivo.read_text(encoding="utf-8")
        assert not padrao_safe.search(conteudo), (
            f"Uso proibido de '| safe' encontrado em {arquivo.relative_to(REPO_ROOT)}"
        )


# ---------------------------------------------------------------------------
# Assets estáticos: HTMX vendored, CSS Design System e Web Components Light DOM
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_htmx_vendored_existe_eh_js_valido_e_servido_em_static() -> None:
    htmx_path = STATIC_DIR / "js" / "vendor" / "htmx.min.js"
    assert htmx_path.is_file()

    conteudo = htmx_path.read_text(encoding="utf-8")
    assert len(conteudo) > 10_000
    assert not conteudo.lstrip().startswith("<"), "htmx.min.js não pode ser uma página de erro HTML"
    assert "htmx" in conteudo

    client = TestClient(_criar_app_ssr_teste())
    resp = client.get("/static/js/vendor/htmx.min.js")
    assert resp.status_code == 200
    assert "javascript" in resp.headers["content-type"]


@pytest.mark.unit
def test_design_system_css_possui_tema_claro_editorial_e_dark_mode() -> None:
    tokens_css = (STATIC_DIR / "styles" / "tokens.css").read_text(encoding="utf-8")
    base_css = (STATIC_DIR / "styles" / "base.css").read_text(encoding="utf-8")
    components_css = (STATIC_DIR / "styles" / "components.css").read_text(encoding="utf-8")

    assert '[data-theme="light"]' in tokens_css
    assert '[data-theme="dark"]' in tokens_css
    assert "#f8fafc" in tokens_css
    assert "#ffffff" in tokens_css
    assert "#e2e8f0" in tokens_css

    assert ".htmx-indicator" in base_css
    assert ".evento-card" in components_css
    assert ".placar-barra" in components_css
    assert ".estagio-tabs" in components_css
    assert ".filtros-drawer" in components_css
    assert ".empty-state" in components_css

    client = TestClient(_criar_app_ssr_teste())
    for arquivo in ("tokens.css", "base.css", "components.css"):
        resp = client.get(f"/static/styles/{arquivo}")
        assert resp.status_code == 200
        assert "text/css" in resp.headers["content-type"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("arquivo", "tag_esperada"),
    [
        ("theme-toggle.js", "theme-toggle"),
        ("glossario-popover.js", "glossario-popover"),
    ],
)
def test_web_components_light_dom_idempotentes_e_sem_innerhtml(
    arquivo: str,
    tag_esperada: str,
) -> None:
    caminho = STATIC_DIR / "js" / "components" / arquivo
    assert caminho.is_file()
    js = caminho.read_text(encoding="utf-8")

    assert f'customElements.define("{tag_esperada}"' in js
    assert "connectedCallback()" in js
    assert "disconnectedCallback()" in js
    assert "AbortController" in js
    assert "this.replaceChildren()" in js
    assert "document.createElement" in js
    assert ".textContent" in js

    for padrao_proibido in (
        "attachShadow",
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
    ):
        assert padrao_proibido not in js, (
            f"Padrão proibido '{padrao_proibido}' encontrado em {arquivo}"
        )
