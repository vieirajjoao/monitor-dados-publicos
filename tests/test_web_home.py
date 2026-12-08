"""Testes offline da página inicial editorial (`GET /`) e do feed HTMX (`GET /explorar`) — Issue #28.

Valida 100% offline (sem rede nem acesso a `data/`):
- `GET /`: busca central para `/explorar`, 3–5 destaques priorizando urgência/repercussão,
  bloco "Próximas votações" (`estagio=PAUTADO`, com e sem pautas), cards de acesso rápido às
  Casas Legislativas (`.home-casas-grid` / `.home-casa-card` linkando para `/casas/{slug}`).
- `GET /explorar`: página completa vs. fragmento parcial (`HX-Request: true`), header
  obrigatório `Vary: HX-Request`, abas de estágio na ordem cidadã, `hx-push-url="true"`,
  barra de busca com debounce HTMX fora de `#explorar-resultados` e sincronização ao limpar `q`.
- Filtros combinados (`estagio`, `topico`, `esfera`, `uf`, `codigo_ibge`, `severidade`,
  `ordenar_por`, `q`), contagem `Filtros (N)` e paginação `limit`/`offset`.
- Parsing defensivo de query params malformados/vazios (fallback seguro, nunca HTTP 422/500).
- Escape anti-XSS (`<script>alert(1)</script>`) e bloqueio de `javascript:` em `url_origem`.
- Resiliência HTTP `503`: `ViewGoldIndisponivelError` com HTML amigável reutilizando
  `partials/_empty_state.html` e ausência física do arquivo `.duckdb` via `get_db`.
"""

from __future__ import annotations

import inspect
import re
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.testclient import TestClient

from src.api.dependencies import get_db
from src.api.main import create_app
from src.transform.gold_views import criar_view_eventos_acessiveis
from src.web.routers.home import explorar_eventos, pagina_inicial


def _escrever_settings(settings_path: Path, duckdb_path: Path, geojson_path: Path) -> Path:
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
            "titulo": "Monitor Web Home Teste",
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


def _criar_duckdb_cenario_web(
    db_path: Path,
    *,
    incluir_pautas: bool = True,
    incluir_resumo_regional: bool = True,
    datas_antigas: bool = False,
) -> Path:
    """Cria DuckDB Gold sintético cobrindo estágios, esferas, municípios, alertas e Casas."""
    base_data = date(2025, 1, 15) if datas_antigas else date.today()
    d0 = base_data.isoformat()
    d1 = (base_data - timedelta(days=1)).isoformat()
    d2 = (base_data - timedelta(days=2)).isoformat()
    d3 = (base_data - timedelta(days=3)).isoformat()
    d4 = (base_data - timedelta(days=4)).isoformat()
    d_futuro = (base_data + timedelta(days=2)).isoformat()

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
                ("3550308", "São Paulo", "SP", "Município", -23.55, -46.63, 1521.0),
            ],
        )

        if incluir_resumo_regional:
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
                    1::BIGINT AS atos_diretos,
                    0::BIGINT AS atos_mencionados,
                    0::BIGINT AS votacoes_diretas,
                    0::BIGINT AS votacoes_mencionadas,
                    1::BIGINT AS total_alertas,
                    1::BIGINT AS total_ocorrencias
                FROM dim_localidade l
                """
            )

        con.executemany(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "CAMARA:101",
                    "101",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "101",
                    2026,
                    d0,
                    "Amplia repasses emergenciais ao SUS para hospitais regionais.",
                    "Aprovado",
                    "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=101",
                ),
                (
                    "SENADO:202",
                    "202",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "Senado Federal",
                    "PEC",
                    "202",
                    2026,
                    d1,
                    "Reforça financiamento da educação básica e transporte escolar.",
                    "Aprovado",
                    "https://www25.senado.leg.br/web/atividade/materias/-/materia/202",
                ),
                (
                    "QUERIDO_DIARIO:3170206:1",
                    "qd-1",
                    "3170206",
                    "MUNICIPAL",
                    "QUERIDO_DIARIO",
                    "Diário Oficial - Uberlândia",
                    "DECRETO",
                    "450",
                    2026,
                    d2,
                    "Institui mutirão municipal de vacinação e ampliação de postos em Uberlândia.",
                    "Publicado",
                    "https://queridodiario.ok.org.br/uberlandia/450",
                ),
                (
                    "ESTADUAL:MG:ALMG-303",
                    "almg-303",
                    "31",
                    "ESTADUAL",
                    "ESTADUAL",
                    "Assembleia Legislativa de MG",
                    "PL",
                    "303",
                    2026,
                    d3,
                    "Cria programa estadual de saneamento rural em Minas Gerais.",
                    "Em tramitação",
                    "https://www.almg.gov.br/projetos/303",
                ),
                (
                    "QUERIDO_DIARIO:3550308:2",
                    "qd-2",
                    "3550308",
                    "MUNICIPAL",
                    "QUERIDO_DIARIO",
                    "Diário Oficial - São Paulo",
                    "LEI",
                    "980",
                    2026,
                    d4,
                    "Define diretrizes de mobilidade urbana e corredores de ônibus em São Paulo.",
                    "Publicado",
                    "https://queridodiario.ok.org.br/sao-paulo/980",
                ),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_ato_enriquecimento (
                ato_id, hash_ementa, titulo_amigavel, resumo_cidadao,
                palavras_chave, notas_glossario, modelo_llm
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "CAMARA:101",
                    "h101",
                    "Reforço emergencial para hospitais do SUS",
                    "Projeto amplia repasses federais para atendimento hospitalar de urgência.",
                    ["sus", "saúde"],
                    "[]",
                    "deterministico",
                ),
                (
                    "SENADO:202",
                    "h202",
                    "Novo piso para transporte e educação básica",
                    "Proposta garante verba complementar para redes públicas de ensino.",
                    ["educação"],
                    "[]",
                    "deterministico",
                ),
                (
                    "QUERIDO_DIARIO:3170206:1",
                    "hqd1",
                    "Mutirão de vacinação nos bairros de Uberlândia",
                    "Prefeitura amplia horários de postos de saúde em Uberlândia.",
                    ["saúde", "vacinação"],
                    "[]",
                    "deterministico",
                ),
                (
                    "ESTADUAL:MG:ALMG-303",
                    "halmg303",
                    "Saneamento rural para comunidades mineiras",
                    "Programa estadual leva água tratada a distritos rurais de MG.",
                    ["saneamento"],
                    "[]",
                    "deterministico",
                ),
                (
                    "QUERIDO_DIARIO:3550308:2",
                    "hqd2",
                    "Corredores de ônibus e mobilidade em São Paulo",
                    "Lei municipal organiza expansão do transporte coletivo paulistano.",
                    ["mobilidade"],
                    "[]",
                    "deterministico",
                ),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_votacao (
                votacao_id, ato_id, codigo_ibge, esfera, fonte, orgao,
                data_votacao, descricao, resultado, votos_sim, votos_nao, votos_outros, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "VOT_CAMARA:101",
                    "CAMARA:101",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Plenário",
                    d0,
                    "Aprovado o texto-base do reforço hospitalar do SUS.",
                    "Aprovado",
                    320,
                    85,
                    12,
                    "https://www.camara.leg.br/votacoes/101",
                ),
                (
                    "VOT_SENADO:202",
                    "SENADO:202",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "Plenário",
                    d1,
                    "Aprovada em segundo turno a proposta de educação básica.",
                    "Aprovado",
                    58,
                    14,
                    3,
                    "https://www25.senado.leg.br/votacoes/202",
                ),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_votacao_proposicao (votacao_id, ato_id, descricao_efeito)
            VALUES (?, ?, ?)
            """,
            [
                ("VOT_CAMARA:101", "CAMARA:101", "Aprovação em plenário"),
                ("VOT_SENADO:202", "SENADO:202", "Aprovação em segundo turno"),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_ato_tema (ato_id, tema_slug, tema_nome, origem, relevancia)
            VALUES (?, ?, ?, ?, ?)
            """,
            [
                ("CAMARA:101", "saude", "Saúde", "CAMARA_OFICIAL", 1),
                ("SENADO:202", "educacao", "Educação", "SENADO_OFICIAL", 1),
                ("QUERIDO_DIARIO:3170206:1", "saude", "Saúde", "KEYWORD_ENGINE", 1),
                ("ESTADUAL:MG:ALMG-303", "meio-ambiente", "Meio Ambiente", "KEYWORD_ENGINE", 1),
                ("QUERIDO_DIARIO:3550308:2", "mobilidade", "Mobilidade", "KEYWORD_ENGINE", 1),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_alerta (
                alerta_id, ato_id, votacao_id, codigo_ibge, categoria,
                severidade, palavra_chave, trecho
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    "AL-1",
                    None,
                    "VOT_CAMARA:101",
                    "BR",
                    "saude",
                    "CRITICA",
                    "sus",
                    "Amplia repasses emergenciais ao SUS",
                ),
                (
                    "AL-2",
                    None,
                    "VOT_SENADO:202",
                    "BR",
                    "educacao",
                    "ALTA",
                    "educação",
                    "Financiamento da educação básica",
                ),
                (
                    "AL-3",
                    "QUERIDO_DIARIO:3170206:1",
                    None,
                    "3170206",
                    "saude",
                    "ALTA",
                    "vacinação",
                    "Mutirão municipal de vacinação em Uberlândia",
                ),
                (
                    "AL-4",
                    "ESTADUAL:MG:ALMG-303",
                    None,
                    "31",
                    "meio-ambiente",
                    "MEDIA",
                    "saneamento",
                    "Saneamento rural em Minas Gerais",
                ),
            ],
        )

        if incluir_pautas:
            con.executemany(
                """
                INSERT INTO fato_pauta_legislativa (
                    pauta_id, fonte, esfera, casa_legislativa, codigo_ibge, orgao,
                    ato_id, rotulo_proposicao, titulo_item, ementa_item,
                    data_prevista, hora_prevista, situacao, url_origem
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        "CAMARA:P-901",
                        "CAMARA",
                        "FEDERAL",
                        "Câmara dos Deputados",
                        "BR",
                        "Plenário",
                        None,
                        "PL 901/2026",
                        "Votação prevista: isenção de impostos para medicamentos essenciais",
                        "Prevê redução de tributos federais sobre remédios de uso contínuo.",
                        d_futuro,
                        "14:00",
                        "Prevista",
                        "https://www.camara.leg.br/pauta/901",
                    ),
                ],
            )

    return db_path


def _tem_vary_hx_request(headers: dict[str, str] | object) -> bool:
    """Verifica presença do token `HX-Request` no header HTTP `Vary` (com ou sem `Origin`)."""
    bruto = headers.get("vary", "") if hasattr(headers, "get") else ""
    return any(parte.strip().lower() == "hx-request" for parte in str(bruto).split(","))


def _criar_client(tmp_path: Path, db_path: Path) -> TestClient:
    settings_path = _escrever_settings(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "ausente.geojson",
    )
    test_app = create_app(settings_path=settings_path)
    test_app.dependency_overrides[get_db] = _override_db_readonly(db_path)
    return TestClient(test_app)


# ---------------------------------------------------------------------------
# GET / — Página inicial editorial
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_home_editorial_renderiza_busca_destaques_pautas_e_casas(tmp_path: Path) -> None:
    db_path = _criar_duckdb_cenario_web(tmp_path / "gold.duckdb", incluir_pautas=True)

    assert not inspect.iscoroutinefunction(pagina_inicial)
    assert not inspect.iscoroutinefunction(explorar_eventos)

    with _criar_client(tmp_path, db_path) as client:
        resp = client.get("/")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")
    html = resp.text

    # 1. Busca central apontando para /explorar
    assert 'action="/explorar"' in html
    assert 'name="q"' in html

    # 2. Destaques da semana (3–5 eventos priorizando urgência/repercussão)
    assert "Destaques da semana" in html
    assert "Reforço emergencial para hospitais do SUS" in html
    assert "Novo piso para transporte e educação básica" in html
    assert "Saneamento rural para comunidades mineiras" in html
    assert html.index("Reforço emergencial para hospitais do SUS") < html.index(
        "Saneamento rural para comunidades mineiras"
    )
    # Evento sem alerta e mais antigo fica fora do limite de 5 destaques
    assert "Corredores de ônibus e mobilidade em São Paulo" not in html

    # 3. Bloco de atalho para Próximas votações (estagio=PAUTADO)
    assert "Próximas votações" in html
    assert 'href="/explorar?estagio=PAUTADO"' in html
    assert "Votação prevista: isenção de impostos para medicamentos essenciais" in html

    # 4. Cards de acesso rápido às Casas Legislativas (classes sem colisão com Issue #29)
    assert "home-casas-grid" in html
    assert "home-casa-card" in html
    assert 'href="/casas/camara-dos-deputados"' in html
    assert 'href="/casas/senado-federal"' in html
    assert 'href="/casas/diario-oficial-uberlandia"' in html

    # 5. Linguagem cidadã (sem jargão técnico de engenharia)
    assert "Urgente" in html
    assert "Alta atenção" in html
    assert "CRITICA" not in html
    assert "repercussao_score" not in html


@pytest.mark.unit
def test_home_editorial_estado_vazio_proximas_votacoes_e_fallback_destaques(
    tmp_path: Path,
) -> None:
    db_path = _criar_duckdb_cenario_web(
        tmp_path / "gold_sem_pauta.duckdb",
        incluir_pautas=False,
        datas_antigas=True,
    )

    with _criar_client(tmp_path, db_path) as client:
        resp = client.get("/")

    assert resp.status_code == 200
    html = resp.text

    # Fallback editorial quando eventos são anteriores aos últimos 7 dias
    assert "Decisões recentes priorizadas por nível de atenção e repercussão." in html
    assert "Reforço emergencial para hospitais do SUS" in html

    # Estado vazio explicativo quando não houver pautas
    assert "Nenhuma votação em pauta no momento" in html
    assert 'href="/explorar?estagio=VOTADO"' in html


# ---------------------------------------------------------------------------
# GET /explorar — Página completa vs. fragmento HTMX e Vary: HX-Request
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_explorar_pagina_completa_vs_fragmento_htmx_com_vary(tmp_path: Path) -> None:
    db_path = _criar_duckdb_cenario_web(tmp_path / "gold.duckdb")

    with _criar_client(tmp_path, db_path) as client:
        resp_full = client.get("/explorar")
        resp_htmx = client.get("/explorar", headers={"HX-Request": "true"})

    assert resp_full.status_code == 200
    assert resp_full.headers["content-type"].startswith("text/html")
    assert _tem_vary_hx_request(resp_full.headers)

    html_full = resp_full.text
    assert "<!DOCTYPE html>" in html_full
    assert 'id="explorar-busca-input"' in html_full
    assert 'hx-trigger="input changed delay:350ms, search"' in html_full
    assert 'hx-include="#explorar-estado-filtros"' in html_full
    assert 'id="explorar-resultados"' in html_full
    assert 'hx-push-url="true"' in html_full
    assert "Filtros (0)" in html_full

    # Ordem cidadã das abas de estágio: Em pauta | Já votado | Em tramitação | Todos
    pos_pauta = html_full.index("Em pauta")
    pos_votado = html_full.index("Já votado")
    pos_tram = html_full.index("Em tramitação")
    pos_todos = html_full.index("Todos")
    assert pos_pauta < pos_votado < pos_tram < pos_todos

    # Requisição HTMX retorna apenas o fragmento (sem shell base.html) e mantém Vary: HX-Request
    assert resp_htmx.status_code == 200
    assert resp_htmx.headers["content-type"].startswith("text/html")
    assert _tem_vary_hx_request(resp_htmx.headers)

    html_htmx = resp_htmx.text
    assert "<!DOCTYPE html>" not in html_htmx
    assert '<header class="site-header">' not in html_htmx
    assert 'id="explorar-estado-filtros"' in html_htmx
    assert 'class="estagio-tabs"' in html_htmx
    assert 'class="evento-card"' in html_htmx
    assert 'hx-push-url="true"' in html_htmx


@pytest.mark.unit
def test_explorar_filtros_combinados_paginacao_e_limpeza_busca_q(tmp_path: Path) -> None:
    db_path = _criar_duckdb_cenario_web(tmp_path / "gold.duckdb")

    with _criar_client(tmp_path, db_path) as client:
        # 1. Filtro combinado: esfera municipal + UF MG + município Uberlândia + atenção ALTA + ordem
        resp_filtrado = client.get(
            "/explorar",
            params={
                "estagio": "EM_TRAMITACAO",
                "topico": "saude",
                "esfera": "MUNICIPAL",
                "uf": "MG",
                "codigo_ibge": "3170206",
                "severidade": "ALTA",
                "ordenar_por": "repercussao_desc",
                "q": "vacinacao",
            },
        )
        # 2. Paginação com limit=2 e offset=2
        resp_pag1 = client.get("/explorar", params={"limit": "2", "offset": "0"})
        resp_pag2 = client.get("/explorar", params={"limit": "2", "offset": "2"})

    assert resp_filtrado.status_code == 200
    assert _tem_vary_hx_request(resp_filtrado.headers)
    html_filt = resp_filtrado.text

    assert "Mutirão de vacinação nos bairros de Uberlândia" in html_filt
    assert "Reforço emergencial para hospitais do SUS" not in html_filt
    assert "Corredores de ônibus e mobilidade em São Paulo" not in html_filt
    # 5 filtros ativos na gaveta: esfera, uf, codigo_ibge, severidade e ordenar_por != data_desc
    assert "Filtros (5)" in html_filt
    assert "Uberlândia (MG)" in html_filt

    # Sincronização do input externo q: "Limpar tudo" e pill de q NÃO devem usar hx-get
    assert '<a class="explorar-limpar-tudo" href="/explorar">Limpar tudo</a>' in html_filt
    match_pill_q = re.search(
        r'<a\b[^>]*class="filtro-ativo-pill"[^>]*>.*?Busca:.*?</a>',
        html_filt,
        flags=re.DOTALL,
    )
    assert match_pill_q is not None
    assert "hx-get=" not in match_pill_q.group(0)

    # Paginação real limit/offset
    assert resp_pag1.status_code == 200
    assert "Página <strong>1</strong> de <strong>3</strong>" in resp_pag1.text
    assert "offset=2" in resp_pag1.text
    assert resp_pag2.status_code == 200
    assert "Página <strong>2</strong> de <strong>3</strong>" in resp_pag2.text
    assert "offset=4" in resp_pag2.text


@pytest.mark.unit
def test_explorar_funciona_sem_vw_resumo_regional_fallback_municipios(tmp_path: Path) -> None:
    db_path = _criar_duckdb_cenario_web(
        tmp_path / "gold_sem_resumo.duckdb",
        incluir_resumo_regional=False,
    )

    with _criar_client(tmp_path, db_path) as client:
        resp = client.get("/explorar", params={"codigo_ibge": "3170206"})

    assert resp.status_code == 200
    assert "Mutirão de vacinação nos bairros de Uberlândia" in resp.text
    assert "Território 3170206" in resp.text


@pytest.mark.unit
def test_explorar_aba_em_pauta_estado_vazio_sem_e_com_filtros(tmp_path: Path) -> None:
    db_path = _criar_duckdb_cenario_web(
        tmp_path / "gold_sem_pauta_explorar.duckdb",
        incluir_pautas=False,
    )

    with _criar_client(tmp_path, db_path) as client:
        resp_full = client.get("/explorar", params={"estagio": "PAUTADO"})
        resp_htmx = client.get(
            "/explorar",
            params={"estagio": "PAUTADO"},
            headers={"HX-Request": "true"},
        )
        resp_filtrado = client.get(
            "/explorar",
            params={"estagio": "PAUTADO", "esfera": "MUNICIPAL", "q": "saude"},
        )

    # 1. Sem outros filtros restritivos (página completa e fragmento HTMX)
    for resp, eh_parcial in ((resp_full, False), (resp_htmx, True)):
        assert resp.status_code == 200
        assert _tem_vary_hx_request(resp.headers)
        html = resp.text
        if eh_parcial:
            assert "<!DOCTYPE html>" not in html
        assert "Nenhuma votação em pauta no momento" in html
        assert "Ainda não há votações futuras pautadas para este recorte." in html
        assert "Ver o que já foi votado" in html
        assert 'href="/explorar?estagio=VOTADO"' in html
        assert 'hx-get="/explorar?estagio=VOTADO"' in html

    # 2. Com filtros ativos (informa filtros ativos e preserva sincronização da busca q)
    assert resp_filtrado.status_code == 200
    assert _tem_vary_hx_request(resp_filtrado.headers)
    html_filt = resp_filtrado.text
    assert "Nenhuma votação futura pautada para os filtros aplicados" in html_filt
    assert "com os filtros ativos" in html_filt
    match_cta = re.search(
        r'<a\b[^>]*href="/explorar\?estagio=VOTADO"[^>]*>Ver o que já foi votado</a>',
        html_filt,
    )
    assert match_cta is not None
    assert "hx-get=" not in match_cta.group(0)


# ---------------------------------------------------------------------------
# Parsing defensivo de query params malformados
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_explorar_query_params_malformados_fazem_fallback_seguro_sem_erro(
    tmp_path: Path,
) -> None:
    db_path = _criar_duckdb_cenario_web(tmp_path / "gold.duckdb")

    params_malformados = {
        "estagio": "INEXISTENTE",
        "esfera": "GALACTICA",
        "uf": "ZZ",
        "codigo_ibge": "999",
        "severidade": "EXTREMA",
        "ordenar_por": "DROP TABLE fato_alerta",
        "limit": "abc",
        "offset": "-42",
        "data_inicio": "2026-99-99",
        "data_fim": "nao-e-data",
        "topico": "   ",
        "q": "   ",
    }

    with _criar_client(tmp_path, db_path) as client:
        resp_full = client.get("/explorar", params=params_malformados)
        resp_htmx = client.get(
            "/explorar",
            params={
                "limit": "9999",
                "offset": "nao-numero",
                "data_inicio": "2026-12-31",
                "data_fim": "2026-01-01",
            },
            headers={"HX-Request": "true"},
        )

    assert resp_full.status_code == 200
    assert _tem_vary_hx_request(resp_full.headers)
    assert "Filtros (0)" in resp_full.text
    assert "Reforço emergencial para hospitais do SUS" in resp_full.text

    assert resp_htmx.status_code == 200
    assert _tem_vary_hx_request(resp_htmx.headers)
    assert "Reforço emergencial para hospitais do SUS" in resp_htmx.text


# ---------------------------------------------------------------------------
# Segurança Anti-XSS
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_home_e_explorar_escapam_xss_no_banco_e_na_busca_e_bloqueiam_javascript_url(
    tmp_path: Path,
) -> None:
    payload_xss = "<script>alert(1)</script>"
    db_path = tmp_path / "gold_xss.duckdb"
    hoje = date.today().isoformat()

    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)
        con.execute(
            """
            INSERT INTO dim_localidade (
                codigo_ibge, nome, sigla_uf, nivel_geografico, latitude, longitude, area_km2
            ) VALUES ('3170206', ?, 'MG', 'Município', -18.91, -48.27, 4115.0)
            """,
            [f"Uberlândia {payload_xss}"],
        )
        con.execute(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                "CAMARA:XSS1",
                "xss1",
                "3170206",
                "FEDERAL",
                "CAMARA",
                f"Câmara {payload_xss}",
                "PL",
                "777",
                2026,
                hoje,
                f"Ementa segura {payload_xss}",
                "Em tramitação",
                "javascript:alert(1)",
            ],
        )
        con.execute(
            """
            INSERT INTO fato_ato_enriquecimento (
                ato_id, hash_ementa, titulo_amigavel, resumo_cidadao,
                palavras_chave, notas_glossario, modelo_llm
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                "CAMARA:XSS1",
                "hxss1",
                f"Título XSS {payload_xss}",
                f"Resumo XSS {payload_xss}",
                ["segurança"],
                "[]",
                "deterministico",
            ],
        )
        con.execute(
            """
            INSERT INTO fato_ato_tema (ato_id, tema_slug, tema_nome, origem, relevancia)
            VALUES ('CAMARA:XSS1', 'saude', ?, 'CAMARA_OFICIAL', 1.0)
            """,
            [f"Saúde {payload_xss}"],
        )

    with _criar_client(tmp_path, db_path) as client:
        resp_home = client.get("/")
        resp_explorar = client.get("/explorar", params={"q": payload_xss})
        resp_htmx = client.get(
            "/explorar",
            params={"q": payload_xss},
            headers={"HX-Request": "true"},
        )

    for resp in (resp_home, resp_explorar, resp_htmx):
        assert resp.status_code == 200
        assert payload_xss not in resp.text
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in resp.text
        assert "javascript:" not in resp.text.lower()


# ---------------------------------------------------------------------------
# Resiliência HTTP 503 (ViewGoldIndisponivelError vs. arquivo .duckdb ausente)
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_view_gold_indisponivel_retorna_503_html_amigavel_com_empty_state(
    tmp_path: Path,
) -> None:
    # DuckDB existente, porém vazio (sem vw_eventos_acessiveis) -> dispara ViewGoldIndisponivelError
    db_vazio = tmp_path / "gold_sem_view.duckdb"
    with duckdb.connect(str(db_vazio)) as con:
        con.execute("CREATE TABLE controle_vazio (id INTEGER)")

    with _criar_client(tmp_path, db_vazio) as client:
        resp_home = client.get("/")
        resp_explorar = client.get("/explorar")
        resp_htmx = client.get("/explorar", headers={"HX-Request": "true"})

    assert resp_home.status_code == 503
    assert resp_home.headers["content-type"].startswith("text/html")
    assert 'class="empty-state"' in resp_home.text
    assert "Dados em atualização no momento" in resp_home.text

    assert resp_explorar.status_code == 503
    assert resp_explorar.headers["content-type"].startswith("text/html")
    assert _tem_vary_hx_request(resp_explorar.headers)
    assert 'class="empty-state"' in resp_explorar.text

    assert resp_htmx.status_code == 503
    assert resp_htmx.headers["content-type"].startswith("text/html")
    assert _tem_vary_hx_request(resp_htmx.headers)
    assert "<!DOCTYPE html>" not in resp_htmx.text
    assert 'class="empty-state"' in resp_htmx.text


@pytest.mark.unit
def test_banco_fisicamente_ausente_retorna_503_via_get_db(tmp_path: Path) -> None:
    settings_path = _escrever_settings(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "inexistente.duckdb",
        geojson_path=tmp_path / "ausente.geojson",
    )
    test_app = create_app(settings_path=settings_path)

    with TestClient(test_app) as client:
        resp_home = client.get("/")
        resp_explorar = client.get("/explorar")

    assert resp_home.status_code == 503
    assert resp_explorar.status_code == 503
