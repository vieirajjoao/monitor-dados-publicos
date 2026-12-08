"""Testes offline das páginas SSR de Casas Legislativas e Detalhe de Evento (Issue #29).

Valida 100% offline (DuckDB temporário em `tmp_path`, sem rede nem acesso a `data/`):
- `GET /casas`: diretório agrupado por esfera (`Federal`, `Estadual`, `Municipal`),
  resumo de atividade e transparência para Casas/esferas sem coletor direto.
- `GET /casas/{casa_slug}`: cabeçalho institucional, termômetro humano (Aprovados,
  Rejeitados, Em pauta, Em tramitação), temas mais debatidos, abas HTMX filtradas
  exclusivamente para aquela Casa, `Vary: HX-Request`, parsing defensivo de query
  params (`limit`/`offset` inválidos nunca retornam 500) e página `404` amigável.
- `GET /eventos/{evento_id}`: IDs compostos contendo `:` (literal e `%3A`) e `/`,
  meta tags SEO/OpenGraph (`<title>`, `description`, `og:title`, `og:description`,
  `og:type="article"`, `twitter:card`), mini linha do tempo, `_placar_barra.html`,
  `<glossario-popover>`, `<details>` `"Ver texto técnico oficial"`, link sanitizado
  via `safe_url`, escape XSS (inclusive em atributos `<meta>`) e `404` amigável.
- Conformidade arquitetural: rotas síncronas (`def`), fora de `/openapi.json` e `503`
  amigável quando `vw_eventos_acessiveis` não existe.
"""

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
            "titulo": "Monitor Web SSR Teste",
            "versao": "0.6.0-test",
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
    incluir_estadual_e_municipal: bool = True,
    incluir_xss: bool = False,
) -> Path:
    """Cria DuckDB Gold isolado com Casas multiesfera, placar, glossário e cenários XSS."""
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

        atos: list[tuple[object, ...]] = [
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
                "2026-12-01",
                "Altera a Lei 8.080/1990 para ampliar oferta de medicamentos no SUS em Minas Gerais.",
                "Pronta para Pauta",
                "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=1001",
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
                2026,
                "2026-12-02",
                "Altera alíquotas de tributação sobre consumo.",
                "Arquivado",
                "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=1002",
            ),
            (
                "CAMARA:1003",
                "1003",
                "BR",
                "FEDERAL",
                "CAMARA",
                "Câmara dos Deputados",
                "PL",
                "300",
                2026,
                "2026-12-03",
                "Institui programa nacional de transparência orçamentária.",
                "Pronta para Pauta",
                "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=1003",
            ),
            (
                "CAMARA:1004",
                "1004",
                "BR",
                "FEDERAL",
                "CAMARA",
                "Câmara dos Deputados",
                "PL",
                "400",
                2026,
                "2026-12-04",
                "Cria diretrizes para proteção de dados escolares.",
                "Em tramitação",
                "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=1004",
            ),
            (
                "CAMARA:2026/99",
                "2026/99",
                "BR",
                "FEDERAL",
                "CAMARA",
                "Câmara dos Deputados",
                "PL",
                "99",
                2026,
                "2026-12-05",
                "Projeto com barra no identificador para validar rota path.",
                "Em tramitação",
                "https://www.camara.leg.br/proposicoesWeb/fichadetramitacao?idProposicao=99",
            ),
            (
                "SENADO:2001",
                "2001",
                "BR",
                "FEDERAL",
                "SENADO",
                "Senado Federal",
                "PL",
                "55",
                2026,
                "2026-12-05",
                "Diretrizes nacionais de segurança hídrica e preservação ambiental.",
                "Aprovado",
                "https://www25.senado.leg.br/web/atividade/materias/-/materia/2001",
            ),
        ]

        if incluir_estadual_e_municipal:
            atos.extend(
                [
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
                        "Regras estaduais de saneamento básico em Minas Gerais.",
                        "Em tramitação",
                        "https://www.almg.gov.br/projetos/500",
                    ),
                    (
                        "QUERIDO_DIARIO:3170206:2026-12-02:1",
                        "QD-1",
                        "3170206",
                        "MUNICIPAL",
                        "QUERIDO_DIARIO",
                        "Diário Oficial - Uberlândia",
                        "DIARIO_OFICIAL",
                        "6801",
                        2026,
                        "2026-12-02",
                        "Abertura de licitação para reforma de postos de saúde em Uberlândia.",
                        "PUBLICADO",
                        "https://queridodiario.ok.org.br/diario/6801",
                    ),
                ]
            )

        if incluir_xss:
            payload_xss = '<script>alert("xss")</script>'
            payload_attr = '"><meta name="injected" content="bad">'
            atos.append(
                (
                    "CAMARA:XSS-1",
                    "XSS-1",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    f"Casa Teste {payload_xss}",
                    "PL",
                    "666",
                    2026,
                    "2026-12-06",
                    f"Ementa oficial maliciosa {payload_xss} {payload_attr}",
                    "Em tramitação",
                    "javascript:alert(1)",
                )
            )

        con.executemany(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            atos,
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
                    "CAMARA:1001-7",
                    "CAMARA:1001",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "PLEN",
                    "2026-12-03",
                    "Aprovado o requerimento de urgência em Plenário.",
                    1,
                    "APROVADO",
                    312,
                    85,
                    4,
                    "https://www.camara.leg.br/votacoes/1001-7",
                ),
                (
                    "CAMARA:1002-1",
                    "CAMARA:1002",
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
                    "https://www.camara.leg.br/votacoes/1002-1",
                ),
                (
                    "SENADO:2001-1",
                    "SENADO:2001",
                    "BR",
                    "FEDERAL",
                    "SENADO",
                    "SF",
                    "2026-12-05",
                    "Votação nominal aprovada no Senado Federal.",
                    1,
                    "A",
                    52,
                    14,
                    1,
                    "https://www25.senado.leg.br/votacoes/2001-1",
                ),
            ],
        )

        con.execute(
            """
            INSERT INTO fato_votacao_proposicao VALUES (
                'CAMARA:1001-7', 'CAMARA:1001', 'Aprovado requerimento de urgência para texto do SUS'
            )
            """
        )

        temas = [
            ("CAMARA:1001", "56", "Saúde", "saude", "CAMARA_OFICIAL", 2),
            ("CAMARA:1002", "40", "Economia", "economia", "CAMARA_OFICIAL", 2),
            ("CAMARA:1003", "40", "Economia", "economia", "CAMARA_OFICIAL", 2),
            ("CAMARA:1004", "46", "Educação", "educacao", "CAMARA_OFICIAL", 1),
            ("SENADO:2001", "901", "Meio Ambiente", "meio-ambiente", "SENADO_OFICIAL", 2),
        ]
        if incluir_estadual_e_municipal:
            temas.extend(
                [
                    ("ESTADUAL:MG:ALMG-500", "901", "Meio Ambiente", "meio-ambiente", "KEYWORD_ENGINE", 1),
                    (
                        "QUERIDO_DIARIO:3170206:2026-12-02:1",
                        "56",
                        "Saúde",
                        "saude",
                        "KEYWORD_ENGINE",
                        1,
                    ),
                ]
            )
        con.executemany("INSERT INTO fato_ato_tema VALUES (?, ?, ?, ?, ?, ?)", temas)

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
                    "urgência",
                    "constitucional_urgencia",
                    "CRITICA",
                    "Requerimento de urgência aprovado para o SUS",
                    "2026-12-03T12:00:00",
                    False,
                ),
                (
                    "ALT-2",
                    "CAMARA:1003",
                    None,
                    "BR",
                    "orçamento",
                    "orcamento_fiscal",
                    "ALTA",
                    "Transparência orçamentária em pauta",
                    "2026-12-03T13:00:00",
                    False,
                ),
            ],
        )

        mencoes = [
            ("VOTACAO", "CAMARA:1001-7", "BR", "DIRETO"),
            ("VOTACAO", "CAMARA:1001-7", "31", "MENCAO_TEXTUAL"),
            ("VOTACAO", "SENADO:2001-1", "BR", "DIRETO"),
        ]
        if incluir_estadual_e_municipal:
            mencoes.extend(
                [
                    ("ATO", "ESTADUAL:MG:ALMG-500", "31", "DIRETO"),
                    ("ATO", "QUERIDO_DIARIO:3170206:2026-12-02:1", "3170206", "DIRETO"),
                ]
            )
        con.executemany("INSERT INTO fato_mencao_geografica VALUES (?, ?, ?, ?)", mencoes)

        notas_glossario = json.dumps(
            [
                {
                    "id": "requerimento_urgencia",
                    "termo": "Requerimento de Urgência",
                    "categoria": "Rito legislativo",
                    "resumo_curto": "Acelera a votação direto no Plenário.",
                    "explicacao_cidada": (
                        "Dispensa etapas intermediárias nas comissões para acelerar a votação."
                    ),
                }
            ],
            ensure_ascii=False,
        )

        enriquecimentos: list[tuple[object, ...]] = [
            (
                "CAMARA:1001",
                "hash-1001",
                "Ampliação de remédios gratuitos no SUS",
                (
                    "A proposta facilita a distribuição de medicamentos essenciais pelo SUS "
                    "em todo o país, com foco em regiões de maior demanda como Minas Gerais."
                ),
                json.dumps(["SUS", "medicamentos"], ensure_ascii=False),
                notas_glossario,
                "deterministico",
                "2026-12-03T12:05:00",
            ),
            (
                "SENADO:2001",
                "hash-2001",
                "Proteção hídrica e bacias nacionais",
                "Estabelece metas nacionais de proteção para bacias hidrográficas.",
                json.dumps(["água", "meio ambiente"], ensure_ascii=False),
                "[]",
                "deterministico",
                "2026-12-05T10:05:00",
            ),
        ]

        if incluir_xss:
            payload_xss = '<script>alert("xss")</script>'
            payload_attr = '"><meta name="injected" content="bad">'
            notas_xss = json.dumps(
                [
                    {
                        "id": "xss_term",
                        "termo": f"Termo {payload_xss}",
                        "categoria": f"Cat {payload_attr}",
                        "resumo_curto": f"Resumo {payload_xss}",
                        "explicacao_cidada": f"Explicação {payload_attr}",
                    }
                ],
                ensure_ascii=False,
            )
            enriquecimentos.append(
                (
                    "CAMARA:XSS-1",
                    "hash-xss",
                    f"Título seguro {payload_xss} {payload_attr}",
                    f"Resumo cidadão com ataque {payload_xss} {payload_attr}",
                    json.dumps([f"tag {payload_xss}"], ensure_ascii=False),
                    notas_xss,
                    "deterministico",
                    "2026-12-06T10:00:00",
                )
            )

        con.executemany(
            """
            INSERT INTO fato_ato_enriquecimento (
                ato_id, hash_ementa, titulo_amigavel, resumo_cidadao,
                palavras_chave, notas_glossario, modelo_llm, gerado_em
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            enriquecimentos,
        )

    return db_path


@pytest.fixture
def client_web(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[TestClient]:
    db_path = _criar_duckdb_cenario_web(
        tmp_path / "web_casas_eventos.duckdb",
        incluir_estadual_e_municipal=True,
        incluir_xss=True,
    )
    settings_path = _escrever_settings_teste(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        yield client


# ---------------------------------------------------------------------------
# GET /casas — Diretório de Casas Legislativas
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_diretorio_casas_agrupa_por_esfera_e_exibe_resumo(client_web: TestClient) -> None:
    resp = client_web.get("/casas")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")

    html = resp.text
    assert "<!DOCTYPE html>" in html
    assert "Casas Legislativas" in html

    # Ordem fixa das 3 esferas
    pos_federal = html.index('id="esfera-federal"')
    pos_estadual = html.index('id="esfera-estadual"')
    pos_municipal = html.index('id="esfera-municipal"')
    assert pos_federal < pos_estadual < pos_municipal

    # Links e nomes das Casas de cada esfera
    assert 'href="/casas/camara-dos-deputados"' in html
    assert "Câmara dos Deputados" in html
    assert 'href="/casas/senado-federal"' in html
    assert "Senado Federal" in html
    assert 'href="/casas/assembleia-legislativa-de-mg"' in html
    assert "Assembleia Legislativa de MG" in html
    assert 'href="/casas/diario-oficial-uberlandia"' in html
    assert "Diário Oficial - Uberlândia" in html

    # Transparência de cobertura para demais Casas sem coletor direto
    assert "Transparência de cobertura" in html
    assert "CRITICA" not in html
    assert "repercussao_score" not in html


@pytest.mark.unit
def test_diretorio_casas_exibe_transparencia_quando_sem_coletor_estadual_e_municipal(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = _criar_duckdb_cenario_web(
        tmp_path / "somente_federal.duckdb",
        incluir_estadual_e_municipal=False,
        incluir_xss=False,
    )
    settings_path = _escrever_settings_teste(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        resp = client.get("/casas")

    assert resp.status_code == 200
    html = resp.text
    assert "Câmara dos Deputados" in html
    assert "Senado Federal" in html
    assert "Cobertura direta em expansão (Estadual)" in html
    assert "Cobertura direta em expansão (Municipal)" in html
    assert "Sem coletor direto ativo" in html
    assert "projetos federais que citam" in html


# ---------------------------------------------------------------------------
# GET /casas/{casa_slug} — Perfil da Casa, Termômetro, HTMX e Vary
# ---------------------------------------------------------------------------


def _assert_vary_hx_request(resp: object) -> None:
    """Garante presença de `HX-Request` nos tokens do cabeçalho `Vary` (mesmo com CORS `Origin`)."""
    vary_header = getattr(resp, "headers", {}).get("vary", "")
    tokens = {parte.strip().lower() for parte in vary_header.split(",") if parte.strip()}
    assert "hx-request" in tokens, f"Esperado 'HX-Request' em Vary, recebido: {vary_header!r}"


@pytest.mark.unit
def test_casa_detalhe_exibe_cabecalho_termometro_topicos_e_filtra_so_da_casa(
    client_web: TestClient,
) -> None:
    resp = client_web.get("/casas/camara-dos-deputados")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")
    _assert_vary_hx_request(resp)

    html = resp.text
    assert "<!DOCTYPE html>" in html
    assert "Câmara dos Deputados" in html
    assert "Esfera Federal" in html

    # Termômetro humano com 4 métricas
    assert "Termômetro de atividade" in html
    assert "Aprovados" in html
    assert "Rejeitados" in html
    assert "Em pauta" in html
    assert "Em tramitação" in html

    # Temas mais debatidos na Casa
    assert "Temas mais debatidos na Casa" in html
    assert "Economia" in html
    assert "Saúde" in html

    # Feed contém apenas eventos da Câmara (NUNCA Senado, ALMG ou Uberlândia!)
    assert "Ampliação de remédios gratuitos no SUS" in html
    assert "Proteção hídrica e bacias nacionais" not in html
    assert "Regras estaduais de saneamento" not in html
    assert "reforma de postos de saúde em Uberlândia" not in html

    # Normalização de slug com acentos/maiúsculas
    resp_norm = client_web.get("/casas/Câmara dos Deputados")
    assert resp_norm.status_code == 200
    _assert_vary_hx_request(resp_norm)
    assert "Câmara dos Deputados" in resp_norm.text


@pytest.mark.unit
def test_casa_detalhe_htmx_abas_tema_paginacao_e_vary_hx_request(
    client_web: TestClient,
) -> None:
    # 1. Aba HTMX: Já votado (VOTADO) — apenas votações da Câmara
    resp_votado = client_web.get(
        "/casas/camara-dos-deputados",
        params={"estagio": "VOTADO"},
        headers={"HX-Request": "true"},
    )
    assert resp_votado.status_code == 200
    _assert_vary_hx_request(resp_votado)
    html_votado = resp_votado.text
    assert "<!DOCTYPE html>" not in html_votado
    assert "Ampliação de remédios gratuitos no SUS" in html_votado
    assert "Altera alíquotas de tributação" in html_votado
    assert "programa nacional de transparência orçamentária" not in html_votado
    assert "Proteção hídrica e bacias nacionais" not in html_votado
    assert 'hx-push-url="true"' in html_votado

    # 2. Aba HTMX: Em tramitação (EM_TRAMITACAO) — apenas atos em tramitação da Câmara
    resp_tramitacao = client_web.get(
        "/casas/camara-dos-deputados",
        params={"estagio": "EM_TRAMITACAO"},
        headers={"HX-Request": "true"},
    )
    assert resp_tramitacao.status_code == 200
    _assert_vary_hx_request(resp_tramitacao)
    assert "transparência orçamentária" in resp_tramitacao.text
    assert "Ampliação de remédios gratuitos no SUS" not in resp_tramitacao.text
    assert "Regras estaduais de saneamento" not in resp_tramitacao.text

    # 3. Filtro por tema clicado na Casa via HTMX
    resp_tema = client_web.get(
        "/casas/camara-dos-deputados",
        params={"topico": "saude"},
        headers={"HX-Request": "true"},
    )
    assert resp_tema.status_code == 200
    _assert_vary_hx_request(resp_tema)
    assert "Ampliação de remédios gratuitos no SUS" in resp_tema.text
    assert "Limpar tema" in resp_tema.text
    assert "transparência orçamentária" not in resp_tema.text

    # 4. Paginação HTMX na Casa
    resp_pag = client_web.get(
        "/casas/camara-dos-deputados",
        params={"limit": "2", "offset": "2"},
        headers={"HX-Request": "true"},
    )
    assert resp_pag.status_code == 200
    _assert_vary_hx_request(resp_pag)
    assert "Página <strong>2</strong>" in resp_pag.text

    # 5. Estado vazio amigável quando recorte não tem resultados
    resp_vazio = client_web.get(
        "/casas/senado-federal",
        params={"estagio": "PAUTADO"},
        headers={"HX-Request": "true"},
    )
    assert resp_vazio.status_code == 200
    _assert_vary_hx_request(resp_vazio)
    assert "Nenhum registro neste recorte" in resp_vazio.text


@pytest.mark.unit
@pytest.mark.parametrize(
    "params",
    [
        {"limit": "abc", "offset": "xyz"},
        {"limit": "-5", "offset": "-10"},
        {"limit": "0", "offset": ""},
        {"limit": "99999", "offset": "0"},
        {"estagio": "INVALIDO", "ordenar_por": "DROP TABLE", "topico": "   "},
    ],
)
def test_casa_detalhe_parsing_defensivo_nunca_retorna_500_nem_422(
    client_web: TestClient,
    params: dict[str, str],
) -> None:
    resp = client_web.get("/casas/camara-dos-deputados", params=params)
    assert resp.status_code == 200
    _assert_vary_hx_request(resp)
    assert "Câmara dos Deputados" in resp.text


@pytest.mark.unit
def test_casa_inexistente_retorna_404_amigavel(client_web: TestClient) -> None:
    resp = client_web.get("/casas/casa-que-nao-existe")
    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith("text/html")
    assert "Casa Legislativa não encontrada" in resp.text
    assert 'href="/casas"' in resp.text


# ---------------------------------------------------------------------------
# GET /eventos/{evento_id} — Detalhe, SEO/OpenGraph, IDs com ':', XSS e 404
# ---------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    "caminho_evento",
    [
        "/eventos/VOT:CAMARA:1001-7",
        "/eventos/VOT%3ACAMARA%3A1001-7",
    ],
)
def test_evento_detalhe_com_dois_pontos_seo_opengraph_timeline_placar_glossario_e_details(
    client_web: TestClient,
    caminho_evento: str,
) -> None:
    resp = client_web.get(caminho_evento)
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")

    html = resp.text
    # SEO e OpenGraph / Twitter Card
    assert "<title>Ampliação de remédios gratuitos no SUS — Monitor de Dados Públicos Brasileiros</title>" in html
    assert '<meta\n    name="description"' in html or 'name="description"' in html
    assert '<meta property="og:type" content="article" />' in html
    assert '<meta property="og:title" content="Ampliação de remédios gratuitos no SUS" />' in html
    assert 'property="og:description"' in html
    assert '<meta name="twitter:card" content="summary" />' in html
    assert '<meta name="twitter:title" content="Ampliação de remédios gratuitos no SUS" />' in html

    # Mini linha do tempo (estágio atual = Já votado)
    assert 'class="linha-tempo"' in html
    assert 'aria-current="step"' in html
    assert "Em tramitação" in html
    assert "Em pauta" in html
    assert "Já votado" in html

    # Placar visual (_placar_barra.html)
    assert 'class="placar-barra"' in html
    assert "APROVADO" in html
    assert "401 votos" in html
    assert "312" in html
    assert "85" in html

    # Glossário interativo (<glossario-popover>)
    assert "<glossario-popover" in html
    assert 'termo="Requerimento de Urgência"' in html
    assert "Acelera a votação direto no Plenário." in html

    # <details> Ver texto técnico oficial
    assert "<details" in html
    assert "Ver texto técnico oficial" in html
    assert "Altera a Lei 8.080/1990" in html
    assert "Aprovado o requerimento de urgência em Plenário." in html

    # Link oficial sanitizado com rel="noopener noreferrer"
    assert 'href="https://www.camara.leg.br/votacoes/1001-7"' in html
    assert 'target="_blank"' in html
    assert 'rel="noopener noreferrer"' in html

    # Sem jargões técnicos expostos
    assert "CRITICA" not in html
    assert "repercussao_score" not in html
    assert "MENCAO_TEXTUAL" not in html


@pytest.mark.unit
@pytest.mark.parametrize(
    ("caminho", "trecho_esperado"),
    [
        (
            "/eventos/ATO:QUERIDO_DIARIO:3170206:2026-12-02:1",
            "reforma de postos de saúde em Uberlândia",
        ),
        (
            "/eventos/ATO%3AQUERIDO_DIARIO%3A3170206%3A2026-12-02%3A1",
            "reforma de postos de saúde em Uberlândia",
        ),
        (
            "/eventos/ATO:CAMARA:2026/99",
            "Projeto com barra no identificador",
        ),
    ],
)
def test_evento_detalhe_aceita_multiplos_dois_pontos_e_barra_no_id(
    client_web: TestClient,
    caminho: str,
    trecho_esperado: str,
) -> None:
    resp = client_web.get(caminho)
    assert resp.status_code == 200
    assert trecho_esperado in resp.text


@pytest.mark.unit
def test_evento_detalhe_escapa_xss_em_html_e_meta_tags_e_bloqueia_javascript_url(
    client_web: TestClient,
) -> None:
    resp = client_web.get("/eventos/ATO:CAMARA:XSS-1")
    assert resp.status_code == 200
    html = resp.text

    # Nenhum script ou tag injetada pode aparecer sem escape
    assert '<script>alert("xss")</script>' not in html
    assert 'name="injected"' not in html
    assert "javascript:" not in html.lower()
    assert "Acessar documento oficial" not in html

    # Conteúdo escapado presente no HTML e nos atributos <meta>
    assert "&lt;script&gt;alert(&#34;xss&#34;)&lt;/script&gt;" in html
    assert "&#34;&gt;&lt;meta name=&#34;injected&#34;" in html


@pytest.mark.unit
def test_casa_detalhe_escapa_xss_no_nome_da_casa_e_meta_tags(client_web: TestClient) -> None:
    # A Casa com payload XSS possui slug ASCII normalizado
    resp = client_web.get("/casas/casa-teste-script-alert-xss-script")
    assert resp.status_code == 200
    html = resp.text

    assert '<script>alert("xss")</script>' not in html
    assert "&lt;script&gt;alert(&#34;xss&#34;)&lt;/script&gt;" in html
    assert "javascript:" not in html.lower()


@pytest.mark.unit
@pytest.mark.parametrize(
    "caminho_inexistente",
    [
        "/eventos/INEXISTENTE:999",
        "/eventos/VOT%3ANAO%3AEXISTE",
        "/eventos/%20%20",
    ],
)
def test_evento_inexistente_retorna_404_amigavel(
    client_web: TestClient,
    caminho_inexistente: str,
) -> None:
    resp = client_web.get(caminho_inexistente)
    assert resp.status_code == 404
    assert resp.headers["content-type"].startswith("text/html")
    assert "Evento legislativo não encontrado" in resp.text
    assert 'href="/casas"' in resp.text


# ---------------------------------------------------------------------------
# Resiliência 503, OpenAPI limpo e rotas estritamente síncronas (def)
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_rotas_web_view_ausente_retorna_503_fora_do_openapi_e_sincronas(
    tmp_path: Path,
) -> None:
    db_vazio = tmp_path / "sem_view.duckdb"
    duckdb.connect(str(db_vazio)).close()

    settings_path = _escrever_settings_teste(
        tmp_path / "settings.yaml",
        duckdb_path=db_vazio,
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    test_app = create_app(settings_path=settings_path)

    with TestClient(test_app) as client:
        resp_casas = client.get("/casas")
        assert resp_casas.status_code == 503
        assert resp_casas.headers["content-type"].startswith("text/html")
        assert "Dados temporariamente indisponíveis" in resp_casas.text

        resp_casa = client.get("/casas/camara-dos-deputados")
        assert resp_casa.status_code == 503
        _assert_vary_hx_request(resp_casa)

        resp_evento = client.get("/eventos/VOT:CAMARA:1001-7")
        assert resp_evento.status_code == 503

        # /openapi.json permanece limpo (nenhuma rota SSR exposta)
        spec = client.get("/openapi.json").json()
        for rota_web in ("/casas", "/casas/{casa_slug}", "/eventos/{evento_id:path}", "/eventos/{evento_id}"):
            assert rota_web not in spec["paths"]

    # Todas as rotas SSR devem ser síncronas (`def`)
    rotas_web: list[tuple[str, object]] = []
    for route in test_app.routes:
        if isinstance(route, APIRoute) and (
            route.path.startswith("/casas") or route.path.startswith("/eventos")
        ):
            rotas_web.append((route.path, route.endpoint))
        elif hasattr(route, "effective_route_contexts"):
            for ctx in route.effective_route_contexts():
                if ctx.path.startswith("/casas") or ctx.path.startswith("/eventos"):
                    rotas_web.append((ctx.path, ctx.endpoint))

    assert {path for path, _ in rotas_web} == {
        "/casas",
        "/casas/{casa_slug}",
        "/eventos/{evento_id:path}",
    }
    for path, endpoint in rotas_web:
        assert not inspect.iscoroutinefunction(endpoint), (
            f"Rota SSR '{path}' deve ser declarada como 'def' síncrona."
        )
