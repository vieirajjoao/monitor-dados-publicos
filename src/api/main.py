"""Núcleo da aplicação FastAPI read-only do Monitor de Dados Públicos Brasileiros.

Configura:
- Ciclo de vida (`lifespan`) carregando `config/settings.yaml` e `mapa_regionalizado.geojson`
  opcional em `app.state`.
- Serialização rápida com `ORJSONResponse`.
- Middleware CORS explícito (sem credenciais abertas com wildcard).
- Metadados OpenAPI (`openapi_tags`) estruturados para os domínios da API.
- Endpoint síncrono `GET /health` consultando o DuckDB em modo `read_only=True`.
- Servimento do frontend estático em `GET /` (`index.html`) e `/static` (`StaticFiles`).
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import duckdb
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, ORJSONResponse
from fastapi.staticfiles import StaticFiles

from src.api.dependencies import (
    DbConn,
    MapaGeoJSONDep,
    SettingsDep,
    carregar_app_settings,
    carregar_mapa_geojson,
)
from src.api.routers import casas_router, eventos_router, mapa_router, topicos_router
from src.api.schemas import ContagensGold, HealthResponse
from src.web.routers import casas_web_router, eventos_web_router, mapa_web_router

logger = logging.getLogger("api.main")

STATIC_DIR = Path(__file__).resolve().parent.parent / "app" / "static"
INDEX_HTML_PATH = STATIC_DIR / "index.html"

OPENAPI_TAGS: list[dict[str, str]] = [
    {
        "name": "Saúde",
        "description": (
            "Diagnóstico operacional da API, conectividade read-only ao DuckDB Gold "
            "e status do cache GeoJSON."
        ),
    },
    {
        "name": "Eventos",
        "description": (
            "Consulta paginada e detalhamento de votações e atos legislativos em "
            "linguagem simples (Issue #8)."
        ),
    },
    {
        "name": "Tópicos",
        "description": (
            "Facetas e contagens por tema legislativo e categoria de alerta (Issues #8 e #9)."
        ),
    },
    {
        "name": "Mapa",
        "description": (
            "Agregações territoriais e malhas GeoJSON enriquecidas por UF e município (Issue #9)."
        ),
    },
    {
        "name": "Casas",
        "description": (
            "Diretório e estatísticas agregadas por Casa Legislativa "
            "(Câmara, Senado, Assembleias e Diários Oficiais — Issue #26)."
        ),
    },
]

# Whitelist estática de tabelas/views consultadas no diagnóstico /health
_TABELAS_CONTAGEM_HEALTH: tuple[tuple[str, str], ...] = (
    ("localidades", "dim_localidade"),
    ("atos", "fato_ato_legislativo"),
    ("votacoes", "fato_votacao"),
    ("alertas", "fato_alerta"),
    ("eventos_acessiveis", "vw_eventos_acessiveis"),
)

_TABELAS_TIMESTAMP_HEALTH: tuple[str, ...] = (
    "fato_ato_legislativo",
    "fato_votacao",
)


def _coletar_diagnostico_gold(
    con: duckdb.DuckDBPyConnection,
) -> tuple[ContagensGold, bool, datetime | None]:
    """Consulta existência de tabelas/views, contagens e última atualização na camada Gold."""
    rows = con.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = ?
        """,
        ["main"],
    ).fetchall()
    tabelas_existentes = {str(row[0]) for row in rows}

    contagens_dict: dict[str, int] = {}
    for campo, nome_objeto in _TABELAS_CONTAGEM_HEALTH:
        if nome_objeto in tabelas_existentes:
            resultado = con.execute(f"SELECT COUNT(*) FROM {nome_objeto}").fetchone()
            contagens_dict[campo] = int(resultado[0]) if resultado else 0
        else:
            contagens_dict[campo] = 0

    vw_disponivel = "vw_eventos_acessiveis" in tabelas_existentes

    ultima_atualizacao: datetime | None = None
    for tabela_ts in _TABELAS_TIMESTAMP_HEALTH:
        if tabela_ts not in tabelas_existentes:
            continue
        col_row = con.execute(
            """
            SELECT 1
            FROM information_schema.columns
            WHERE table_schema = ? AND table_name = ? AND column_name = ?
            LIMIT 1
            """,
            ["main", tabela_ts, "atualizado_em"],
        ).fetchone()
        if not col_row:
            continue
        max_row = con.execute(f"SELECT MAX(atualizado_em) FROM {tabela_ts}").fetchone()
        valor = max_row[0] if max_row else None
        if isinstance(valor, datetime) and (
            ultima_atualizacao is None or valor > ultima_atualizacao
        ):
            ultima_atualizacao = valor

    return ContagensGold(**contagens_dict), vw_disponivel, ultima_atualizacao


def health(
    con: DbConn,
    settings: SettingsDep,
    mapa_geojson: MapaGeoJSONDep,
) -> HealthResponse:
    """Retorna o status operacional da API, contagens da camada Gold e cache GeoJSON.

    Rota declarada estritamente como `def` para despachar queries síncronas do DuckDB
    no threadpool sem bloquear o event loop.
    """
    contagens, vw_disponivel, ultima_atualizacao = _coletar_diagnostico_gold(con)

    features = mapa_geojson.get("features") if isinstance(mapa_geojson, dict) else None
    geojson_carregado = isinstance(features, list)
    geojson_feicoes = len(features) if isinstance(features, list) else 0

    return HealthResponse(
        status="ok" if vw_disponivel else "degraded",
        versao=settings.api.versao,
        ambiente=settings.projeto.ambiente,
        duckdb_disponivel=True,
        vw_eventos_acessiveis_disponivel=vw_disponivel,
        geojson_carregado=geojson_carregado,
        geojson_feicoes=geojson_feicoes,
        contagens=contagens,
        ultima_atualizacao=ultima_atualizacao,
        timestamp_utc=datetime.now(UTC),
    )


def servir_frontend() -> FileResponse:
    """Entrega a página principal do dashboard interativo (`src/app/static/index.html`).

    Declarada como função síncrona (`def`) para execução segura no threadpool.
    """
    return FileResponse(INDEX_HTML_PATH, media_type="text/html; charset=utf-8")


def create_app(settings_path: Path | str | None = None) -> FastAPI:
    """Constrói e configura a instância principal da aplicação FastAPI."""
    initial_settings = carregar_app_settings(settings_path)

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncIterator[None]:
        settings = carregar_app_settings(settings_path)
        duckdb_path = Path(settings.paths.duckdb_path)
        geojson_path = Path(settings.paths.mapa_geojson_path)

        fastapi_app.state.settings = settings
        fastapi_app.state.duckdb_path = duckdb_path
        fastapi_app.state.geojson_path = geojson_path
        fastapi_app.state.mapa_geojson = carregar_mapa_geojson(geojson_path)

        logger.info(
            "API iniciada | versao=%s | ambiente=%s | duckdb=%s | geojson_carregado=%s",
            settings.api.versao,
            settings.projeto.ambiente,
            duckdb_path,
            fastapi_app.state.mapa_geojson is not None,
        )
        try:
            yield
        finally:
            fastapi_app.state.mapa_geojson = None
            logger.info("API encerrada com limpeza de estado.")

    fastapi_app = FastAPI(
        title=initial_settings.api.titulo,
        version=initial_settings.api.versao,
        description=initial_settings.api.descricao,
        default_response_class=ORJSONResponse,
        openapi_tags=OPENAPI_TAGS,
        lifespan=lifespan,
    )

    fastapi_app.add_middleware(
        CORSMiddleware,
        allow_origins=list(initial_settings.api.cors_origins),
        allow_credentials=False,
        allow_methods=["GET", "OPTIONS"],
        allow_headers=["Accept", "Content-Type"],
    )

    fastapi_app.add_api_route(
        "/health",
        health,
        methods=["GET"],
        response_model=HealthResponse,
        tags=["Saúde"],
        summary="Diagnóstico operacional da API e da camada Gold",
    )

    fastapi_app.include_router(eventos_router, prefix="/api/v1")
    fastapi_app.include_router(topicos_router, prefix="/api/v1")
    fastapi_app.include_router(mapa_router, prefix="/api/v1")
    fastapi_app.include_router(casas_router, prefix="/api/v1")

    fastapi_app.include_router(casas_web_router)
    fastapi_app.include_router(eventos_web_router)
    fastapi_app.include_router(mapa_web_router)

    fastapi_app.add_api_route(
        "/",
        servir_frontend,
        methods=["GET"],
        include_in_schema=False,
    )
    if STATIC_DIR.is_dir():
        fastapi_app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    return fastapi_app


app = create_app()
