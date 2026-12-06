"""Dependências FastAPI e utilitários de leitura read-only da camada Gold.

Garante:
- Abertura estritamente `read_only=True` do DuckDB via gerador síncrono (`yield`)
  com fechamento garantido em `try/finally`.
- Carregamento seguro de `config/settings.yaml` e do GeoJSON opcional em `app.state`.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Annotated

import duckdb
import orjson
import yaml
from fastapi import Depends, HTTPException, Request

from src.api.schemas import AppSettings

logger = logging.getLogger("api.dependencies")

DEFAULT_SETTINGS_PATH = Path("config/settings.yaml")
SETTINGS_PATH_ENV_VAR = "MONITOR_SETTINGS_PATH"


def resolver_settings_path(settings_path: Path | str | None = None) -> Path:
    """Resolve o caminho do arquivo settings.yaml priorizando override explícito ou env."""
    if settings_path is not None:
        return Path(settings_path)
    env_path = os.getenv(SETTINGS_PATH_ENV_VAR, "").strip()
    if env_path:
        return Path(env_path)
    return DEFAULT_SETTINGS_PATH


def carregar_app_settings(settings_path: Path | str | None = None) -> AppSettings:
    """Carrega e valida `config/settings.yaml` com fallback seguro para defaults."""
    path = resolver_settings_path(settings_path)
    raw_cfg: dict[str, object] = {}

    if path.exists() and path.is_file():
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            raw_cfg = loaded
    else:
        logger.warning(
            "Arquivo de configuração '%s' não encontrado; usando padrões internos da API.",
            path,
        )

    settings = AppSettings.model_validate(raw_cfg)

    # Overrides opcionais via variáveis de ambiente (alinhados a .env.example)
    env_host = os.getenv("MONITOR_API_HOST", "").strip()
    if env_host:
        settings.api.host = env_host

    env_port = os.getenv("MONITOR_API_PORT", "").strip()
    if env_port:
        try:
            porta = int(env_port)
            if 1 <= porta <= 65535:
                settings.api.port = porta
        except ValueError:
            logger.warning("MONITOR_API_PORT inválido ('%s'); mantendo valor do YAML.", env_port)

    env_cors = os.getenv("MONITOR_CORS_ORIGINS", "").strip()
    if env_cors:
        origens = [item.strip() for item in env_cors.split(",") if item.strip()]
        if origens:
            settings.api.cors_origins = origens

    return settings


def carregar_mapa_geojson(geojson_path: Path | str) -> dict[str, object] | None:
    """Pré-carrega `mapa_regionalizado.geojson` opcionalmente em memória.

    Se o arquivo não existir ou estiver inválido, registra aviso e retorna `None`
    sem interromper o startup da API.
    """
    path = Path(geojson_path)
    if not path.exists() or not path.is_file():
        logger.warning(
            "GeoJSON regionalizado opcional não encontrado em '%s'; API iniciará sem malha.",
            path,
        )
        return None

    try:
        payload = orjson.loads(path.read_bytes())
    except Exception as exc:
        logger.warning("Falha ao ler GeoJSON em '%s': %s", path, exc)
        return None

    if (
        not isinstance(payload, dict)
        or payload.get("type") != "FeatureCollection"
        or not isinstance(payload.get("features"), list)
    ):
        logger.warning(
            "Arquivo '%s' não possui estrutura GeoJSON FeatureCollection válida; ignorado.",
            path,
        )
        return None

    logger.info(
        "GeoJSON regionalizado carregado em app.state (%d feições) de '%s'.",
        len(payload["features"]),
        path,
    )
    return payload


def get_settings(request: Request) -> AppSettings:
    """Retorna as configurações carregadas no `app.state` durante o `lifespan`."""
    settings = getattr(request.app.state, "settings", None)
    if isinstance(settings, AppSettings):
        return settings
    return carregar_app_settings()


def get_mapa_geojson(request: Request) -> dict[str, object] | None:
    """Retorna o GeoJSON pré-carregado no `app.state` (ou `None` se ausente)."""
    geojson = getattr(request.app.state, "mapa_geojson", None)
    if isinstance(geojson, dict):
        return geojson
    return None


def get_db(request: Request) -> Iterator[duckdb.DuckDBPyConnection]:
    """Injeta conexão DuckDB estritamente `read_only=True` com fechamento garantido.

    Declarada como função síncrona (`def`) para execução segura no threadpool do FastAPI.
    """
    db_path = getattr(request.app.state, "duckdb_path", None)
    if not isinstance(db_path, Path):
        settings = get_settings(request)
        db_path = Path(settings.paths.duckdb_path)

    if not db_path.exists() or not db_path.is_file():
        logger.error("Banco analítico DuckDB Gold não encontrado em '%s'.", db_path)
        raise HTTPException(
            status_code=503,
            detail="Banco analítico Gold indisponível no momento.",
        )

    try:
        con = duckdb.connect(str(db_path), read_only=True)
    except duckdb.Error as exc:
        logger.error("Erro ao abrir DuckDB Gold em modo read_only ('%s'): %s", db_path, exc)
        raise HTTPException(
            status_code=503,
            detail="Não foi possível conectar ao banco analítico Gold em modo leitura.",
        ) from exc

    try:
        yield con
    finally:
        con.close()


DbConn = Annotated[duckdb.DuckDBPyConnection, Depends(get_db)]
SettingsDep = Annotated[AppSettings, Depends(get_settings)]
MapaGeoJSONDep = Annotated[dict[str, object] | None, Depends(get_mapa_geojson)]
