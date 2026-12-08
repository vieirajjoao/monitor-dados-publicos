"""Camada compartilhada de serviços read-only sobre o DuckDB Gold."""

from __future__ import annotations

from src.api.services.casas_service import listar_casas, obter_casa
from src.api.services.eventos_service import listar_eventos, listar_topicos, obter_evento
from src.api.services.exceptions import ViewGoldIndisponivelError
from src.api.services.mapa_service import (
    obter_mapa_geojson,
    obter_resumo_regional,
    obter_resumo_territorio,
)

__all__ = [
    "ViewGoldIndisponivelError",
    "listar_casas",
    "listar_eventos",
    "listar_topicos",
    "obter_casa",
    "obter_evento",
    "obter_mapa_geojson",
    "obter_resumo_regional",
    "obter_resumo_territorio",
]
