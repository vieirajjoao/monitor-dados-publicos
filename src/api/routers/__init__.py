"""Roteadores versionados (`/api/v1`) da camada FastAPI read-only."""

from __future__ import annotations

from src.api.routers.casas import router as casas_router
from src.api.routers.eventos import router as eventos_router
from src.api.routers.mapa import router as mapa_router
from src.api.routers.topicos import router as topicos_router

__all__ = ["casas_router", "eventos_router", "mapa_router", "topicos_router"]
