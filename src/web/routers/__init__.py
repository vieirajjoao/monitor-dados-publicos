"""Roteadores SSR (Jinja2 + HTMX) da camada Web (`src/web/routers/`)."""

from __future__ import annotations

from src.web.routers.casas import router as casas_web_router
from src.web.routers.eventos import router as eventos_web_router
from src.web.routers.mapa import mapa_web_router

__all__ = ["casas_web_router", "eventos_web_router", "mapa_web_router"]
