"""Roteadores SSR (Jinja2 + HTMX) da camada web do Monitor de Dados Públicos."""

from __future__ import annotations

from src.web.routers.home import router as home_router

__all__ = ["home_router"]
