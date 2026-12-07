"""Exceções de domínio da camada de serviços read-only (`src/api/services/`).

Mantém a camada de serviços desacoplada de respostas HTTP do FastAPI para
permitir reutilização tanto por roteadores JSON (`/api/v1`) quanto por rotas
SSR Jinja2 (`src/web/`).
"""

from __future__ import annotations


class ViewGoldIndisponivelError(RuntimeError):
    """Sinaliza ausência de tabela ou view analítica esperada no DuckDB Gold."""

    def __init__(self, objeto: str, detalhe: str | None = None) -> None:
        self.objeto = objeto
        self.detalhe = detalhe or f"View analítica {objeto} indisponível no banco Gold."
        super().__init__(self.detalhe)
