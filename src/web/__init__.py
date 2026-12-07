"""Camada Web SSR (Jinja2 + HTMX) do Monitor de Dados Públicos Brasileiros.

Faz parte do runtime web leve e respeita estritamente o isolamento em relação
à pipeline de ingestão/geoprocessamento (Issue #26 / #27).
"""

from __future__ import annotations

from src.web.templating import (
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

__all__ = [
    "TEMPLATES_DIR",
    "classe_estagio",
    "classe_impacto",
    "data_relativa",
    "is_htmx_request",
    "label_esfera",
    "label_estagio",
    "label_impacto",
    "montar_query",
    "render_template",
    "safe_url",
    "templates",
    "urlencode_path",
]
