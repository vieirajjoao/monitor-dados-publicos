"""Rotas SSR da página de mapa interativo e gaveta territorial HTMX (Issue #30).

Regras obrigatórias garantidas:
- Zero SQL direto neste módulo: reutiliza exclusivamente `src.api.services.mapa_service`
  e `src.api.services.eventos_service`.
- Rotas estritamente síncronas (`def`) com `DbConn` (`read_only=True`) para despacho no
  threadpool sem bloquear o event loop.
- `response_class=HTMLResponse` e `include_in_schema=False` para manter `/openapi.json`
  exclusivo para a API REST.
"""

from __future__ import annotations

import re
from typing import Annotated, cast

from fastapi import APIRouter, Query, Request
from fastapi.responses import HTMLResponse

from src.api.dependencies import DbConn
from src.api.schemas import (
    UFS_VALIDAS,
    FiltrosEventosQuery,
    SeveridadeAlerta,
    normalizar_slug_ascii,
)
from src.api.services import ViewGoldIndisponivelError, eventos_service, mapa_service
from src.web.templating import montar_query, render_template

router = APIRouter(include_in_schema=False)
mapa_web_router = router

_CODIGO_TERRITORIO_RE = re.compile(r"^(?:BR|\d{2}|\d{7})$")
_SEVERIDADES_VALIDAS: frozenset[str] = frozenset({"CRITICA", "ALTA", "MEDIA", "BAIXA"})
_LIMITE_EVENTOS_DRAWER = 5


def _normalizar_topico_web(valor: str | None) -> str | None:
    """Normaliza filtro opcional de tópico para slug ASCII ou `None`."""
    if valor is None:
        return None
    limpo = valor.strip()
    if not limpo:
        return None
    return normalizar_slug_ascii(limpo)


def _normalizar_severidade_web(valor: str | None) -> SeveridadeAlerta | None:
    """Normaliza severidade opcional aceitando apenas valores da whitelist."""
    if valor is None:
        return None
    norm = valor.strip().upper()
    if norm in _SEVERIDADES_VALIDAS:
        return cast(SeveridadeAlerta, norm)
    return None


@router.get("/mapa", response_class=HTMLResponse, include_in_schema=False)
def pagina_mapa(
    request: Request,
    con: DbConn,
    topico: Annotated[str | None, Query()] = None,
    severidade: Annotated[str | None, Query()] = None,
) -> HTMLResponse:
    """Renderiza a página de mapa interativo em tela cheia com barra flutuante e gaveta."""
    topico_ativo = _normalizar_topico_web(topico)
    severidade_ativa = _normalizar_severidade_web(severidade)

    try:
        topicos_resp = eventos_service.listar_topicos(con)
        resumo_geral = mapa_service.obter_resumo_regional(con)
    except ViewGoldIndisponivelError:
        return render_template(
            request,
            "pages/mapa.html",
            {
                "pagina_ativa": "mapa",
                "indisponivel": True,
                "topicos_disponiveis": [],
                "topico_ativo": "",
                "severidade_ativa": "",
                "resumo_geral": None,
            },
            status_code=503,
        )

    return render_template(
        request,
        "pages/mapa.html",
        {
            "pagina_ativa": "mapa",
            "indisponivel": False,
            "topicos_disponiveis": topicos_resp.itens,
            "topico_ativo": topico_ativo or "",
            "severidade_ativa": severidade_ativa or "",
            "resumo_geral": resumo_geral,
        },
    )


@router.get(
    "/partials/territorio/{codigo_ibge}",
    response_class=HTMLResponse,
    include_in_schema=False,
)
def parcial_territorio(
    request: Request,
    codigo_ibge: str,
    con: DbConn,
    topico: Annotated[str | None, Query()] = None,
    severidade: Annotated[str | None, Query()] = None,
) -> HTMLResponse:
    """Renderiza o fragmento HTMX da gaveta lateral com resumo cidadão e top 5 eventos."""
    codigo_norm = codigo_ibge.strip().upper()
    if not _CODIGO_TERRITORIO_RE.match(codigo_norm):
        return render_template(
            request,
            "partials/_territorio_drawer.html",
            {
                "indisponivel": False,
                "nao_encontrado": True,
                "territorio": None,
            },
            status_code=404,
        )

    topico_ativo = _normalizar_topico_web(topico)
    severidade_ativa = _normalizar_severidade_web(severidade)

    try:
        territorio = mapa_service.obter_resumo_territorio(con, codigo_norm)
        if territorio is None:
            return render_template(
                request,
                "partials/_territorio_drawer.html",
                {
                    "indisponivel": False,
                    "nao_encontrado": True,
                    "territorio": None,
                },
                status_code=404,
            )

        if len(codigo_norm) == 7:
            filtros_eventos = FiltrosEventosQuery(
                codigo_ibge=codigo_norm,
                topico=topico_ativo,
                severidade=severidade_ativa,
                ordenar_por="data_desc",
                limit=_LIMITE_EVENTOS_DRAWER,
                offset=0,
            )
            params_explorar: dict[str, object] = {
                "codigo_ibge": codigo_norm,
                "topico": topico_ativo,
                "severidade": severidade_ativa,
            }
        else:
            sigla_uf = (territorio.sigla_uf or "").strip().upper()
            uf_alvo: str | None
            if codigo_norm == "BR":
                uf_alvo = "BR"
            elif sigla_uf in UFS_VALIDAS:
                uf_alvo = sigla_uf
            else:
                uf_alvo = None

            if uf_alvo is not None:
                filtros_eventos = FiltrosEventosQuery(
                    uf=uf_alvo,
                    topico=topico_ativo,
                    severidade=severidade_ativa,
                    ordenar_por="data_desc",
                    limit=_LIMITE_EVENTOS_DRAWER,
                    offset=0,
                )
                params_explorar = {
                    "uf": uf_alvo,
                    "topico": topico_ativo,
                    "severidade": severidade_ativa,
                }
            else:
                filtros_eventos = FiltrosEventosQuery(
                    codigo_ibge=codigo_norm,
                    topico=topico_ativo,
                    severidade=severidade_ativa,
                    ordenar_por="data_desc",
                    limit=_LIMITE_EVENTOS_DRAWER,
                    offset=0,
                )
                params_explorar = {
                    "codigo_ibge": codigo_norm,
                    "topico": topico_ativo,
                    "severidade": severidade_ativa,
                }

        eventos_resp = eventos_service.listar_eventos(con, filtros_eventos)
    except ViewGoldIndisponivelError:
        return render_template(
            request,
            "partials/_territorio_drawer.html",
            {
                "indisponivel": True,
                "nao_encontrado": False,
                "territorio": None,
            },
            status_code=503,
        )

    decisoes_locais = territorio.atos_diretos + territorio.votacoes_diretas
    projetos_federais_citam = territorio.atos_mencionados + territorio.votacoes_mencionadas
    alertas_ativos = territorio.total_alertas
    url_ver_todos = f"/explorar{montar_query(params_explorar)}"

    return render_template(
        request,
        "partials/_territorio_drawer.html",
        {
            "indisponivel": False,
            "nao_encontrado": False,
            "territorio": territorio,
            "decisoes_locais": decisoes_locais,
            "projetos_federais_citam": projetos_federais_citam,
            "alertas_ativos": alertas_ativos,
            "eventos_recentes": eventos_resp.itens,
            "total_eventos_territorio": eventos_resp.paginacao.total,
            "url_ver_todos": url_ver_todos,
        },
    )
