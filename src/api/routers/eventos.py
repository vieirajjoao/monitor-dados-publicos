"""Roteador FastAPI read-only para consulta e detalhamento de eventos legislativos.

Camada fina sobre `src/api/services/eventos_service.py`:
- `GET /api/v1/eventos`: listagem paginada com filtros combinados (incluindo
  `estagio` e `casa`), busca sem acentos e ordenação controlada por whitelist.
- `GET /api/v1/eventos/{evento_id}`: detalhamento completo de um evento, incluindo
  `notas_glossario` deserializado em `NotaGlossarioSchema`.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.dependencies import DbConn
from src.api.schemas import (
    EventoDetalheSchema,
    EventoResumoSchema,
    FiltrosEventosQuery,
    RespostaPaginada,
)
from src.api.services import ViewGoldIndisponivelError, eventos_service

router = APIRouter(prefix="/eventos", tags=["Eventos"])


@router.get(
    "",
    response_model=RespostaPaginada[EventoResumoSchema],
    summary="Listar eventos legislativos com filtros, busca e ordenação",
)
def listar_eventos(
    con: DbConn,
    filtros: Annotated[FiltrosEventosQuery, Query()],
) -> RespostaPaginada[EventoResumoSchema]:
    """Lista eventos legislativos de `vw_eventos_acessiveis` com paginação real.

    Rota declarada como `def` (síncrona) para execução no threadpool sem bloquear
    o event loop ao consultar o DuckDB em modo `read_only=True`.
    """
    try:
        return eventos_service.listar_eventos(con, filtros)
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc


@router.get(
    "/{evento_id}",
    response_model=EventoDetalheSchema,
    summary="Obter detalhamento completo de um evento legislativo",
)
def obter_evento(
    evento_id: str,
    con: DbConn,
) -> EventoDetalheSchema:
    """Retorna os detalhes completos de um evento em `vw_eventos_acessiveis` ou HTTP 404.

    Rota declarada como `def` (síncrona) para execução segura no threadpool.
    """
    try:
        evento = eventos_service.obter_evento(con, evento_id)
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc

    if evento is None:
        raise HTTPException(
            status_code=404,
            detail=f"Evento '{evento_id}' não encontrado.",
        )
    return evento
