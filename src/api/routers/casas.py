"""Roteador FastAPI read-only para diretório e perfil de Casas Legislativas (Issue #26).

Camada fina sobre `src/api/services/casas_service.py`:
- `GET /api/v1/casas`: agregado por `casa_slug` com totais de aprovados, rejeitados,
  em tramitação, em pauta e alertas.
- `GET /api/v1/casas/{casa_slug}`: perfil completo + top tópicos da Casa (ou HTTP 404).
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.dependencies import DbConn
from src.api.schemas import (
    CasaDetalheSchema,
    CasasRespostaSchema,
    FiltrosCasasQuery,
)
from src.api.services import ViewGoldIndisponivelError, casas_service

router = APIRouter(prefix="/casas", tags=["Casas"])


@router.get(
    "",
    response_model=CasasRespostaSchema,
    summary="Listar Casas Legislativas com totais agregados de tramitação, votações e alertas",
)
def listar_casas(
    con: DbConn,
    filtros: Annotated[FiltrosCasasQuery, Query()],
) -> CasasRespostaSchema:
    """Agrega eventos de `vw_eventos_acessiveis` por `casa_slug` em modo `read_only=True`.

    Rota declarada como `def` (síncrona) para execução segura no threadpool.
    """
    try:
        return casas_service.listar_casas(con, filtros)
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc


@router.get(
    "/{casa_slug}",
    response_model=CasaDetalheSchema,
    summary="Obter perfil agregado e principais tópicos de uma Casa Legislativa",
)
def obter_casa(
    casa_slug: str,
    con: DbConn,
) -> CasaDetalheSchema:
    """Retorna o perfil e top tópicos de uma Casa Legislativa ou HTTP 404 se inexistente.

    Rota declarada como `def` (síncrona) para execução segura no threadpool.
    """
    try:
        casa = casas_service.obter_casa(con, casa_slug)
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc

    if casa is None:
        raise HTTPException(
            status_code=404,
            detail=f"Casa legislativa '{casa_slug}' não encontrada.",
        )
    return casa
