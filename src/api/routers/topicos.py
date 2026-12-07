"""Roteador FastAPI read-only para agregação de tópicos legislativos.

Camada fina sobre `src/api/services/eventos_service.py` expondo `GET /api/v1/topicos`
com filtros opcionais de `uf` e `esfera`.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.dependencies import DbConn
from src.api.schemas import FiltrosTopicosQuery, TopicosRespostaSchema
from src.api.services import ViewGoldIndisponivelError, eventos_service

router = APIRouter(prefix="/topicos", tags=["Tópicos"])


@router.get(
    "",
    response_model=TopicosRespostaSchema,
    summary="Listar tópicos legislativos com contagem de eventos e alertas críticos",
)
def listar_topicos(
    con: DbConn,
    filtros: Annotated[FiltrosTopicosQuery, Query()],
) -> TopicosRespostaSchema:
    """Agrega os tópicos presentes em `vw_eventos_acessiveis` (com filtros opcionais).

    Rota declarada como `def` (síncrona) para execução no threadpool sem bloquear
    o event loop ao consultar o DuckDB em modo `read_only=True`.
    """
    try:
        return eventos_service.listar_topicos(con, filtros)
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc
