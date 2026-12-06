"""Roteador FastAPI read-only para agregação de tópicos legislativos.

Expõe `GET /api/v1/topicos`, agregando `vw_eventos_acessiveis` com filtros
opcionais de `uf` e `esfera` e resolvendo o nome canônico de cada slug via CTE
deduplicada sobre `fato_ato_tema` para evitar desalinhamentos lexicográficos.
"""

from __future__ import annotations

import logging
from typing import Annotated

import duckdb
from fastapi import APIRouter, HTTPException, Query

from src.api.dependencies import DbConn
from src.api.schemas import (
    FiltrosTopicosQuery,
    TopicoContagemSchema,
    TopicosRespostaSchema,
)

logger = logging.getLogger("api.routers.topicos")

router = APIRouter(prefix="/topicos", tags=["Tópicos"])


def _construir_filtros_topicos_sql(
    filtros: FiltrosTopicosQuery,
) -> tuple[str, list[object]]:
    """Monta cláusula WHERE parametrizada (`?`) para `vw_eventos_acessiveis`."""
    clausulas: list[str] = []
    params: list[object] = []

    if filtros.uf is not None:
        clausulas.append("(sigla_uf = ? OR list_contains(ufs_relacionadas, ?))")
        params.extend([filtros.uf, filtros.uf])

    if filtros.esfera is not None:
        clausulas.append("esfera = ?")
        params.append(filtros.esfera)

    where_sql = f"WHERE {' AND '.join(clausulas)}" if clausulas else ""
    return where_sql, params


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
    where_sql, params = _construir_filtros_topicos_sql(filtros)

    sql_topicos = f"""
    WITH eventos_filtrados AS (
        SELECT
            evento_id,
            severidade,
            topicos_slugs
        FROM vw_eventos_acessiveis
        {where_sql}
    ),
    topicos_expandidos AS (
        SELECT
            evento_id,
            severidade,
            UNNEST(topicos_slugs) AS slug
        FROM eventos_filtrados
    ),
    nomes_por_slug AS (
        SELECT
            tema_slug AS slug,
            FIRST(
                tema_nome
                ORDER BY
                    CASE WHEN origem = 'CAMARA_OFICIAL' THEN 0 ELSE 1 END,
                    COALESCE(relevancia, 0) DESC,
                    tema_nome ASC
            ) AS nome
        FROM fato_ato_tema
        GROUP BY tema_slug
    )
    SELECT
        t.slug,
        COALESCE(n.nome, t.slug) AS nome,
        COUNT(DISTINCT t.evento_id)::INTEGER AS total_eventos,
        COUNT(DISTINCT t.evento_id) FILTER (WHERE t.severidade = 'CRITICA')::INTEGER
            AS total_alertas_criticos
    FROM topicos_expandidos t
    LEFT JOIN nomes_por_slug n ON n.slug = t.slug
    WHERE t.slug IS NOT NULL AND TRIM(t.slug) <> ''
    GROUP BY t.slug, COALESCE(n.nome, t.slug)
    ORDER BY total_eventos DESC, total_alertas_criticos DESC, t.slug ASC
    """

    try:
        rows = con.execute(sql_topicos, params).fetchall()
    except duckdb.CatalogException as exc:
        logger.error("Objetos Gold indisponíveis ao agregar tópicos: %s", exc)
        raise HTTPException(
            status_code=503,
            detail="View analítica vw_eventos_acessiveis indisponível no banco Gold.",
        ) from exc

    itens = [
        TopicoContagemSchema(
            slug=str(row[0]),
            nome=str(row[1]),
            total_eventos=int(row[2]),
            total_alertas_criticos=int(row[3]),
        )
        for row in rows
    ]

    return TopicosRespostaSchema(
        total_topicos=len(itens),
        itens=itens,
    )
