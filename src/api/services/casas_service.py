"""Serviço read-only para agregação e perfil de Casas Legislativas (Issue #26).

Consolida métricas sobre `vw_eventos_acessiveis` agrupadas estritamente por
`casa_slug` (garantindo 1 registro canônico por Casa), aplicando filtros
opcionais sobre os atributos canônicos da Casa e reutilizando `listar_topicos`
para os principais temas no detalhamento.
"""

from __future__ import annotations

import logging

import duckdb

from src.api.schemas import (
    CasaDetalheSchema,
    CasaResumoSchema,
    CasasRespostaSchema,
    FiltrosCasasQuery,
    FiltrosTopicosQuery,
    normalizar_slug_ascii,
)
from src.api.services.eventos_service import listar_topicos
from src.api.services.exceptions import ViewGoldIndisponivelError

logger = logging.getLogger("api.services.casas")

_COLUNAS_CASA_RESUMO: tuple[str, ...] = (
    "casa_slug",
    "casa_legislativa",
    "esfera",
    "sigla_uf",
    "total_eventos",
    "total_votacoes",
    "total_aprovados",
    "total_rejeitados",
    "total_em_tramitacao",
    "total_em_pauta",
    "total_alertas",
    "total_alertas_criticos",
    "ultimo_evento_em",
)

_CTE_CASAS_AGREGADAS_SQL = """
WITH casas_agregadas AS (
    SELECT
        casa_slug,
        COALESCE(
            MODE(casa_legislativa ORDER BY casa_legislativa ASC),
            casa_slug
        ) AS casa_legislativa,
        COALESCE(
            MODE(esfera ORDER BY esfera ASC),
            'FEDERAL'
        ) AS esfera,
        MODE(sigla_uf ORDER BY sigla_uf ASC) FILTER (
            WHERE sigla_uf IS NOT NULL AND TRIM(sigla_uf) <> ''
        ) AS sigla_uf,
        COUNT(DISTINCT evento_id)::INTEGER AS total_eventos,
        COUNT(DISTINCT evento_id) FILTER (
            WHERE estagio_evento = 'VOTADO'
        )::INTEGER AS total_votacoes,
        COUNT(DISTINCT evento_id) FILTER (
            WHERE estagio_evento = 'VOTADO'
              AND (
                  UPPER(TRIM(COALESCE(resultado_votacao, ''))) = 'A'
                  OR UPPER(TRIM(COALESCE(resultado_votacao, ''))) LIKE 'APROVAD%'
              )
        )::INTEGER AS total_aprovados,
        COUNT(DISTINCT evento_id) FILTER (
            WHERE estagio_evento = 'VOTADO'
              AND (
                  UPPER(TRIM(COALESCE(resultado_votacao, ''))) = 'R'
                  OR UPPER(TRIM(COALESCE(resultado_votacao, ''))) LIKE 'REJEITAD%'
              )
        )::INTEGER AS total_rejeitados,
        COUNT(DISTINCT evento_id) FILTER (
            WHERE estagio_evento = 'EM_TRAMITACAO'
        )::INTEGER AS total_em_tramitacao,
        COUNT(DISTINCT evento_id) FILTER (
            WHERE estagio_evento = 'PAUTADO'
        )::INTEGER AS total_em_pauta,
        COALESCE(SUM(total_alertas), 0)::INTEGER AS total_alertas,
        COUNT(DISTINCT evento_id) FILTER (
            WHERE severidade = 'CRITICA'
        )::INTEGER AS total_alertas_criticos,
        MAX(data_evento) AS ultimo_evento_em
    FROM vw_eventos_acessiveis
    WHERE casa_slug IS NOT NULL AND TRIM(casa_slug) <> ''
    GROUP BY casa_slug
)
"""

_SELECT_CASA_RESUMO_SQL = ", ".join(_COLUNAS_CASA_RESUMO)


def _construir_filtros_casas_sql(
    filtros: FiltrosCasasQuery,
) -> tuple[str, list[object]]:
    """Monta cláusula WHERE parametrizada (`?`) sobre atributos canônicos da Casa."""
    clausulas: list[str] = []
    params: list[object] = []

    if filtros.esfera is not None:
        clausulas.append("esfera = ?")
        params.append(filtros.esfera)

    if filtros.uf is not None:
        clausulas.append("UPPER(COALESCE(sigla_uf, '')) = ?")
        params.append(filtros.uf)

    where_sql = f"WHERE {' AND '.join(clausulas)}" if clausulas else ""
    return where_sql, params


def _linha_para_casa_resumo(row: tuple[object, ...]) -> CasaResumoSchema:
    """Converte tupla retornada pelo DuckDB em `CasaResumoSchema`."""
    return CasaResumoSchema.model_validate(
        dict(zip(_COLUNAS_CASA_RESUMO, row, strict=True))
    )


def listar_casas(
    con: duckdb.DuckDBPyConnection,
    filtros: FiltrosCasasQuery | None = None,
) -> CasasRespostaSchema:
    """Lista Casas Legislativas agregadas por `casa_slug` com filtros opcionais canônicos."""
    filtros_efetivos = filtros or FiltrosCasasQuery()
    where_sql, params = _construir_filtros_casas_sql(filtros_efetivos)

    sql = f"""
    {_CTE_CASAS_AGREGADAS_SQL}
    SELECT {_SELECT_CASA_RESUMO_SQL}
    FROM casas_agregadas
    {where_sql}
    ORDER BY total_eventos DESC, total_alertas DESC, casa_slug ASC
    """

    try:
        rows = con.execute(sql, params).fetchall()
    except duckdb.CatalogException as exc:
        logger.error("View vw_eventos_acessiveis indisponível ao listar casas: %s", exc)
        raise ViewGoldIndisponivelError("vw_eventos_acessiveis") from exc

    itens = [_linha_para_casa_resumo(row) for row in rows]
    return CasasRespostaSchema(total_casas=len(itens), itens=itens)


def obter_casa(
    con: duckdb.DuckDBPyConnection,
    casa_slug: str,
    *,
    limite_topicos: int = 10,
) -> CasaDetalheSchema | None:
    """Retorna perfil agregado e top tópicos de uma Casa Legislativa ou `None` se inexistente."""
    slug_norm = normalizar_slug_ascii(casa_slug)
    if slug_norm is None:
        return None

    sql = f"""
    {_CTE_CASAS_AGREGADAS_SQL}
    SELECT {_SELECT_CASA_RESUMO_SQL}
    FROM casas_agregadas
    WHERE casa_slug = ?
    LIMIT 1
    """

    try:
        row = con.execute(sql, [slug_norm]).fetchone()
    except duckdb.CatalogException as exc:
        logger.error("View vw_eventos_acessiveis indisponível ao obter casa '%s': %s", slug_norm, exc)
        raise ViewGoldIndisponivelError("vw_eventos_acessiveis") from exc

    if row is None:
        return None

    resumo = _linha_para_casa_resumo(row)
    topicos = listar_topicos(
        con,
        FiltrosTopicosQuery(),
        casa_slug=slug_norm,
        limite=limite_topicos,
    )

    return CasaDetalheSchema(
        **resumo.model_dump(),
        top_topicos=topicos.itens,
    )
