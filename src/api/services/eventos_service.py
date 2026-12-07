"""Serviço read-only para consultas de eventos legislativos e tópicos na camada Gold.

Fonte única de consultas SQL parametrizadas sobre `vw_eventos_acessiveis` e
`fato_ato_tema`, compartilhada entre os roteadores JSON (`src/api/routers/`) e
as futuras rotas SSR (`src/web/routers/`).
"""

from __future__ import annotations

import logging
import unicodedata

import duckdb
import orjson
from pydantic import ValidationError

from src.api.schemas import (
    EventoDetalheSchema,
    EventoResumoSchema,
    FiltrosEventosQuery,
    FiltrosTopicosQuery,
    NotaGlossarioSchema,
    OrdenacaoEventos,
    PaginacaoMeta,
    PlacarVotacaoSchema,
    RespostaPaginada,
    TopicoContagemSchema,
    TopicosRespostaSchema,
)
from src.api.services.exceptions import ViewGoldIndisponivelError

logger = logging.getLogger("api.services.eventos")

# Whitelist estática de cláusulas ORDER BY permitidas (nunca interpolar input do usuário)
_ORDER_BY_WHITELIST: dict[OrdenacaoEventos, str] = {
    "data_desc": "data_evento DESC NULLS LAST, peso_severidade DESC, evento_id ASC",
    "severidade_desc": (
        "peso_severidade DESC, data_evento DESC NULLS LAST, repercussao_score DESC, evento_id ASC"
    ),
    "repercussao_desc": (
        "repercussao_score DESC, data_evento DESC NULLS LAST, peso_severidade DESC, evento_id ASC"
    ),
    "relevancia_regional": (
        "relevancia_regional DESC, data_evento DESC NULLS LAST, peso_severidade DESC, evento_id ASC"
    ),
}

_COLUNAS_RESUMO: tuple[str, ...] = (
    "evento_id",
    "tipo_evento",
    "estagio_evento",
    "ato_id",
    "votacao_id",
    "fonte",
    "esfera",
    "casa_legislativa",
    "casa_slug",
    "orgao",
    "rotulo_oficial",
    "tipo_ato",
    "numero",
    "ano",
    "data_evento",
    "titulo_amigavel",
    "resumo_cidadao",
    "severidade",
    "peso_severidade",
    "total_alertas",
    "topicos",
    "topicos_slugs",
    "palavras_chave",
    "codigo_ibge",
    "localidade_nome",
    "sigla_uf",
    "ufs_relacionadas",
    "relevancia_regional",
    "repercussao_score",
    "votos_sim",
    "votos_nao",
    "votos_outros",
    "total_votos",
    "resultado_votacao",
    "url_origem",
)

_COLUNAS_DETALHE: tuple[str, ...] = (
    *_COLUNAS_RESUMO,
    "ementa_oficial",
    "descricao_votacao",
    "descricao_efeito",
    "categorias_alerta",
    "palavras_alerta",
    "trecho_alerta",
    "notas_glossario",
    "codigos_ibge_relacionados",
    "modelo_llm",
)

_SELECT_RESUMO_SQL = ", ".join(_COLUNAS_RESUMO)
_SELECT_DETALHE_SQL = ", ".join(_COLUNAS_DETALHE)
_MAX_TERMOS_BUSCA = 12


def _normalizar_e_escapar_like(termo: str) -> str:
    """Escapa caracteres curinga de SQL LIKE usando `\\` como caractere de escape."""
    escapado = termo.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escapado}%"


def _extrair_termos_busca(q: str) -> list[str]:
    """Remove acentos (NFKD), converte para minúsculas e extrai termos únicos para busca."""
    nfkd = unicodedata.normalize("NFKD", q)
    sem_acentos = "".join(ch for ch in nfkd if unicodedata.category(ch) != "Mn").lower()
    vistos: set[str] = set()
    termos: list[str] = []
    for parte in sem_acentos.split():
        if parte and parte not in vistos:
            vistos.add(parte)
            termos.append(parte)
            if len(termos) >= _MAX_TERMOS_BUSCA:
                break
    return termos


def _construir_filtros_eventos_sql(filtros: FiltrosEventosQuery) -> tuple[str, list[object]]:
    """Monta cláusula WHERE estritamente parametrizada (`?`) sobre `vw_eventos_acessiveis`."""
    clausulas: list[str] = []
    params: list[object] = []

    if filtros.topico is not None:
        clausulas.append("list_contains(topicos_slugs, ?)")
        params.append(filtros.topico)

    if filtros.esfera is not None:
        clausulas.append("esfera = ?")
        params.append(filtros.esfera)

    if filtros.uf is not None:
        clausulas.append("(sigla_uf = ? OR list_contains(ufs_relacionadas, ?))")
        params.extend([filtros.uf, filtros.uf])

    if filtros.codigo_ibge is not None:
        clausulas.append("(codigo_ibge = ? OR list_contains(codigos_ibge_relacionados, ?))")
        params.extend([filtros.codigo_ibge, filtros.codigo_ibge])

    if filtros.severidade is not None:
        clausulas.append("severidade = ?")
        params.append(filtros.severidade)

    if filtros.estagio is not None:
        clausulas.append("estagio_evento = ?")
        params.append(filtros.estagio)

    if filtros.casa is not None:
        clausulas.append("casa_slug = ?")
        params.append(filtros.casa)

    if filtros.data_inicio is not None:
        clausulas.append("data_evento >= ?")
        params.append(filtros.data_inicio)

    if filtros.data_fim is not None:
        clausulas.append("data_evento <= ?")
        params.append(filtros.data_fim)

    if filtros.q is not None:
        for termo in _extrair_termos_busca(filtros.q):
            clausulas.append(r"texto_busca_norm LIKE ? ESCAPE '\'")
            params.append(_normalizar_e_escapar_like(termo))

    where_sql = f"WHERE {' AND '.join(clausulas)}" if clausulas else ""
    return where_sql, params


def _construir_filtros_topicos_sql(
    filtros: FiltrosTopicosQuery,
    casa_slug: str | None = None,
) -> tuple[str, list[object]]:
    """Monta cláusula WHERE parametrizada (`?`) para agregação de tópicos."""
    clausulas: list[str] = []
    params: list[object] = []

    if filtros.uf is not None:
        clausulas.append("(sigla_uf = ? OR list_contains(ufs_relacionadas, ?))")
        params.extend([filtros.uf, filtros.uf])

    if filtros.esfera is not None:
        clausulas.append("esfera = ?")
        params.append(filtros.esfera)

    if casa_slug is not None:
        clausulas.append("casa_slug = ?")
        params.append(casa_slug)

    where_sql = f"WHERE {' AND '.join(clausulas)}" if clausulas else ""
    return where_sql, params


def _para_lista_str(valor: object) -> list[str]:
    """Converte sequências retornadas pelo DuckDB para `list[str]` ignorando nulos."""
    if valor is None:
        return []
    if isinstance(valor, (list, tuple)):
        return [str(item) for item in valor if item is not None]
    return []


def _parse_notas_glossario(valor: object) -> list[NotaGlossarioSchema]:
    """Deserializa com segurança o campo JSON `notas_glossario` para `NotaGlossarioSchema`."""
    if valor is None:
        return []

    dados: object = valor
    if isinstance(valor, (str, bytes)):
        if isinstance(valor, str) and not valor.strip():
            return []
        try:
            dados = orjson.loads(valor)
        except ValueError as exc:
            logger.warning("Falha ao deserializar notas_glossario JSON: %s", exc)
            return []

    if not isinstance(dados, list):
        return []

    notas: list[NotaGlossarioSchema] = []
    for item in dados:
        if not isinstance(item, dict):
            continue
        try:
            notas.append(NotaGlossarioSchema.model_validate(item))
        except ValidationError as exc:
            logger.warning("Nota de glossário ignorada por formato inválido: %s", exc)
    return notas


def _montar_campos_resumo(row_map: dict[str, object]) -> dict[str, object]:
    """Mapeia uma linha de `vw_eventos_acessiveis` para os campos de `EventoResumoSchema`."""
    tipo_evento = str(row_map["tipo_evento"])
    placar: PlacarVotacaoSchema | None = None
    if tipo_evento == "VOTACAO":
        placar = PlacarVotacaoSchema(
            votos_sim=row_map["votos_sim"],  # type: ignore[arg-type]
            votos_nao=row_map["votos_nao"],  # type: ignore[arg-type]
            votos_outros=row_map["votos_outros"],  # type: ignore[arg-type]
            total_votos=int(row_map["total_votos"] or 0),  # type: ignore[arg-type]
            resultado=row_map["resultado_votacao"],  # type: ignore[arg-type]
        )

    return {
        "evento_id": row_map["evento_id"],
        "tipo_evento": tipo_evento,
        "estagio_evento": row_map["estagio_evento"],
        "ato_id": row_map["ato_id"],
        "votacao_id": row_map["votacao_id"],
        "fonte": row_map["fonte"],
        "esfera": row_map["esfera"],
        "casa_legislativa": row_map["casa_legislativa"],
        "casa_slug": row_map["casa_slug"],
        "orgao": row_map["orgao"],
        "rotulo_oficial": row_map["rotulo_oficial"],
        "tipo_ato": row_map["tipo_ato"],
        "numero": row_map["numero"],
        "ano": row_map["ano"],
        "data_evento": row_map["data_evento"],
        "titulo_amigavel": row_map["titulo_amigavel"],
        "resumo_cidadao": row_map["resumo_cidadao"],
        "severidade": row_map["severidade"],
        "peso_severidade": int(row_map["peso_severidade"] or 0),  # type: ignore[arg-type]
        "total_alertas": int(row_map["total_alertas"] or 0),  # type: ignore[arg-type]
        "topicos": _para_lista_str(row_map["topicos"]),
        "topicos_slugs": _para_lista_str(row_map["topicos_slugs"]),
        "palavras_chave": _para_lista_str(row_map["palavras_chave"]),
        "codigo_ibge": row_map["codigo_ibge"] or "BR",
        "localidade_nome": row_map["localidade_nome"] or "Brasil",
        "sigla_uf": row_map["sigla_uf"],
        "ufs_relacionadas": _para_lista_str(row_map["ufs_relacionadas"]),
        "relevancia_regional": int(row_map["relevancia_regional"] or 0),  # type: ignore[arg-type]
        "repercussao_score": int(row_map["repercussao_score"] or 0),  # type: ignore[arg-type]
        "placar": placar,
        "url_origem": row_map["url_origem"],
    }


def listar_eventos(
    con: duckdb.DuckDBPyConnection,
    filtros: FiltrosEventosQuery,
) -> RespostaPaginada[EventoResumoSchema]:
    """Consulta eventos legislativos paginados em `vw_eventos_acessiveis` (read-only)."""
    where_sql, params = _construir_filtros_eventos_sql(filtros)
    order_by_sql = _ORDER_BY_WHITELIST[filtros.ordenar_por]

    sql_total = f"SELECT COUNT(*)::INTEGER FROM vw_eventos_acessiveis {where_sql}"
    sql_itens = (
        f"SELECT {_SELECT_RESUMO_SQL} "
        f"FROM vw_eventos_acessiveis "
        f"{where_sql} "
        f"ORDER BY {order_by_sql} "
        f"LIMIT ? OFFSET ?"
    )

    try:
        total_row = con.execute(sql_total, params).fetchone()
        total = int(total_row[0]) if total_row and total_row[0] is not None else 0
        rows = con.execute(sql_itens, [*params, filtros.limit, filtros.offset]).fetchall()
    except duckdb.CatalogException as exc:
        logger.error("View vw_eventos_acessiveis indisponível no DuckDB Gold: %s", exc)
        raise ViewGoldIndisponivelError("vw_eventos_acessiveis") from exc

    itens = [
        EventoResumoSchema.model_validate(
            _montar_campos_resumo(dict(zip(_COLUNAS_RESUMO, row, strict=True)))
        )
        for row in rows
    ]

    return RespostaPaginada[EventoResumoSchema](
        itens=itens,
        paginacao=PaginacaoMeta.construir(
            limit=filtros.limit,
            offset=filtros.offset,
            total=total,
        ),
    )


def obter_evento(
    con: duckdb.DuckDBPyConnection,
    evento_id: str,
) -> EventoDetalheSchema | None:
    """Retorna detalhes completos de um evento em `vw_eventos_acessiveis` ou `None`."""
    sql_detalhe = (
        f"SELECT {_SELECT_DETALHE_SQL} "
        f"FROM vw_eventos_acessiveis "
        f"WHERE evento_id = ? "
        f"LIMIT 1"
    )

    try:
        row = con.execute(sql_detalhe, [evento_id]).fetchone()
    except duckdb.CatalogException as exc:
        logger.error("View vw_eventos_acessiveis indisponível no DuckDB Gold: %s", exc)
        raise ViewGoldIndisponivelError("vw_eventos_acessiveis") from exc

    if row is None:
        return None

    row_map = dict(zip(_COLUNAS_DETALHE, row, strict=True))
    campos = _montar_campos_resumo(row_map)
    campos.update(
        {
            "ementa_oficial": row_map["ementa_oficial"],
            "descricao_votacao": row_map["descricao_votacao"],
            "descricao_efeito": row_map["descricao_efeito"],
            "categorias_alerta": _para_lista_str(row_map["categorias_alerta"]),
            "palavras_alerta": _para_lista_str(row_map["palavras_alerta"]),
            "trecho_alerta": row_map["trecho_alerta"],
            "notas_glossario": _parse_notas_glossario(row_map["notas_glossario"]),
            "codigos_ibge_relacionados": _para_lista_str(row_map["codigos_ibge_relacionados"]),
            "modelo_llm": row_map["modelo_llm"],
        }
    )

    return EventoDetalheSchema.model_validate(campos)


def listar_topicos(
    con: duckdb.DuckDBPyConnection,
    filtros: FiltrosTopicosQuery | None = None,
    *,
    casa_slug: str | None = None,
    limite: int | None = None,
) -> TopicosRespostaSchema:
    """Agrega tópicos de `vw_eventos_acessiveis` com filtros opcionais de UF, esfera e Casa."""
    filtros_efetivos = filtros or FiltrosTopicosQuery()
    where_sql, params = _construir_filtros_topicos_sql(
        filtros_efetivos,
        casa_slug=casa_slug,
    )

    limit_sql = ""
    if limite is not None:
        limit_sql = "LIMIT ?"
        params.append(limite)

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
    {limit_sql}
    """

    try:
        rows = con.execute(sql_topicos, params).fetchall()
    except duckdb.CatalogException as exc:
        logger.error("Objetos Gold indisponíveis ao agregar tópicos: %s", exc)
        raise ViewGoldIndisponivelError("vw_eventos_acessiveis") from exc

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
