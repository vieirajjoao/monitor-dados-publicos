"""Endpoints geoespaciais de mapa coroplético e resumo regional (Issue #9).

Regras garantidas:
- Leitura estritamente `read_only=True` no DuckDB Gold via `DbConn`.
- Rotas declaradas como funções síncronas (`def`) para despacho no threadpool.
- Consumo do GeoJSON pré-carregado em `app.state.mapa_geojson` via `MapaGeoJSONDep`,
  sem releitura de disco por requisição e sem mutação do dicionário compartilhado.
- Consultas SQL exclusivamente parametrizadas (`?`).
"""

from __future__ import annotations

import re
import unicodedata
from typing import Annotated

import duckdb
from fastapi import APIRouter, HTTPException, Query

from src.api.dependencies import DbConn, MapaGeoJSONDep
from src.api.schemas import (
    KpisRegionaisSchema,
    MapaGeoJSONRespostaSchema,
    MapaResumoRespostaSchema,
    ResumoRegionalSchema,
    SeveridadeAlerta,
)

router = APIRouter(tags=["Mapa"])

_RE_SLUG_INVALIDO = re.compile(r"[^a-z0-9]+")

_COLUNAS_RESUMO_REGIONAL: tuple[str, ...] = (
    "codigo_ibge",
    "nome",
    "sigla_uf",
    "nivel_geografico",
    "latitude",
    "longitude",
    "area_km2",
    "atos_diretos",
    "atos_mencionados",
    "votacoes_diretas",
    "votacoes_mencionadas",
    "total_alertas",
    "total_ocorrencias",
)

_COLUNAS_LOCALIDADE_DESCRITIVAS: tuple[str, ...] = (
    "codigo_ibge",
    "nome",
    "sigla_uf",
    "nivel_geografico",
    "latitude",
    "longitude",
    "area_km2",
)

_METRICAS_ZERADAS_BASE: dict[str, int] = {
    "atos_diretos": 0,
    "atos_mencionados": 0,
    "votacoes_diretas": 0,
    "votacoes_mencionadas": 0,
    "total_alertas": 0,
    "total_ocorrencias": 0,
}

_METRICAS_ZERADAS_FILTRADAS: dict[str, object] = {
    **_METRICAS_ZERADAS_BASE,
    "alertas_criticos": 0,
    "severidade_maxima": None,
}


def _normalizar_topico(topico: str | None) -> tuple[str, str] | None:
    """Normaliza o filtro `topico` para `(slug_ascii, texto_minusculo)` ou `None`."""
    if topico is None:
        return None
    bruto = topico.strip().lower()
    if not bruto:
        return None
    normalizado = unicodedata.normalize("NFKD", bruto)
    sem_acentos = normalizado.encode("ascii", "ignore").decode("ascii")
    slug = _RE_SLUG_INVALIDO.sub("-", sem_acentos).strip("-")
    return (slug or bruto, bruto)


def _normalizar_uf(uf: str | None) -> str | None:
    """Normaliza sigla de UF com `.strip().upper()`, convertendo strings vazias em `None`."""
    if uf is None:
        return None
    limpa = uf.strip().upper()
    return limpa or None


def _normalizar_texto_opcional(valor: str | None) -> str | None:
    """Normaliza filtro textual opcional removendo espaços laterais."""
    if valor is None:
        return None
    limpo = valor.strip()
    return limpo or None


def _objeto_gold_existe(con: duckdb.DuckDBPyConnection, nome_objeto: str) -> bool:
    """Verifica existência de tabela ou view no schema `main` via query parametrizada."""
    row = con.execute(
        """
        SELECT 1
        FROM information_schema.tables
        WHERE table_schema = ? AND table_name = ?
        LIMIT 1
        """,
        ["main", nome_objeto],
    ).fetchone()
    return row is not None


def _extrair_codigo_ibge_feicao(feicao: dict[str, object]) -> str:
    """Extrai o código IBGE de uma feição GeoJSON (`codigo_ibge`, `codarea` ou `id`)."""
    raw_props = feicao.get("properties")
    props = raw_props if isinstance(raw_props, dict) else {}
    for chave in ("codigo_ibge", "codarea"):
        valor = props.get(chave)
        if valor is not None:
            texto = str(valor).strip()
            if texto:
                return texto
    feat_id = feicao.get("id")
    if feat_id is not None:
        texto_id = str(feat_id).strip()
        if texto_id:
            return texto_id
    return ""


def _consultar_resumo_regional_por_codigo(
    con: duckdb.DuckDBPyConnection,
) -> dict[str, dict[str, object]]:
    """Consulta `vw_resumo_regional` indexada por `codigo_ibge`."""
    if not _objeto_gold_existe(con, "vw_resumo_regional"):
        raise HTTPException(
            status_code=503,
            detail="View analítica vw_resumo_regional indisponível na camada Gold.",
        )

    colunas_sql = ", ".join(_COLUNAS_RESUMO_REGIONAL)
    rows = con.execute(f"SELECT {colunas_sql} FROM vw_resumo_regional").fetchall()
    por_codigo: dict[str, dict[str, object]] = {}
    for row in rows:
        registro = dict(zip(_COLUNAS_RESUMO_REGIONAL, row, strict=True))
        codigo = str(registro["codigo_ibge"]).strip()
        por_codigo[codigo] = registro
    return por_codigo


def _consultar_localidades_descritivas(
    con: duckdb.DuckDBPyConnection,
) -> dict[str, dict[str, object]]:
    """Consulta metadados descritivos de `dim_localidade` quando a tabela existir."""
    if not _objeto_gold_existe(con, "dim_localidade"):
        return {}
    colunas_sql = ", ".join(_COLUNAS_LOCALIDADE_DESCRITIVAS)
    rows = con.execute(f"SELECT {colunas_sql} FROM dim_localidade").fetchall()
    por_codigo: dict[str, dict[str, object]] = {}
    for row in rows:
        registro = dict(zip(_COLUNAS_LOCALIDADE_DESCRITIVAS, row, strict=True))
        codigo = str(registro["codigo_ibge"]).strip()
        por_codigo[codigo] = registro
    return por_codigo


def _consultar_metricas_filtradas_por_codigo(
    con: duckdb.DuckDBPyConnection,
    topico_norm: tuple[str, str] | None,
    severidade: SeveridadeAlerta | None,
) -> dict[str, dict[str, object]]:
    """Agrega ocorrências de `vw_eventos_acessiveis` por `codigo_ibge` sob filtros ativos.

    Diferencia vínculos diretos (`cod_rel = codigo_ibge`) de menções textuais
    (`cod_rel <> codigo_ibge`) ao expandir `codigos_ibge_relacionados`.
    """
    if not _objeto_gold_existe(con, "vw_eventos_acessiveis"):
        raise HTTPException(
            status_code=503,
            detail="View analítica vw_eventos_acessiveis indisponível na camada Gold.",
        )

    condicoes: list[str] = ["1 = 1"]
    params: list[object] = []

    if topico_norm is not None:
        topico_slug, topico_bruto = topico_norm
        condicoes.append("(list_contains(topicos_slugs, ?) OR list_contains(categorias_alerta, ?))")
        params.extend([topico_slug, topico_bruto])

    if severidade is not None:
        condicoes.append("severidade = ?")
        params.append(severidade)

    where_sql = " AND ".join(condicoes)
    sql = f"""
        WITH eventos_filtrados AS (
            SELECT
                evento_id,
                tipo_evento,
                codigo_ibge,
                codigos_ibge_relacionados,
                total_alertas,
                severidade,
                peso_severidade
            FROM vw_eventos_acessiveis
            WHERE {where_sql}
        ),
        expandido_bruto AS (
            SELECT
                evento_id,
                tipo_evento,
                codigo_ibge,
                UNNEST(codigos_ibge_relacionados) AS cod_rel,
                total_alertas,
                severidade,
                peso_severidade
            FROM eventos_filtrados
        ),
        expandido AS (
            SELECT DISTINCT
                evento_id,
                tipo_evento,
                codigo_ibge,
                cod_rel,
                total_alertas,
                severidade,
                peso_severidade
            FROM expandido_bruto
            WHERE cod_rel IS NOT NULL
        )
        SELECT
            cod_rel AS codigo_ibge,
            COUNT(DISTINCT evento_id) FILTER (
                WHERE tipo_evento = 'ATO' AND cod_rel = codigo_ibge
            )::INTEGER AS atos_diretos,
            COUNT(DISTINCT evento_id) FILTER (
                WHERE tipo_evento = 'ATO' AND cod_rel <> codigo_ibge
            )::INTEGER AS atos_mencionados,
            COUNT(DISTINCT evento_id) FILTER (
                WHERE tipo_evento = 'VOTACAO' AND cod_rel = codigo_ibge
            )::INTEGER AS votacoes_diretas,
            COUNT(DISTINCT evento_id) FILTER (
                WHERE tipo_evento = 'VOTACAO' AND cod_rel <> codigo_ibge
            )::INTEGER AS votacoes_mencionadas,
            COALESCE(SUM(total_alertas), 0)::INTEGER AS total_alertas,
            COUNT(DISTINCT evento_id)::INTEGER AS total_ocorrencias,
            COUNT(DISTINCT evento_id) FILTER (
                WHERE severidade = 'CRITICA'
            )::INTEGER AS alertas_criticos,
            ARG_MAX(severidade, peso_severidade) AS severidade_maxima
        FROM expandido
        GROUP BY cod_rel
    """

    rows = con.execute(sql, params).fetchall()
    por_codigo: dict[str, dict[str, object]] = {}
    for row in rows:
        codigo = str(row[0]).strip()
        por_codigo[codigo] = {
            "atos_diretos": int(row[1]),
            "atos_mencionados": int(row[2]),
            "votacoes_diretas": int(row[3]),
            "votacoes_mencionadas": int(row[4]),
            "total_alertas": int(row[5]),
            "total_ocorrencias": int(row[6]),
            "alertas_criticos": int(row[7]),
            "severidade_maxima": str(row[8]) if row[8] is not None else None,
        }
    return por_codigo


@router.get(
    "/mapa/geojson",
    response_model=MapaGeoJSONRespostaSchema,
    summary="Retorna GeoJSON regionalizado enriquecido com métricas da camada Gold",
)
def obter_mapa_geojson(
    con: DbConn,
    mapa_geojson: MapaGeoJSONDep,
    topico: Annotated[
        str | None,
        Query(
            description=(
                "Slug de tópico legislativo ou categoria de alerta para recoloração dinâmica."
            ),
        ),
    ] = None,
    severidade: Annotated[
        SeveridadeAlerta | None,
        Query(
            description=(
                "Severidade de alerta (`CRITICA`, `ALTA`, `MEDIA`, `BAIXA`) para filtragem."
            ),
        ),
    ] = None,
) -> MapaGeoJSONRespostaSchema:
    """Mescla métricas ao vivo da Gold nas feições pré-carregadas em `app.state.mapa_geojson`.

    Nunca relê o GeoJSON do disco nem muta o dicionário compartilhado em memória:
    gera cópias rasas de cada feição e de suas `properties` por resposta.
    """
    features_base = mapa_geojson.get("features") if isinstance(mapa_geojson, dict) else None
    if not isinstance(features_base, list) or not features_base:
        return MapaGeoJSONRespostaSchema(
            type="FeatureCollection",
            features=[],
            total_feicoes=0,
        )

    topico_norm = _normalizar_topico(topico)
    filtros_ativos = (topico_norm is not None) or (severidade is not None)

    feicoes_enriquecidas: list[dict[str, object]] = []

    if filtros_ativos:
        metricas_por_codigo = _consultar_metricas_filtradas_por_codigo(
            con=con,
            topico_norm=topico_norm,
            severidade=severidade,
        )
        localidades_por_codigo = _consultar_localidades_descritivas(con)

        for feicao in features_base:
            if not isinstance(feicao, dict):
                continue
            raw_props = feicao.get("properties")
            props_copia: dict[str, object] = (
                dict(raw_props) if isinstance(raw_props, dict) else {}
            )
            codigo = _extrair_codigo_ibge_feicao(feicao)

            if codigo and codigo in localidades_por_codigo:
                for campo, valor in localidades_por_codigo[codigo].items():
                    if props_copia.get(campo) is None and valor is not None:
                        props_copia[campo] = valor

            metricas = metricas_por_codigo.get(codigo, _METRICAS_ZERADAS_FILTRADAS)
            props_copia.update(metricas)

            feicoes_enriquecidas.append({**feicao, "properties": props_copia})
    else:
        resumo_por_codigo = _consultar_resumo_regional_por_codigo(con)

        for feicao in features_base:
            if not isinstance(feicao, dict):
                continue
            raw_props = feicao.get("properties")
            props_copia = dict(raw_props) if isinstance(raw_props, dict) else {}
            codigo = _extrair_codigo_ibge_feicao(feicao)

            if codigo and codigo in resumo_por_codigo:
                props_copia.update(resumo_por_codigo[codigo])
            else:
                props_copia.update(_METRICAS_ZERADAS_BASE)

            feicoes_enriquecidas.append({**feicao, "properties": props_copia})

    return MapaGeoJSONRespostaSchema(
        type="FeatureCollection",
        features=feicoes_enriquecidas,
        total_feicoes=len(feicoes_enriquecidas),
    )


@router.get(
    "/regioes/resumo",
    response_model=MapaResumoRespostaSchema,
    summary="Retorna resumo tabular regionalizado e KPIs consolidados",
)
def obter_resumo_regional(
    con: DbConn,
    uf: Annotated[
        str | None,
        Query(description="Filtro opcional por sigla de UF (ex.: `MG`, `SP`, `BR`)."),
    ] = None,
    nivel_geografico: Annotated[
        str | None,
        Query(
            description=(
                "Filtro opcional por nível geográfico IBGE "
                "(ex.: `Unidade da Federação`, `Município`)."
            ),
        ),
    ] = None,
    somente_com_ocorrencias: Annotated[
        bool,
        Query(
            description=(
                "Quando verdadeiro, retorna apenas localidades com `total_ocorrencias > 0`."
            ),
        ),
    ] = False,
) -> MapaResumoRespostaSchema:
    """Consulta `vw_resumo_regional` em modo read-only e consolida KPIs territoriais."""
    if not _objeto_gold_existe(con, "vw_resumo_regional"):
        raise HTTPException(
            status_code=503,
            detail="View analítica vw_resumo_regional indisponível na camada Gold.",
        )

    condicoes: list[str] = ["1 = 1"]
    params: list[object] = []

    uf_norm = _normalizar_uf(uf)
    if uf_norm is not None:
        condicoes.append("UPPER(COALESCE(sigla_uf, '')) = ?")
        params.append(uf_norm)

    nivel_norm = _normalizar_texto_opcional(nivel_geografico)
    if nivel_norm is not None:
        condicoes.append("LOWER(COALESCE(nivel_geografico, '')) = LOWER(?)")
        params.append(nivel_norm)

    if somente_com_ocorrencias:
        condicoes.append("total_ocorrencias > 0")

    colunas_sql = ", ".join(_COLUNAS_RESUMO_REGIONAL)
    where_sql = " AND ".join(condicoes)
    sql = f"""
        SELECT {colunas_sql}
        FROM vw_resumo_regional
        WHERE {where_sql}
        ORDER BY total_ocorrencias DESC, total_alertas DESC, nome ASC
    """
    rows = con.execute(sql, params).fetchall()

    regioes = [
        ResumoRegionalSchema.model_validate(
            dict(zip(_COLUNAS_RESUMO_REGIONAL, row, strict=True))
        )
        for row in rows
    ]

    kpis = KpisRegionaisSchema(
        total_atos_diretos=sum(item.atos_diretos for item in regioes),
        total_atos_mencionados=sum(item.atos_mencionados for item in regioes),
        total_votacoes_diretas=sum(item.votacoes_diretas for item in regioes),
        total_votacoes_mencionadas=sum(item.votacoes_mencionadas for item in regioes),
        total_alertas=sum(item.total_alertas for item in regioes),
        total_ocorrencias=sum(item.total_ocorrencias for item in regioes),
        localidades_com_ocorrencias=sum(1 for item in regioes if item.total_ocorrencias > 0),
    )

    return MapaResumoRespostaSchema(
        total_localidades=len(regioes),
        kpis=kpis,
        regioes=regioes,
    )
