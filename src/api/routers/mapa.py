"""Endpoints geoespaciais de mapa coroplético e resumo regional (Issue #9).

Camada fina sobre `src/api/services/mapa_service.py` garantindo:
- Leitura estritamente `read_only=True` no DuckDB Gold via `DbConn`.
- Rotas declaradas como funções síncronas (`def`) para despacho no threadpool.
- Consumo do GeoJSON pré-carregado em `app.state.mapa_geojson` via `MapaGeoJSONDep`.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.dependencies import DbConn, MapaGeoJSONDep
from src.api.schemas import (
    MapaGeoJSONRespostaSchema,
    MapaResumoRespostaSchema,
    SeveridadeAlerta,
)
from src.api.services import ViewGoldIndisponivelError, mapa_service

router = APIRouter(tags=["Mapa"])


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
    """Mescla métricas ao vivo da Gold nas feições pré-carregadas em `app.state.mapa_geojson`."""
    try:
        return mapa_service.obter_mapa_geojson(
            con=con,
            mapa_geojson=mapa_geojson,
            topico=topico,
            severidade=severidade,
        )
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc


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
    try:
        return mapa_service.obter_resumo_regional(
            con=con,
            uf=uf,
            nivel_geografico=nivel_geografico,
            somente_com_ocorrencias=somente_com_ocorrencias,
        )
    except ViewGoldIndisponivelError as exc:
        raise HTTPException(status_code=503, detail=exc.detalhe) from exc
