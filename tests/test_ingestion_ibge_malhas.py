"""Testes unitários e de contrato para src/ingestion/ibge_malhas.py."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

import src.ingestion.ibge_malhas as ibge_mod
from src.ingestion.ibge_malhas import IBGEMalhasCollector, LocalidadeBronze


def _criar_ibge_mock(
    tmp_path: Path,
    handler: Callable[[httpx.Request], httpx.Response],
    max_retries: int = 3,
) -> IBGEMalhasCollector:
    collector = IBGEMalhasCollector(
        bronze_dir=tmp_path / "ibge",
        qualidade="intermediaria",
        max_retries=max_retries,
    )
    headers = dict(collector._client.headers)
    collector._client.close()
    collector._client = httpx.Client(
        transport=httpx.MockTransport(handler),
        headers=headers,
        follow_redirects=True,
    )
    return collector


@pytest.mark.unit
def test_fetch_malha_geojson_e_metadados_cache_e_erros(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(ibge_mod.time, "sleep", lambda s: sleeps.append(s))

    chamadas: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        chamadas.append(request)
        path = request.url.path
        if path.endswith("/estados/31/metadados"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "31",
                        "nivel-geografico": "Unidade da Federação",
                        "centroide": {"latitude": -18.45, "longitude": -44.67},
                        "area": {"dimensao": "586513.983"},
                    }
                ],
            )
        if path.endswith("/estados/99/metadados"):
            return httpx.Response(200, json="formato-invalido")
        if path.endswith("/estados/31"):
            assert request.url.params["formato"] == "application/vnd.geo+json"
            assert request.url.params["qualidade"] == "intermediaria"
            return httpx.Response(200, json={"type": "FeatureCollection", "features": []})
        return httpx.Response(503)

    with _criar_ibge_mock(tmp_path, handler, max_retries=2) as collector:
        p1 = collector.fetch_malha_geojson("estados", "31")
        assert p1.exists()
        assert len(chamadas) == 1

        # Cache hit
        p2 = collector.fetch_malha_geojson("estados", "31")
        assert p2 == p1
        assert len(chamadas) == 1

        # force_refresh
        collector.fetch_malha_geojson("estados", "31", force_refresh=True)
        assert len(chamadas) == 2

        # Desembrulho de lista nos metadados + cache hit
        meta = collector.fetch_metadados("estados", "31")
        assert meta["id"] == "31"
        assert len(chamadas) == 3

        meta_cache = collector.fetch_metadados("estados", "31")
        assert meta_cache["id"] == "31"
        assert len(chamadas) == 3

        # Formato inesperado levanta ValueError
        with pytest.raises(ValueError, match="Formato inesperado"):
            collector.fetch_metadados("estados", "99")

        # Erro transitório esgota tentativas e levanta RuntimeError
        with pytest.raises(RuntimeError, match="após 2 tentativas"):
            collector._get_json("https://servicodados.ibge.gov.br/api/v3/malhas/erro")
        assert sleeps == [1.5, 3.0]


@pytest.mark.unit
def test_coletar_estado_municipio_e_todas_ufs(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/localidades/estados/MG"):
            return httpx.Response(200, json={"id": 31, "nome": "Minas Gerais", "sigla": "MG"})
        if path.endswith("/localidades/estados"):
            return httpx.Response(
                200,
                json=[
                    {"id": 31, "nome": "Minas Gerais", "sigla": "MG"},
                    {"id": 35, "nome": "São Paulo", "sigla": "SP"},
                ],
            )
        if path.endswith("/localidades/municipios/3170206"):
            return httpx.Response(
                200,
                json={
                    "id": 3170206,
                    "nome": "Uberlândia",
                    "microrregiao": {"mesorregiao": {"UF": {"sigla": "MG"}}},
                },
            )
        if path.endswith("/estados/31/metadados"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "31",
                        "nivel-geografico": "Unidade da Federação",
                        "centroide": {"latitude": -18.45, "longitude": -44.67},
                        "area": {"dimensao": "586513.983"},
                    }
                ],
            )
        if path.endswith("/estados/35/metadados"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "35",
                        "nivel-geografico": "Unidade da Federação",
                        "centroide": {"latitude": -22.26, "longitude": -48.73},
                        "area": {"dimensao": "248219.485"},
                    }
                ],
            )
        if path.endswith("/municipios/3170206/metadados"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "3170206",
                        "nivel-geografico": "Município",
                        "centroide": {"latitude": -18.9186, "longitude": -48.2772},
                        "area": {"dimensao": "4115.206"},
                    }
                ],
            )
        # Qualquer malha GeoJSON
        return httpx.Response(200, json={"type": "FeatureCollection", "features": []})

    with _criar_ibge_mock(tmp_path, handler) as collector:
        uf = collector.coletar_estado("MG", baixar_municipios_intra=True)
        assert isinstance(uf, LocalidadeBronze)
        assert uf.codigo_ibge == "31"
        assert uf.sigla_uf == "MG"
        assert uf.area_km2 == pytest.approx(586513.983)
        assert uf.caminho_geojson and "intra_municipio" in uf.caminho_geojson

        mun = collector.coletar_municipio("3170206")
        assert mun.codigo_ibge == "3170206"
        assert mun.nome == "Uberlândia"
        assert mun.sigla_uf == "MG"
        assert mun.area_km2 == pytest.approx(4115.206)

        todas = collector.coletar_todas_ufs()
        assert len(todas) == 2
        catalogo_path = collector.bronze_dir / "ufs_catalogo.json"
        assert catalogo_path.exists()
        catalogo = json.loads(catalogo_path.read_text(encoding="utf-8"))
        assert [c["sigla_uf"] for c in catalogo] == ["MG", "SP"]
