"""Testes unitários e de integração local para src/transform/geo_enrichment.py."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import geopandas as gpd
import httpx
import pytest

import src.transform.geo_enrichment as geo_mod
from src.transform.geo_enrichment import GeoEnricher, detectar_ufs_no_texto
from src.transform.normalizer import DataNormalizer


@pytest.mark.unit
def test_detectar_ufs_no_texto_padroes_e_sem_falsos_positivos() -> None:
    assert detectar_ufs_no_texto("Requerimento do Dep. Fulano (PT-MG).") == ["31"]
    assert detectar_ufs_no_texto("Obra no município de Uberlândia/MG.") == ["31"]
    assert detectar_ufs_no_texto("Programa para Minas Gerais e São Paulo com sede no RJ.") == [
        "31",
        "33",
        "35",
    ]
    assert detectar_ufs_no_texto("") == []

    # Palavras comuns em minúsculas não devem disparar falsos positivos de siglas
    assert (
        detectar_ufs_no_texto(
            "Dispõe sobre a política de esporte, saúde e educação para o desenvolvimento."
        )
        == []
    )


@pytest.mark.unit
def test_resolver_nomes_municipios_com_mock_e_fallback_erro(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    gold_db = gold_dir / "monitor.duckdb"

    DataNormalizer(bronze_sample_dir, silver_dir, gold_db).executar()

    orig_client = httpx.Client

    def _make_mock_client(handler):
        def _factory(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(handler)
            return orig_client(*args, **kwargs)

        return _factory

    # 1. Erro HTTP/offline deve falhar silenciosamente retornando 0
    monkeypatch.setattr(
        geo_mod.httpx,
        "Client",
        _make_mock_client(lambda req: httpx.Response(503)),
    )
    enricher = GeoEnricher(bronze_sample_dir / "ibge", silver_dir, gold_dir, gold_db)
    with duckdb.connect(str(gold_db)) as con:
        assert enricher.resolver_nomes_municipios(con) == 0
        nome_antes = con.execute(
            "SELECT nome FROM dim_localidade WHERE codigo_ibge = '3170206'"
        ).fetchone()[0]
        assert nome_antes == "Município 3170206"

    # 2. Sucesso atualiza nome oficial e reexporta dim_localidade.parquet
    def handler_ok(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/municipios/3170206")
        return httpx.Response(
            200,
            json={
                "id": 3170206,
                "nome": "Uberlândia",
                "microrregiao": {"mesorregiao": {"UF": {"sigla": "MG"}}},
            },
        )

    monkeypatch.setattr(geo_mod.httpx, "Client", _make_mock_client(handler_ok))
    with duckdb.connect(str(gold_db)) as con:
        atualizados = enricher.resolver_nomes_municipios(con)
        assert atualizados == 1
        row = con.execute(
            "SELECT nome, sigla_uf FROM dim_localidade WHERE codigo_ibge = '3170206'"
        ).fetchone()
        assert row == ("Uberlândia", "MG")
        # 2ª chamada não tem mais pendentes
        assert enricher.resolver_nomes_municipios(con) == 0


@pytest.mark.unit
def test_construir_mencoes_geograficas_malhas_e_executar_offline(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    gold_db = gold_dir / "monitor.duckdb"

    DataNormalizer(bronze_sample_dir, silver_dir, gold_db).executar()

    # Adiciona malha duplicada para 31 para testar deduplicação por codigo_ibge
    dup_path = bronze_sample_dir / "ibge" / "geojson" / "z_dup_31.geojson"
    dup_path.write_text(
        (bronze_sample_dir / "ibge" / "geojson" / "estados_31.geojson").read_text(encoding="utf-8"),
        encoding="utf-8",
    )

    enricher = GeoEnricher(bronze_sample_dir / "ibge", silver_dir, gold_dir, gold_db)
    res = enricher.executar(resolver_nomes=False)

    assert res["nomes_municipios_resolvidos"] == 0
    assert res["vinculos_geograficos"] > 0
    assert res["feicoes_geograficas"] == 2  # 31 (deduplicado) e 3170206

    geoparquet = Path(res["geoparquet_silver"])
    geojson_out = Path(res["geojson_gold"])
    assert geoparquet.exists()
    assert geojson_out.exists()

    gdf = gpd.read_parquet(geoparquet)
    assert gdf.crs is not None
    assert gdf.crs.to_epsg() == 4326
    assert sorted(gdf["codigo_ibge"].tolist()) == ["31", "3170206"]

    gj_payload = json.loads(geojson_out.read_text(encoding="utf-8"))
    assert gj_payload["type"] == "FeatureCollection"
    assert len(gj_payload["features"]) == 2

    with duckdb.connect(str(gold_db), read_only=True) as con:
        # ALMG:ALMG-1001 já tem codigo_ibge='31' -> não deve duplicar com MENCAO_TEXTUAL para '31'
        almg_vinculos = con.execute(
            """
            SELECT codigo_ibge, origem_vinculo
            FROM fato_mencao_geografica
            WHERE entidade_tipo = 'ATO' AND entidade_id = 'ALMG:ALMG-1001'
            """
        ).fetchall()
        assert almg_vinculos == [("31", "DIRETO")]

        # CAMARA:2600100 (BR) menciona "Minas Gerais" -> gera DIRETO(BR) e MENCAO_TEXTUAL(31)
        cam_vinculos = sorted(
            con.execute(
                """
                SELECT codigo_ibge, origem_vinculo
                FROM fato_mencao_geografica
                WHERE entidade_tipo = 'ATO' AND entidade_id = 'CAMARA:2600100'
                """
            ).fetchall()
        )
        assert cam_vinculos == [("31", "MENCAO_TEXTUAL"), ("BR", "DIRETO")]

        # vw_resumo_regional calcula somatórios corretamente para MG (31)
        mg_row = con.execute(
            """
            SELECT atos_diretos, atos_mencionados, votacoes_diretas, votacoes_mencionadas, total_ocorrencias
            FROM vw_resumo_regional
            WHERE codigo_ibge = '31'
            """
        ).fetchone()
        assert mg_row is not None
        atos_d, atos_m, vot_d, vot_m, total = mg_row
        assert atos_d == 1  # ALMG-1001
        assert atos_m == 2  # CAMARA:2600100 (Minas Gerais) e CAMARA:2600400 (Uberlândia/MG)
        assert vot_d == 1  # ALMG-VOT-1
        assert vot_m == 1  # CAMARA:2100999-5 ((PT-MG))
        assert total == atos_d + atos_m + vot_d + vot_m


@pytest.mark.unit
def test_carregar_malhas_bronze_erros_diretorio_ausente_ou_vazio(tmp_path: Path) -> None:
    enricher_missing = GeoEnricher(tmp_path / "inexistente", tmp_path / "s", tmp_path / "g", tmp_path / "g" / "db.duckdb")
    with pytest.raises(FileNotFoundError):
        enricher_missing.carregar_malhas_bronze()

    vazio_dir = tmp_path / "ibge_vazio"
    (vazio_dir / "geojson").mkdir(parents=True)
    enricher_empty = GeoEnricher(vazio_dir, tmp_path / "s", tmp_path / "g", tmp_path / "g" / "db.duckdb")
    with pytest.raises(FileNotFoundError):
        enricher_empty.carregar_malhas_bronze()
