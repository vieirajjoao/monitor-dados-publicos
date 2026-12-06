"""Teste de integração ponta a ponta (Bronze -> Silver -> Gold -> Dashboard)."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml

from src.alerts.engine import AlertEngine
from src.app.map_dashboard import gerar_dashboard
from src.transform.geo_enrichment import GeoEnricher
from src.transform.normalizer import DataNormalizer
from src.transform.summarizer import LegislativeSummarizer

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.mark.integration
def test_pipeline_medallion_ponta_a_ponta(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    gold_db = gold_dir / "monitor.duckdb"
    geojson_path = gold_dir / "mapa_regionalizado.geojson"
    dashboard_path = gold_dir / "dashboard.html"
    keywords_path = REPO_ROOT / "config" / "keywords.yaml"
    glossary_path = REPO_ROOT / "config" / "glossary.yaml"

    settings_path = tmp_path / "settings_e2e.yaml"
    settings_path.write_text(
        yaml.safe_dump(
            {
                "projeto": {"nome": "monitor-e2e", "ambiente": "test"},
                "paths": {
                    "bronze_dir": str(bronze_sample_dir),
                    "silver_dir": str(silver_dir),
                    "gold_dir": str(gold_dir),
                    "duckdb_path": str(gold_db),
                    "mapa_geojson_path": str(geojson_path),
                    "keywords_path": str(keywords_path),
                    "glossario_path": str(glossary_path),
                },
                "alertas": {
                    "habilitado": True,
                    "severidade_minima_notificacao": "MEDIA",
                    "canais": {"console": False, "webhook_env_var": "MONITOR_WEBHOOK_URL"},
                },
                "dashboard": {
                    "titulo": "Dashboard E2E Monitor",
                    "centro_inicial": {"latitude": -18.9186, "longitude": -48.2772},
                    "zoom_inicial": 6,
                },
            },
            allow_unicode=True,
        ),
        encoding="utf-8",
    )

    # 1. Bronze -> Silver + Gold (1ª execução do Normalizer)
    normalizer = DataNormalizer(bronze_sample_dir, silver_dir, gold_db)
    res_norm_1 = normalizer.executar()
    assert res_norm_1["fato_ato_legislativo"] == 8
    assert res_norm_1["fato_votacao"] == 5

    # 2. Enriquecimento Geoespacial (offline)
    res_geo = GeoEnricher(
        bronze_ibge_dir=bronze_sample_dir / "ibge",
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        gold_db_path=gold_db,
    ).executar(resolver_nomes=False)
    assert res_geo["feicoes_geograficas"] == 2
    assert (silver_dir / "malhas_enriquecidas.parquet").exists()
    assert geojson_path.exists()

    # 3. Motor de Alertas
    res_alertas = AlertEngine(settings_path=settings_path).executar()
    assert res_alertas.novos_alertas_inseridos > 0
    assert res_alertas.temas_keyword_registrados > 0

    # 4. Summarizer determinístico (--sem-llm)
    res_sum = LegislativeSummarizer(settings_path=settings_path, provedor="none").executar(limite=50)
    assert res_sum.total_enriquecidos_banco >= 6
    assert (silver_dir / "fato_ato_enriquecimento.parquet").exists()

    # 5. 2ª execução do DataNormalizer (recarga periódica)
    # Deve preservar fato_ato_enriquecimento, fato_alerta e registros KEYWORD_ENGINE em fato_ato_tema
    res_norm_2 = normalizer.executar()
    assert res_norm_2["fato_ato_legislativo"] == res_norm_1["fato_ato_legislativo"]
    assert res_norm_2["fato_alerta"] == res_alertas.total_alertas_banco

    # 6. Dashboard HTML
    html_gerado = gerar_dashboard(settings_path=settings_path, output_path=dashboard_path)
    assert html_gerado.exists()
    assert "Dashboard E2E Monitor" in html_gerado.read_text(encoding="utf-8")

    # 7. Validação de consistência entre Gold DuckDB e Silver Parquets + leitura concorrente read_only=True
    tabelas_silver = [
        "dim_localidade",
        "fato_ato_legislativo",
        "fato_votacao",
        "fato_votacao_proposicao",
        "fato_ato_tema",
        "fato_alerta",
        "fato_mencao_geografica",
        "fato_ato_enriquecimento",
    ]
    with (
        duckdb.connect(str(gold_db), read_only=True) as con1,
        duckdb.connect(str(gold_db), read_only=True) as con2,
    ):
        # Valida preservação após 2ª recarga do normalizer
        assert con1.execute("SELECT COUNT(*) FROM fato_ato_enriquecimento").fetchone()[0] == res_sum.total_enriquecidos_banco
        assert con1.execute("SELECT COUNT(*) FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'").fetchone()[0] == res_alertas.temas_keyword_registrados
        assert con2.execute("SELECT COUNT(*) FROM vw_resumo_regional").fetchone()[0] == res_norm_2["dim_localidade"]

        # Contagens Gold == Contagens Silver Parquet
        for tabela in tabelas_silver:
            pq = silver_dir / f"{tabela}.parquet"
            assert pq.exists(), f"Parquet ausente na Silver: {tabela}.parquet"
            qtd_gold = con1.execute(f"SELECT COUNT(*) FROM {tabela}").fetchone()[0]
            qtd_silver = con2.execute(f"SELECT COUNT(*) FROM read_parquet('{pq.as_posix()}')").fetchone()[0]
            assert qtd_gold == qtd_silver, f"Divergência Gold vs Silver em {tabela}"
