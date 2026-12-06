"""Testes unitários e de contrato para src/app/map_dashboard.py."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from src.app.map_dashboard import (
    _extrair_dados_gold,
    _json_para_script,
    gerar_dashboard,
)


@pytest.mark.unit
def test_json_para_script_escapa_fechamento_script() -> None:
    seguro = _json_para_script({"texto": "Teste </script><script>alert(1)</script>"})
    assert "</script>" not in seguro
    assert r"<\/script>" in seguro
    # Continua sendo JSON válido ao decodificar
    assert json.loads(seguro)["texto"] == "Teste </script><script>alert(1)</script>"


@pytest.mark.unit
def test_extrair_dados_gold_com_e_sem_geojson(populated_gold_env: dict[str, Path]) -> None:
    env = populated_gold_env

    # Com GeoJSON existente: mescla métricas ao vivo da vw_resumo_regional nas features
    dados = _extrair_dados_gold(db_path=env["gold_db"], geojson_path=env["geojson"])
    assert dados["kpis"]["localidades"] >= 4
    assert dados["kpis"]["atos"] == 8
    assert dados["kpis"]["votacoes"] == 5
    assert dados["kpis"]["alertas"] > 0
    assert len(dados["regioes"]) >= 4
    assert len(dados["categorias"]) >= 1
    assert len(dados["alertas"]) > 0
    assert len(dados["votacoes"]) == 5

    features = dados["geojson"]["features"]
    assert len(features) == 2
    feat_mg = next(f for f in features if f["properties"]["codigo_ibge"] == "31")
    assert feat_mg["properties"]["sigla_uf"] == "MG"
    assert feat_mg["properties"]["total_ocorrencias"] >= 4

    # Fallback quando GeoJSON não existe
    dados_sem_geo = _extrair_dados_gold(
        db_path=env["gold_db"],
        geojson_path=env["gold_dir"] / "nao_existe.geojson",
    )
    assert dados_sem_geo["geojson"] == {"type": "FeatureCollection", "features": []}
    assert dados_sem_geo["kpis"]["atos"] == 8


@pytest.mark.unit
def test_gerar_dashboard_html_valido_com_leaflet_titulo_e_payload(
    populated_gold_env: dict[str, Path],
    tmp_path: Path,
) -> None:
    env = populated_gold_env
    out_html = tmp_path / "out" / "dashboard.html"

    caminho = gerar_dashboard(settings_path=env["settings_path"], output_path=out_html)
    assert caminho == out_html
    assert out_html.exists()

    html = out_html.read_text(encoding="utf-8")
    assert "<!DOCTYPE html>" in html
    assert "Monitor Teste Regionalizado" in html
    assert "leaflet.js" in html
    assert "L.map(" in html

    # Extrai e valida o payload embutido em `const DATA = ...;`
    match = re.search(r"const DATA = (\{.*?\});\n", html)
    assert match is not None
    payload = json.loads(match.group(1))
    assert payload["kpis"]["atos"] == 8
    assert payload["kpis"]["votacoes"] == 5
    assert payload["kpis"]["alertas"] > 0
    assert len(payload["geojson"]["features"]) == 2
