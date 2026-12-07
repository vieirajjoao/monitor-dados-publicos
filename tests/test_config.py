"""Testes de contrato e integridade para os arquivos YAML em config/."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from src.alerts.engine import ORDEM_SEVERIDADE
from src.ingestion.querido_diario import carregar_keywords_yaml
from src.transform.glossary import (
    EntradaGlossario,
    carregar_glossario,
    normalizar_para_busca,
)

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


@pytest.mark.unit
def test_settings_yaml_estrutura_valida() -> None:
    path = CONFIG_DIR / "settings.yaml"
    assert path.exists()

    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)

    for secao in ("projeto", "paths", "territorios", "fontes", "alertas", "dashboard", "api"):
        assert secao in data, f"Seção obrigatória ausente em settings.yaml: {secao}"

    assert data["paths"]["duckdb_path"].endswith(".duckdb")
    assert data["fontes"]["camara"]["dias_futuros_pauta"] == 7
    assert data["fontes"]["camara"]["limite_pautas_eventos"] == 25
    assert data["fontes"]["senado"]["max_rps"] < 10.0
    assert data["alertas"]["severidade_minima_notificacao"] in ORDEM_SEVERIDADE
    assert "latitude" in data["dashboard"]["centro_inicial"]
    assert "longitude" in data["dashboard"]["centro_inicial"]

    api_cfg = data["api"]
    assert isinstance(api_cfg["titulo"], str) and api_cfg["titulo"].strip() != ""
    assert isinstance(api_cfg["versao"], str) and api_cfg["versao"].strip() != ""
    assert isinstance(api_cfg["host"], str) and api_cfg["host"].strip() != ""
    assert isinstance(api_cfg["port"], int) and 1 <= api_cfg["port"] <= 65535
    assert isinstance(api_cfg["cors_origins"], list) and len(api_cfg["cors_origins"]) >= 1
    assert "*" not in api_cfg["cors_origins"]


@pytest.mark.unit
def test_glossary_yaml_valido_e_compilavel() -> None:
    path = CONFIG_DIR / "glossary.yaml"
    assert path.exists()

    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    assert isinstance(raw.get("termos"), list)
    assert len(raw["termos"]) >= 20

    ids: list[str] = []
    for item in raw["termos"]:
        entrada = EntradaGlossario.model_validate(item)
        ids.append(entrada.id)
        for padrao in entrada.padroes:
            compiled = re.compile(normalizar_para_busca(padrao), re.IGNORECASE)
            assert compiled is not None

    assert len(ids) == len(set(ids)), "Existem IDs duplicados em config/glossary.yaml"

    carregadas = carregar_glossario(path)
    assert len(carregadas) == len(raw["termos"])


@pytest.mark.unit
def test_keywords_yaml_valido_e_compativel_com_carregador() -> None:
    path = CONFIG_DIR / "keywords.yaml"
    assert path.exists()

    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    assert len(raw) >= 1

    severidades_validas = {"CRITICA", "ALTA", "MEDIA", "BAIXA"}
    for categoria, bloco in raw.items():
        assert isinstance(bloco, dict), f"Categoria inválida: {categoria}"
        assert bloco.get("severidade") in severidades_validas
        termos = bloco.get("termos")
        assert isinstance(termos, list) and len(termos) > 0
        for termo in termos:
            assert isinstance(termo, str) and termo.strip() != ""

    extraidos = carregar_keywords_yaml(path)
    assert len(extraidos) >= 10
    assert "orçamento" in extraidos
    assert "requerimento de urgência" in extraidos
