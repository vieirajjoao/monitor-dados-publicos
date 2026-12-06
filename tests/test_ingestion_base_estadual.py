"""Testes unitários e de contrato para src/ingestion/base_estadual.py."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from src.ingestion.base_estadual import (
    AtoEstadualBruto,
    BaseStateCollector,
    StateCollectorRegistry,
    VotacaoEstadualBruta,
    _ExemploALMGStubCollector,
)


@pytest.mark.unit
def test_base_state_collector_exige_uf_e_codigo_ibge(tmp_path: Path) -> None:
    class _ColetorIncompleto(BaseStateCollector):
        casa_legislativa = "ALE"

        def coletar_proposicoes(self, data_inicio: date, data_fim: date) -> list[AtoEstadualBruto]:
            return []

        def coletar_votacoes(self, data_inicio: date, data_fim: date) -> list[VotacaoEstadualBruta]:
            return []

    with pytest.raises(ValueError, match="uf"):
        _ColetorIncompleto(bronze_dir=tmp_path)


@pytest.mark.unit
def test_exemplo_almg_stub_executa_coleta_e_persiste_bronze(tmp_path: Path) -> None:
    with _ExemploALMGStubCollector(bronze_dir=tmp_path / "estaduais") as collector:
        assert collector.uf == "MG"
        assert collector.bronze_dir == tmp_path / "estaduais" / "mg"

        res = collector.executar_coleta(
            data_inicio=date(2026, 4, 1),
            data_fim=date(2026, 4, 10),
        )
        assert res.uf == "MG"
        assert res.casa_legislativa == "ALMG"
        assert res.atos_coletados == 1
        assert res.votacoes_coletadas == 1

        atos_path = Path(res.caminho_atos)
        vot_path = Path(res.caminho_votacoes)
        assert atos_path.exists()
        assert vot_path.exists()

        atos = json.loads(atos_path.read_text(encoding="utf-8"))
        votacoes = json.loads(vot_path.read_text(encoding="utf-8"))
        assert atos[0]["id_origem"] == "ALMG-STUB-001"
        assert atos[0]["codigo_ibge_uf"] == "31"
        assert votacoes[0]["id_votacao_origem"] == "ALMG-VOT-STUB-001"
        assert votacoes[0]["votos_sim"] == 48


@pytest.mark.unit
def test_state_collector_registry_register_get_list_e_erro() -> None:
    class _StubSP(BaseStateCollector):
        uf = "sp"
        codigo_ibge_uf = "35"
        casa_legislativa = "ALESP"

        def coletar_proposicoes(self, data_inicio: date, data_fim: date) -> list[AtoEstadualBruto]:
            return []

        def coletar_votacoes(self, data_inicio: date, data_fim: date) -> list[VotacaoEstadualBruta]:
            return []

    assert StateCollectorRegistry.list_ufs() == []

    StateCollectorRegistry.register(_StubSP)
    StateCollectorRegistry.register(_ExemploALMGStubCollector)

    assert StateCollectorRegistry.list_ufs() == ["MG", "SP"]
    assert StateCollectorRegistry.get("mg") is _ExemploALMGStubCollector
    assert StateCollectorRegistry.get("SP") is _StubSP

    with pytest.raises(KeyError, match="RJ"):
        StateCollectorRegistry.get("rj")
