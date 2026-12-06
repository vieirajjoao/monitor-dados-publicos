"""Testes unitários e de integração local para src/alerts/engine.py."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import duckdb
import httpx
import pytest
import yaml

import src.alerts.engine as engine_mod
from src.alerts.engine import AlertEngine
from src.transform.normalizer import DataNormalizer

REPO_ROOT = Path(__file__).resolve().parent.parent


def _criar_settings_teste(
    tmp_path: Path,
    gold_db: Path,
    silver_dir: Path,
    keywords_path: Path,
    habilitado: bool = True,
    console: bool = False,
) -> Path:
    settings_path = tmp_path / "settings_alerts.yaml"
    settings_path.write_text(
        yaml.safe_dump(
            {
                "paths": {
                    "duckdb_path": str(gold_db),
                    "silver_dir": str(silver_dir),
                    "keywords_path": str(keywords_path),
                },
                "alertas": {
                    "habilitado": habilitado,
                    "severidade_minima_notificacao": "MEDIA",
                    "canais": {
                        "console": console,
                        "webhook_env_var": "MONITOR_WEBHOOK_URL",
                    },
                },
            },
            allow_unicode=True,
        ),
        encoding="utf-8",
    )
    return settings_path


@pytest.mark.unit
def test_matching_acentos_fronteira_de_palavra(tmp_path: Path) -> None:
    kw_path = tmp_path / "kw.yaml"
    kw_path.write_text(
        yaml.safe_dump(
            {
                "saude_educacao": {
                    "severidade": "ALTA",
                    "termos": ["saúde"],
                }
            },
            allow_unicode=True,
        ),
        encoding="utf-8",
    )
    settings_path = _criar_settings_teste(
        tmp_path, tmp_path / "db.duckdb", tmp_path / "silver", kw_path
    )
    engine = AlertEngine(settings_path=settings_path)
    temas: dict[tuple[str, str, str], dict[str, Any]] = {}

    # Case-insensitive e insensível a acento
    hit = engine._avaliar_ato("ATO:1", "BR", "PL 1/2026", "Política nacional de SAUDE pública.", temas)
    assert len(hit) == 1
    assert hit[0].palavra_chave == "saúde"
    assert hit[0].trecho.startswith("[PL 1/2026]")

    # Fronteira de palavra evita falso positivo em substring parcial
    sem_hit = engine._avaliar_ato(
        "ATO:2", "BR", "PL 2/2026", "Programa de alimentação saudavel e bem-estar.", temas
    )
    assert sem_hit == []


@pytest.mark.unit
def test_alert_engine_contextualizacao_idempotencia_temas_e_flags(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    silver_dir = tmp_path / "silver"
    gold_db = tmp_path / "gold" / "monitor.duckdb"
    keywords_path = REPO_ROOT / "config" / "keywords.yaml"

    DataNormalizer(bronze_sample_dir, silver_dir, gold_db).executar()

    settings_path = _criar_settings_teste(
        tmp_path, gold_db, silver_dir, keywords_path, habilitado=True, console=True
    )
    engine = AlertEngine(settings_path=settings_path)

    # 1. dry_run=True não persiste alertas nem temas KEYWORD_ENGINE
    res_dry = engine.executar(dry_run=True, limite_console=2)
    assert res_dry.novos_alertas_inseridos > 0
    assert res_dry.total_alertas_banco == 0
    with duckdb.connect(str(gold_db), read_only=True) as con:
        assert con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0] == 0
        assert (
            con.execute("SELECT COUNT(*) FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'").fetchone()[0]
            == 0
        )

    # 2. Execução real
    res1 = engine.executar(limite_console=2)
    assert res1.regras_carregadas >= 20
    assert res1.votacoes_com_contexto_ato >= 4
    assert res1.novos_alertas_inseridos > 0
    assert res1.novos_alertas_inseridos == res1.total_alertas_banco
    assert res1.alertas_notificados == res1.total_alertas_banco
    assert res1.temas_keyword_registrados > 0

    with duckdb.connect(str(gold_db), read_only=True) as con:
        # Votação genérica "Aprovado o Parecer." sobre PL 100/2026 (saúde/medicamento) dispara alerta contextualizado
        vot_alertas = con.execute(
            """
            SELECT palavra_chave, trecho
            FROM fato_alerta
            WHERE votacao_id = 'CAMARA:2600100-10'
            """
        ).fetchall()
        assert len(vot_alertas) >= 1
        assert any(
            "[PL 100/2026]" in trecho and "| Projeto:" in trecho
            for _, trecho in vot_alertas
        )
        assert any(kw in ("saúde", "medicamento", "sistema único de saúde") for kw, _ in vot_alertas)

        # Preserva temas oficiais ao lado de KEYWORD_ENGINE
        origens = {
            r[0] for r in con.execute("SELECT DISTINCT origem FROM fato_ato_tema").fetchall()
        }
        assert {"CAMARA_OFICIAL", "SENADO_OFICIAL", "KEYWORD_ENGINE"}.issubset(origens)

    # 3. Idempotência: 2ª execução insere 0 novos alertas e notifica 0 (já enviado=TRUE)
    res2 = engine.executar()
    assert res2.novos_alertas_inseridos == 0
    assert res2.alertas_notificados == 0
    assert res2.total_alertas_banco == res1.total_alertas_banco

    # 4. reprocessar=True limpa fato_alerta e KEYWORD_ENGINE e recalcula mantendo oficiais
    res3 = engine.executar(reprocessar=True)
    assert res3.novos_alertas_inseridos == res1.total_alertas_banco
    assert res3.alertas_notificados == res1.total_alertas_banco
    with duckdb.connect(str(gold_db), read_only=True) as con:
        oficiais = con.execute(
            "SELECT COUNT(*) FROM fato_ato_tema WHERE origem IN ('CAMARA_OFICIAL', 'SENADO_OFICIAL')"
        ).fetchone()[0]
        assert oficiais >= 4

    # 5. habilitado=False não avalia nada
    off_dir = tmp_path / "off"
    off_dir.mkdir(parents=True, exist_ok=True)
    settings_off = _criar_settings_teste(
        off_dir, gold_db, silver_dir, keywords_path, habilitado=False
    )
    res_off = AlertEngine(settings_path=settings_off).executar()
    assert res_off.atos_avaliados == 0
    assert res_off.novos_alertas_inseridos == 0


@pytest.mark.unit
def test_alert_engine_webhook_sucesso_e_resiliencia_500(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    silver_dir = tmp_path / "silver"
    gold_db = tmp_path / "gold" / "monitor.duckdb"
    keywords_path = REPO_ROOT / "config" / "keywords.yaml"

    DataNormalizer(bronze_sample_dir, silver_dir, gold_db).executar()
    settings_path = _criar_settings_teste(
        tmp_path, gold_db, silver_dir, keywords_path, habilitado=True, console=False
    )

    monkeypatch.setenv("MONITOR_WEBHOOK_URL", "https://hooks.exemplo.test/alerts")
    post_calls: list[dict[str, Any]] = []

    def fake_post_ok(url: str, json: dict[str, Any], timeout: float) -> httpx.Response:
        post_calls.append({"url": url, "json": json, "timeout": timeout})
        req = httpx.Request("POST", url)
        return httpx.Response(200, request=req)

    monkeypatch.setattr(engine_mod.httpx, "post", fake_post_ok)
    engine = AlertEngine(settings_path=settings_path)
    res = engine.executar()
    assert res.alertas_notificados > 0
    assert len(post_calls) == 1
    assert post_calls[0]["url"] == "https://hooks.exemplo.test/alerts"
    assert post_calls[0]["json"]["total"] == res.alertas_notificados

    # Resiliência quando webhook retorna HTTP 500: não lança exceção
    def fake_post_500(url: str, json: dict[str, Any], timeout: float) -> httpx.Response:
        req = httpx.Request("POST", url)
        return httpx.Response(500, request=req)

    monkeypatch.setattr(engine_mod.httpx, "post", fake_post_500)
    res_err = engine.executar(reprocessar=True)
    assert res_err.novos_alertas_inseridos > 0
