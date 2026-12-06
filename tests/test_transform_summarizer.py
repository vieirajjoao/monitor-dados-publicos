"""Testes unitários e de contrato para src/transform/summarizer.py."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pytest

import src.transform.summarizer as sum_mod
from src.transform.summarizer import (
    LegislativeSummarizer,
    SaidaEnriquecimentoCidadao,
    gerar_enriquecimento_deterministico,
)


@pytest.mark.unit
def test_gerar_enriquecimento_deterministico_extracao_limpeza_e_fallback() -> None:
    saida = gerar_enriquecimento_deterministico(
        rotulo="PL 100/2026",
        tipo_ato="PL",
        casa_legislativa="Câmara dos Deputados",
        ementa=(
            "Altera a Lei nº 8.080, de 19 de setembro de 1990, para ampliar "
            "o acesso gratuito a medicamentos no Sistema Único de Saúde, e dá outras providências."
        ),
        temas_oficiais=["Saúde", "Direito Sanitário e Políticas Públicas de Longa Duração"],
        palavras_alerta=["medicamento", "Medicamento"],
    )
    assert isinstance(saida, SaidaEnriquecimentoCidadao)
    assert saida.titulo_amigavel.startswith("Ampliar o acesso gratuito")
    assert "(PL 100/2026)" in saida.titulo_amigavel
    assert "dá outras providências" not in saida.resumo_cidadao.lower()
    assert len(saida.titulo_amigavel) <= 120
    assert len(saida.resumo_cidadao) <= 700
    # Palavras-chave deduplicadas (sem repetir "medicamento" / "Medicamento")
    assert saida.palavras_chave.count("medicamento") == 1
    assert len(saida.palavras_chave) <= 6

    # Fallback para ementa vazia
    vazia = gerar_enriquecimento_deterministico(
        rotulo="PL 999/2026",
        tipo_ato="PL",
        casa_legislativa=None,
        ementa="   ",
        temas_oficiais=[],
        palavras_alerta=[],
    )
    assert "PL 999/2026" in vazia.titulo_amigavel
    assert "sem ementa detalhada" in vazia.resumo_cidadao.lower()
    assert "pl" in vazia.palavras_chave


@pytest.mark.unit
def test_summarizer_deterministico_elegibilidade_cache_invalidacao_e_dry_run(
    populated_gold_env: dict[str, Path],
) -> None:
    env = populated_gold_env

    # 0. dry_run=True não grava no DuckDB nem cria Parquet
    sum_dry = LegislativeSummarizer(
        settings_path=env["settings_path"],
        provedor="none",
    )
    res_dry = sum_dry.executar(limite=5, dry_run=True)
    assert res_dry.processados_lote == 5
    assert res_dry.total_enriquecidos_banco == 0
    assert not (env["silver"] / "fato_ato_enriquecimento.parquet").exists()

    # 1. Execução real com limite=2 respeita prioridade de severidade
    res_lim = sum_dry.executar(limite=2)
    assert res_lim.elegiveis_encontrados >= 6
    assert res_lim.processados_lote == 2
    assert res_lim.gerados_deterministico == 2
    assert res_lim.gerados_via_llm == 0
    assert res_lim.total_enriquecidos_banco == 2
    assert (env["silver"] / "fato_ato_enriquecimento.parquet").exists()

    # Processa restante dos elegíveis
    res_rest = sum_dry.executar(limite=50)
    assert res_rest.pulados_cache == 2
    assert res_rest.total_enriquecidos_banco == res_rest.elegiveis_encontrados

    with duckdb.connect(str(env["gold_db"]), read_only=True) as con:
        enriquecidos_ids = {
            r[0] for r in con.execute("SELECT ato_id FROM fato_ato_enriquecimento").fetchall()
        }
        # CAMARA:2600300 não tem alerta nem votação -> NÃO elegível
        assert "CAMARA:2600300" not in enriquecidos_ids
        assert "CAMARA:2600100" in enriquecidos_ids
        assert "CAMARA:2100999" in enriquecidos_ids

        # notas_glossario deve conter JSON válido (para CAMARA:2100999 há Requerimento de Urgência + PL)
        notas_raw = con.execute(
            "SELECT notas_glossario FROM fato_ato_enriquecimento WHERE ato_id = 'CAMARA:2100999'"
        ).fetchone()[0]
        notas = json.loads(notas_raw)
        assert isinstance(notas, list)
        assert "requerimento_urgencia" in [n["id"] for n in notas]

    # 2. 2ª execução completa -> 100% cache hit
    res_cache = sum_dry.executar(limite=50)
    assert res_cache.pulados_cache == res_cache.elegiveis_encontrados
    assert res_cache.processados_lote == 0

    # 3. Alteração de ementa invalida cache apenas daquele ato
    with duckdb.connect(str(env["gold_db"])) as con:
        con.execute(
            """
            UPDATE fato_ato_legislativo
            SET ementa = 'Altera a Lei 8.080 para ampliar distribuição gratuita de vacinas no SUS.'
            WHERE ato_id = 'CAMARA:2600100'
            """
        )
    res_inv = sum_dry.executar(limite=50)
    assert res_inv.processados_lote == 1
    assert res_inv.pulados_cache == res_inv.elegiveis_encontrados - 1

    # 4. forcar=True reprocessa todos os elegíveis
    res_force = sum_dry.executar(limite=50, forcar=True)
    assert res_force.pulados_cache == 0
    assert res_force.processados_lote == res_force.elegiveis_encontrados


@pytest.mark.unit
def test_summarizer_modo_llm_gemini_openai_upgrade_e_fallback(
    populated_gold_env: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = populated_gold_env

    # Primeiro popula 2 atos no modo determinístico
    LegislativeSummarizer(settings_path=env["settings_path"], provedor="none").executar(limite=2)

    orig_client = httpx.Client

    def _patch_client(handler):
        def _factory(*args: Any, **kwargs: Any) -> httpx.Client:
            kwargs["transport"] = httpx.MockTransport(handler)
            return orig_client(*args, **kwargs)

        monkeypatch.setattr(sum_mod.httpx, "Client", _factory)

    # 1. Gemini com JSON envolto em bloco markdown ```json ... ``` + upgrade_llm=True
    monkeypatch.setenv("GEMINI_API_KEY", "fake-gemini-key")
    gemini_urls: list[str] = []

    def handler_gemini(request: httpx.Request) -> httpx.Response:
        gemini_urls.append(str(request.url))
        assert request.url.params["key"] == "fake-gemini-key"
        resposta_json = (
            "```json\n"
            + json.dumps(
                {
                    "titulo_amigavel": "Título simplificado via Gemini",
                    "resumo_cidadao": "Resumo claro gerado pelo modelo Gemini para o cidadão.",
                    "palavras_chave": ["saúde", "orçamento", "cidadania"],
                },
                ensure_ascii=False,
            )
            + "\n```"
        )
        return httpx.Response(
            200,
            json={"candidates": [{"content": {"parts": [{"text": resposta_json}]}}]},
        )

    _patch_client(handler_gemini)
    sum_gem = LegislativeSummarizer(
        settings_path=env["settings_path"],
        provedor="gemini",
        modelo="gemini-2.5-flash",
    )
    res_gem = sum_gem.executar(limite=2, upgrade_llm=True)
    assert res_gem.provedor_ativo == "gemini"
    assert res_gem.gerados_via_llm == 2
    assert res_gem.falhas_llm_fallback == 0
    assert len(gemini_urls) == 2
    assert gemini_urls[0].startswith(
        "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent"
    )

    # 2. OpenAI com header Authorization Bearer + fallback em falha HTTP
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "fake-openai-key")
    chamadas_openai = {"n": 0}

    def handler_openai(request: httpx.Request) -> httpx.Response:
        chamadas_openai["n"] += 1
        assert request.headers["authorization"] == "Bearer fake-openai-key"
        assert request.url.path.endswith("/chat/completions")
        if chamadas_openai["n"] == 2:
            return httpx.Response(500, json={"error": "erro interno simulado"})
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": json.dumps(
                                {
                                    "titulo_amigavel": "Título simplificado via OpenAI",
                                    "resumo_cidadao": "Resumo claro gerado pelo modelo OpenAI para a população.",
                                    "palavras_chave": ["educação", "trabalho"],
                                },
                                ensure_ascii=False,
                            )
                        }
                    }
                ]
            },
        )

    _patch_client(handler_openai)
    sum_oai = LegislativeSummarizer(
        settings_path=env["settings_path"],
        provedor="openai",
        modelo="gpt-4o-mini",
    )
    res_oai = sum_oai.executar(limite=2)
    assert res_oai.provedor_ativo == "openai"
    assert res_oai.gerados_via_llm == 1
    assert res_oai.falhas_llm_fallback == 1
    assert res_oai.gerados_deterministico == 1

    # 3. Sem API key cai automaticamente em modo determinístico
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    sum_auto = LegislativeSummarizer(settings_path=env["settings_path"], provedor="auto")
    assert sum_auto.provedor_ativo == "deterministico"
