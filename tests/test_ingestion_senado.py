"""Testes unitários e de contrato para src/ingestion/senado.py."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date
from pathlib import Path

import httpx
import pytest

import src.ingestion.senado as senado_mod
from src.ingestion.senado import (
    SENADO_BASE_URL,
    SenadoCollector,
    StrictRateLimiter,
    aplicar_jitter_agendamento,
)


def _criar_senado_mock(
    tmp_path: Path,
    handler: Callable[[httpx.Request], httpx.Response],
    max_retries: int = 3,
    max_rps: float = 5.0,
) -> SenadoCollector:
    collector = SenadoCollector(
        bronze_dir=tmp_path / "senado",
        max_rps=max_rps,
        max_retries=max_retries,
    )
    headers = dict(collector._client.headers)
    collector._client.close()
    collector._client = httpx.Client(
        base_url=SENADO_BASE_URL,
        transport=httpx.MockTransport(handler),
        headers=headers,
        follow_redirects=True,
    )
    return collector


@pytest.mark.unit
@pytest.mark.parametrize("rps_invalido", [0.0, -2.0, 10.0, 15.0])
def test_strict_rate_limiter_rejeita_rps_invalido(rps_invalido: float) -> None:
    with pytest.raises(ValueError, match="max_rps"):
        StrictRateLimiter(max_rps=rps_invalido)


@pytest.mark.unit
def test_strict_rate_limiter_e_jitter_sem_espera_real(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []
    relogio = iter([100.0, 100.0, 100.05, 100.25])
    monkeypatch.setattr(senado_mod.time, "monotonic", lambda: next(relogio))
    monkeypatch.setattr(senado_mod.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setattr(senado_mod.random, "uniform", lambda a, b: 0.05)

    limiter = StrictRateLimiter(max_rps=5.0, jitter_max_s=0.08)
    # 1ª chamada: elapsed = 100.0, sleep_for = (0.2 - 100.0) + 0.05 < 0 -> sem sleep
    limiter.wait()
    assert sleeps == []

    # 2ª chamada: elapsed = 0.05, min_interval = 0.2 -> sleep_for = 0.15 + 0.05 = 0.20
    limiter.wait()
    assert len(sleeps) == 1
    assert sleeps[0] == pytest.approx(0.20, rel=1e-6)

    # Jitter de agendamento
    monkeypatch.setattr(senado_mod.random, "uniform", lambda a, b: 12.5)
    atraso = aplicar_jitter_agendamento(max_segundos=30.0)
    assert atraso == 12.5
    assert sleeps[-1] == 12.5


@pytest.mark.unit
def test_depreciacao_204_retry_after_e_404(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(senado_mod.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setattr(senado_mod.random, "uniform", lambda a, b: 0.5)

    tentativas_429 = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/processo/assuntos"):
            return httpx.Response(
                200,
                headers={
                    "Deprecation": "true",
                    "Sunset": "Wed, 31 Dec 2026 23:59:59 GMT",
                    "Link": '<https://legis.senado.leg.br/v2/assuntos>; rel="successor-version"',
                },
                json=[{"id": 1, "assuntoGeral": "Economia"}],
            )
        if path.endswith("/votacao"):
            return httpx.Response(204)
        if path.endswith("/plenario/agenda/dia/20260410"):
            tentativas_429["n"] += 1
            if tentativas_429["n"] == 1:
                return httpx.Response(429, headers={"Retry-After": "7"})
            return httpx.Response(200, json={"Agenda": [{"codigo": "1"}]})
        if path.endswith("/processo/999"):
            return httpx.Response(404)
        return httpx.Response(503)

    with _criar_senado_mock(tmp_path, handler, max_retries=2) as collector:
        collector._limiter.wait = lambda: None  # type: ignore[method-assign]

        # 1. Headers de depreciação expostos no ResultadoColetaSenado
        res_assuntos = collector.coletar_catalogo_assuntos()
        assert res_assuntos.cache_hit is False
        assert res_assuntos.quantidade_registros == 1
        assert len(res_assuntos.avisos_depreciacao) == 1
        aviso = res_assuntos.avisos_depreciacao[0]
        assert aviso["deprecation"] == "true"
        assert "2026" in aviso["sunset"]
        assert "successor-version" in aviso["link"]

        # Cache hit em assuntos
        res_cache = collector.coletar_catalogo_assuntos()
        assert res_cache.cache_hit is True

        # 2. HTTP 204 retorna lista vazia
        res_vot = collector.coletar_votacoes(date(2026, 4, 1), date(2026, 4, 10))
        assert res_vot.quantidade_registros == 0
        assert json.loads(Path(res_vot.caminho_arquivo).read_text(encoding="utf-8")) == []

        # 3. Retry-After numérico respeitado em 429 (max(1.5, 7.0) + 0.5 = 7.5)
        res_agenda = collector.coletar_agenda_plenario(date(2026, 4, 10))
        assert res_agenda.quantidade_registros == 1
        assert sleeps == [7.5]

        # 4. HTTP 404 falha rápido sem retry
        sleeps.clear()
        with pytest.raises(httpx.HTTPStatusError):
            collector._get_json("/processo/999")
        assert sleeps == []

        # 5. Esgotamento de retries em 503 gera RuntimeError
        with pytest.raises(RuntimeError, match="após 2 tentativas"):
            collector._get_json("/processo/instavel")


@pytest.mark.unit
def test_processos_detalhes_cache_legado_lote_e_extracao_codigos(tmp_path: Path) -> None:
    chamadas: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        chamadas.append(request.url.path)
        if request.url.path.endswith("/processo"):
            assert request.url.params["sigla"] == "PL"
            assert request.url.params["tramitando"] == "S"
            return httpx.Response(
                200,
                json=[
                    {"id": "80001", "identificacao": "PL 10/2026"},
                    {"codigoProcesso": "80002", "identificacao": "PL 11/2026"},
                ],
            )
        if request.url.path.endswith("/processo/80001"):
            return httpx.Response(200, json={"id": "80001", "ementa": "Ementa 1"})
        if request.url.path.endswith("/processo/80003"):
            return httpx.Response(404)
        return httpx.Response(200, json={"id": "outro"})

    with _criar_senado_mock(tmp_path, handler) as collector:
        collector._limiter.wait = lambda: None  # type: ignore[method-assign]

        # Cria arquivo legado na raiz do Senado para testar compatibilidade de cache
        legado_path = collector.bronze_dir / "processo_detalhe_80002.json"
        legado_path.write_text(json.dumps({"id": "80002", "origem": "legado"}), encoding="utf-8")

        res_proc = collector.coletar_processos(
            data_inicio=date(2026, 4, 1),
            data_fim=date(2026, 4, 15),
            sigla="pl",
        )
        assert res_proc.quantidade_registros == 2
        payload_salvo = json.loads(Path(res_proc.caminho_arquivo).read_text(encoding="utf-8"))

        codigos = collector._extrair_codigos_processos(payload_salvo)
        assert codigos == ["80001", "80002"]

        # Também extrai códigos de payload envelopado em dict com duplicatas
        assert collector._extrair_codigos_processos(
            {"itens": [{"codigo": 10}, {"codigo": "10"}, "ignorar"]}
        ) == ["10"]

        # Cache legado deve retornar hit sem GET
        det_legado, hit_legado = collector.coletar_detalhe_processo("80002")
        assert hit_legado is True
        assert det_legado["origem"] == "legado"

        # Lote com 1 download (80001), 1 cache hit legado (80002), 1 falha 404 (80003)
        resumo = collector.coletar_detalhes_processos_lote(
            codigos_processos=["80001", "80002", "80001", "80003", "80004"],
            limite=3,
        )
        assert resumo["solicitados"] == 3
        assert resumo["baixados"] == 1
        assert resumo["cache_hits"] == 1
        assert resumo["falhas"] == 1
        assert (collector.detalhes_dir / "processo_detalhe_80001.json").exists()

        # 2ª chamada para 80001 usa cache em detalhes/
        _, hit_novo = collector.coletar_detalhe_processo("80001")
        assert hit_novo is True
