"""Testes unitários e de contrato para src/ingestion/querido_diario.py."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date
from pathlib import Path

import httpx
import pytest
import yaml

import src.ingestion.querido_diario as qd_mod
from src.ingestion.querido_diario import (
    QUERIDO_DIARIO_BASE_URL,
    QueridoDiarioCollector,
    _slugify,
    carregar_keywords_yaml,
)


def _criar_qd_mock(
    tmp_path: Path,
    handler: Callable[[httpx.Request], httpx.Response],
    max_retries: int = 2,
    delay: float = 0.0,
) -> QueridoDiarioCollector:
    collector = QueridoDiarioCollector(
        bronze_dir=tmp_path / "querido_diario",
        max_retries=max_retries,
        delay_entre_requisicoes=delay,
    )
    headers = dict(collector._client.headers)
    collector._client.close()
    collector._client = httpx.Client(
        base_url=QUERIDO_DIARIO_BASE_URL,
        transport=httpx.MockTransport(handler),
        headers=headers,
        follow_redirects=True,
    )
    return collector


@pytest.mark.unit
def test_coletar_diarios_erro_sem_territorios_e_paginacao_multiplos_ids(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(qd_mod.time, "sleep", lambda _: None)
    requests_recebidas: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_recebidas.append(request)
        offset = int(request.url.params["offset"])
        if offset == 0:
            return httpx.Response(
                200,
                json={
                    "total_gazettes": 5,
                    "gazettes": [
                        {"territory_id": "3106200", "date": "2026-04-10", "excerpts": ["t1"]},
                        {"territory_id": "3170206", "date": "2026-04-09", "excerpts": ["t2"]},
                    ],
                },
            )
        if offset == 2:
            return httpx.Response(
                200,
                json={
                    "total_gazettes": 5,
                    "gazettes": [
                        {"territory_id": "3106200", "date": "2026-04-08", "excerpts": ["t3"]},
                        {"territory_id": "3170206", "date": "2026-04-07", "excerpts": ["t4"]},
                    ],
                },
            )
        return httpx.Response(
            200,
            json={
                "total_gazettes": 5,
                "gazettes": [
                    {"territory_id": "3170206", "date": "2026-04-06", "excerpts": ["t5"]},
                ],
            },
        )

    with _criar_qd_mock(tmp_path, handler) as collector:
        with pytest.raises(ValueError, match="territory_ids"):
            collector.coletar_diarios([], date(2026, 4, 1), date(2026, 4, 15))

        res = collector.coletar_diarios(
            territory_ids=["3106200", "3170206"],
            data_inicio=date(2026, 4, 1),
            data_fim=date(2026, 4, 15),
            querystring="orçamento",
            page_size=2,
            max_paginas=2,
        )
        assert res.total_encontrado_api == 5
        assert res.registros_coletados == 4
        assert len(requests_recebidas) == 2

        # Valida múltiplos territory_ids repetidos na query string e avanço de offset
        assert requests_recebidas[0].url.params.get_list("territory_ids") == ["3106200", "3170206"]
        assert requests_recebidas[0].url.params["offset"] == "0"
        assert requests_recebidas[0].url.params["size"] == "2"
        assert requests_recebidas[0].url.params["querystring"] == "orçamento"
        assert requests_recebidas[1].url.params["offset"] == "2"

        envelope = json.loads(Path(res.caminho_arquivo).read_text(encoding="utf-8"))
        assert envelope["metadados_coleta"]["territory_ids"] == ["3106200", "3170206"]
        assert envelope["metadados_coleta"]["coletados"] == 4
        assert len(envelope["gazettes"]) == 4

        # Sem max_paginas coleta todas as páginas até atingir total_gazettes=5
        requests_recebidas.clear()
        res_all = collector.coletar_por_keywords(
            territory_ids=["3170206"],
            keywords=["saúde"],
            data_inicio=date(2026, 4, 1),
            data_fim=date(2026, 4, 15),
        )
        assert len(res_all) == 1
        assert res_all[0].registros_coletados == 5
        assert len(requests_recebidas) == 4


@pytest.mark.unit
def test_querido_diario_rate_limit_e_retry_backoff(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(qd_mod.time, "sleep", lambda s: sleeps.append(s))

    tentativas = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        tentativas["n"] += 1
        if tentativas["n"] == 1:
            return httpx.Response(429)
        return httpx.Response(200, json={"total_gazettes": 0, "gazettes": []})

    with _criar_qd_mock(tmp_path, handler, max_retries=2, delay=0.0) as collector:
        payload = collector._get_json("/gazettes", params=[("territory_ids", "3170206")])
        assert payload["total_gazettes"] == 0
        assert sleeps == [1.5]

    # Esgotamento de tentativas em 503
    sleeps.clear()
    with _criar_qd_mock(
        tmp_path / "fail",
        lambda req: httpx.Response(503),
        max_retries=2,
        delay=0.0,
    ) as collector:
        with pytest.raises(RuntimeError, match="após 2 tentativas"):
            collector._get_json("/gazettes", params=[])
        assert sleeps == [1.5, 3.0]


@pytest.mark.unit
def test_carregar_keywords_yaml_todos_formatos_e_slugify(tmp_path: Path) -> None:
    # 1. Lista simples
    p_lista = tmp_path / "lista.yaml"
    p_lista.write_text(yaml.safe_dump(["saúde", "educação", "  "]), encoding="utf-8")
    assert carregar_keywords_yaml(p_lista) == ["saúde", "educação"]

    # 2. Dict plano
    p_plano = tmp_path / "plano.yaml"
    p_plano.write_text(
        yaml.safe_dump({"tema_a": ["orçamento", "imposto"], "tema_b": ["imposto", "tributo"]}),
        encoding="utf-8",
    )
    assert carregar_keywords_yaml(p_plano) == ["orçamento", "imposto", "tributo"]

    # 3. Dict aninhado (formato real de config/keywords.yaml)
    p_aninhado = tmp_path / "aninhado.yaml"
    p_aninhado.write_text(
        yaml.safe_dump(
            {
                "saude_educacao": {
                    "severidade": "ALTA",
                    "termos": ["saúde", "medicamento"],
                },
                "fiscal": {
                    "severidade": "CRITICA",
                    "termos": ["orçamento", "saúde"],
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert carregar_keywords_yaml(p_aninhado) == ["saúde", "medicamento", "orçamento"]

    # 4. Arquivo inexistente
    with pytest.raises(FileNotFoundError):
        carregar_keywords_yaml(tmp_path / "nao_existe.yaml")

    # 5. _slugify
    assert _slugify("Orçamento & Saúde!") == "or_amento_sa_de"
    assert _slugify("   ") == "todos"
