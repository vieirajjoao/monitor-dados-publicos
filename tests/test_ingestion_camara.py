"""Testes unitários e de contrato para src/ingestion/camara.py."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date
from pathlib import Path

import httpx
import pytest

import src.ingestion.camara as camara_mod
from src.ingestion.camara import (
    CamaraCollector,
    _extrair_ids_arquivo_proposicoes,
    _extrair_ids_eventos_previstos,
)


def _criar_collector_mock(
    tmp_path: Path,
    handler: Callable[[httpx.Request], httpx.Response],
    max_retries: int = 3,
    delay_entre_paginas: float = 0.25,
) -> CamaraCollector:
    collector = CamaraCollector(
        bronze_dir=tmp_path / "camara",
        max_retries=max_retries,
        delay_entre_paginas=delay_entre_paginas,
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
def test_coletar_catalogo_temas_cache_e_force_refresh(tmp_path: Path) -> None:
    chamadas: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        chamadas.append(request)
        assert request.headers["accept"] == "application/json"
        assert "monitor-dados-publicos" in request.headers["user-agent"]
        return httpx.Response(
            200,
            json={"dados": [{"cod": "56", "nome": "Saúde"}, {"cod": "40", "nome": "Economia"}]},
        )

    with _criar_collector_mock(tmp_path, handler) as collector:
        res1 = collector.coletar_catalogo_temas()
        assert res1.cache_hit is False
        assert res1.registros_ou_bytes == 2
        assert Path(res1.caminho_arquivo).exists()
        assert len(chamadas) == 1

        # 2ª chamada: hit em cache sem nova requisição HTTP
        res2 = collector.coletar_catalogo_temas()
        assert res2.cache_hit is True
        assert res2.registros_ou_bytes == 2
        assert len(chamadas) == 1

        # force_refresh=True: ignora cache e faz novo GET
        res3 = collector.coletar_catalogo_temas(force_refresh=True)
        assert res3.cache_hit is False
        assert len(chamadas) == 2


@pytest.mark.unit
def test_coletar_temas_proposicao_cache_404_e_lote(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(camara_mod.time, "sleep", lambda s: sleeps.append(s))

    chamadas: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        chamadas.append(request.url.path)
        if request.url.path.endswith("/101/temas"):
            return httpx.Response(200, json={"dados": [{"codTema": 56, "tema": "Saúde"}]})
        if request.url.path.endswith("/404/temas"):
            return httpx.Response(404, json={"detail": "Not found"})
        if request.url.path.endswith("/500/temas"):
            return httpx.Response(400, json={"detail": "Bad request"})
        return httpx.Response(200, json={"dados": []})

    with _criar_collector_mock(tmp_path, handler, delay_entre_paginas=0.25) as collector:
        # 404 gracioso sem retry e grava lista vazia
        res_404 = collector.coletar_temas_proposicao("404")
        assert res_404.cache_hit is False
        assert res_404.registros_ou_bytes == 0
        salvo_404 = json.loads(Path(res_404.caminho_arquivo).read_text(encoding="utf-8"))
        assert salvo_404 == {"proposicao_id": "404", "temas": []}

        # Cache hit na segunda chamada para 404
        res_404_cache = collector.coletar_temas_proposicao("404")
        assert res_404_cache.cache_hit is True

        # Erro 400 não engolido na chamada individual
        with pytest.raises(httpx.HTTPStatusError):
            collector.coletar_temas_proposicao("500")

        # Lote com deduplicação, cache hit, erro tratado em log e limite
        resultados = collector.coletar_temas_proposicoes_lote(
            proposicao_ids=["101", "101", "404", "202", "303"],
            limite=3,
        )
        # IDs únicos limitados a 3: ["101", "404", "202"]
        assert [r.dataset for r in resultados] == [
            "proposicao_temas_101",
            "proposicao_temas_404",
            "proposicao_temas_202",
        ]
        assert resultados[0].cache_hit is False
        assert resultados[1].cache_hit is True
        assert resultados[2].cache_hit is False
        # 101 baixou (sleep antes de 404), 404 foi cache hit (sem sleep), 202 era o último (sem sleep)
        assert sleeps == [0.25]


@pytest.mark.unit
def test_get_json_retry_backoff_falha_imediata_e_exaustao(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(camara_mod.time, "sleep", lambda s: sleeps.append(s))

    tentativas = {"n": 0}

    def handler_retry_sucesso(request: httpx.Request) -> httpx.Response:
        tentativas["n"] += 1
        if tentativas["n"] == 1:
            return httpx.Response(429, json={"error": "rate limit"})
        if tentativas["n"] == 2:
            raise httpx.ConnectError("timeout simulado", request=request)
        return httpx.Response(200, json={"dados": [{"ok": True}]})

    with _criar_collector_mock(tmp_path, handler_retry_sucesso, max_retries=3) as collector:
        data = collector._get_json("https://dadosabertos.camara.leg.br/api/v2/teste")
        assert data == {"dados": [{"ok": True}]}
        assert tentativas["n"] == 3
        assert sleeps == [1.5, 3.0]

    # Falha imediata em 400 / 404 sem retry nem sleep
    sleeps.clear()
    chamadas_400 = {"n": 0}

    def handler_400(request: httpx.Request) -> httpx.Response:
        chamadas_400["n"] += 1
        return httpx.Response(400, json={"error": "bad request"})

    with _criar_collector_mock(tmp_path, handler_400, max_retries=3) as collector:
        with pytest.raises(httpx.HTTPStatusError):
            collector._get_json("https://dadosabertos.camara.leg.br/api/v2/invalido")
        assert chamadas_400["n"] == 1
        assert sleeps == []

    # Esgotamento de tentativas em 503 gera RuntimeError
    sleeps.clear()

    def handler_503(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"error": "unavailable"})

    with _criar_collector_mock(tmp_path, handler_503, max_retries=2) as collector:
        with pytest.raises(RuntimeError, match="após 2 tentativas"):
            collector._get_json("https://dadosabertos.camara.leg.br/api/v2/instavel")
        assert sleeps == [1.5, 3.0]


@pytest.mark.unit
def test_baixar_arquivo_estatico_streaming_atomico_cache_e_limpeza_part(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(camara_mod.time, "sleep", lambda s: sleeps.append(s))

    payload_bytes = json.dumps({"dados": [{"id": 1}, {"id": 2}]}).encode("utf-8")
    chamadas = {"n": 0}

    def handler_ok(request: httpx.Request) -> httpx.Response:
        chamadas["n"] += 1
        assert request.url.path.endswith("/arquivos/votacoes/json/votacoes-2026.json")
        return httpx.Response(200, content=payload_bytes)

    with _criar_collector_mock(tmp_path, handler_ok) as collector:
        res1 = collector.baixar_arquivo_estatico("votacoes", 2026, formato="json")
        dest = Path(res1.caminho_arquivo)
        part = dest.with_suffix(".json.part")
        assert res1.cache_hit is False
        assert res1.registros_ou_bytes == len(payload_bytes)
        assert dest.exists() and dest.read_bytes() == payload_bytes
        assert not part.exists()

        # Cache hit sem nova requisição
        res2 = collector.baixar_arquivo_estatico("votacoes", 2026, formato="json")
        assert res2.cache_hit is True
        assert chamadas["n"] == 1

        # carga_historica_ano com subset de datasets
        lote = collector.carga_historica_ano(2026, datasets=("votacoes",))
        assert len(lote) == 1 and lote[0].cache_hit is True

    # Falha durante streaming deve remover .part e lançar erro
    class _BrokenStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b'{"dados": ['
            raise httpx.ReadError("conexão interrompida no meio")

    def handler_falha_stream(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=_BrokenStream())

    with _criar_collector_mock(tmp_path / "broken", handler_falha_stream, max_retries=2) as collector:
        with pytest.raises(RuntimeError, match="Falha ao baixar"):
            collector.baixar_arquivo_estatico("proposicoes", 2026)

        dest = collector.estaticos_dir / "proposicoes" / "proposicoes-2026.json"
        part = dest.with_suffix(".json.part")
        assert not dest.exists()
        assert not part.exists()
        assert sleeps == [2.0, 4.0]


@pytest.mark.unit
def test_paginar_api_hateoas_max_paginas_e_detalhes_votacao(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(camara_mod.time, "sleep", lambda s: sleeps.append(s))

    requests_capturadas: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_capturadas.append(request)
        path = request.url.path
        if path.endswith("/proposicoes"):
            pagina = request.url.params.get("pagina", "1")
            if pagina == "1":
                return httpx.Response(
                    200,
                    json={
                        "dados": [{"id": 10}, {"id": 11}],
                        "links": [
                            {
                                "rel": "next",
                                "href": "https://dadosabertos.camara.leg.br/api/v2/proposicoes?pagina=2&itens=100",
                            }
                        ],
                    },
                )
            if pagina == "2":
                return httpx.Response(
                    200,
                    json={
                        "dados": [{"id": 12}],
                        "links": [
                            {
                                "rel": "next",
                                "href": "https://dadosabertos.camara.leg.br/api/v2/proposicoes?pagina=3&itens=100",
                            }
                        ],
                    },
                )
            return httpx.Response(200, json={"dados": [{"id": 13}], "links": []})

        if path.endswith("/votacoes"):
            return httpx.Response(200, json={"dados": [{"id": "10-1"}], "links": []})
        if path.endswith("/votacoes/10-1/votos"):
            return httpx.Response(200, json={"dados": [{"tipoVoto": "Sim"}]})
        if path.endswith("/votacoes/10-1/orientacoes"):
            return httpx.Response(200, json={"dados": [{"orientacaoVoto": "Sim"}]})
        return httpx.Response(404)

    with _criar_collector_mock(tmp_path, handler, delay_entre_paginas=0.1) as collector:
        res_prop = collector.coletar_proposicoes_incremental(
            data_inicio=date(2026, 4, 1),
            data_fim=date(2026, 4, 10),
            siglas_tipo=["PL"],
            max_paginas=2,
        )
        assert res_prop.registros_ou_bytes == 3
        assert len(requests_capturadas) == 2
        # Página 1 envia dataInicio/siglaTipo; página 2 usa apenas href sem duplicar query_params
        assert requests_capturadas[0].url.params.get("siglaTipo") == "PL"
        assert "siglaTipo" not in requests_capturadas[1].url.params
        assert requests_capturadas[1].url.params.get("pagina") == "2"
        assert sleeps == [0.1]

        ids_extraidos = _extrair_ids_arquivo_proposicoes(Path(res_prop.caminho_arquivo))
        assert ids_extraidos == ["10", "11", "12"]

        res_vot = collector.coletar_votacoes_incremental(date(2026, 4, 1), date(2026, 4, 10))
        assert res_vot.registros_ou_bytes == 1

        detalhe = collector.coletar_detalhes_votacao("10-1")
        assert detalhe["votacao_id"] == "10-1"
        assert len(detalhe["votos"]) == 1
        assert len(detalhe["orientacoes"]) == 1
        assert (collector.incremental_dir / "votacao_detalhe_10-1.json").exists()


@pytest.mark.unit
def test_coletar_eventos_previstos_paginacao_cache_force_e_validacao(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(camara_mod.time, "sleep", lambda s: sleeps.append(s))

    requests_capturadas: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_capturadas.append(request)
        pagina = request.url.params.get("pagina", "1")
        if pagina == "1":
            return httpx.Response(
                200,
                json={
                    "dados": [
                        {"id": 71001, "dataHoraInicio": "2026-04-20T14:00:00", "situacao": "Convocada"},
                        {"id": 71002, "dataHoraInicio": "2026-04-21T10:00:00", "situacao": "Convocada"},
                    ],
                    "links": [
                        {
                            "rel": "next",
                            "href": "https://dadosabertos.camara.leg.br/api/v2/eventos?pagina=2&itens=100",
                        }
                    ],
                },
            )
        return httpx.Response(
            200,
            json={
                "dados": [
                    {"id": 71003, "dataHoraInicio": "2026-04-22T15:00:00", "situacao": "Convocada"},
                ],
                "links": [],
            },
        )

    with _criar_collector_mock(tmp_path, handler, delay_entre_paginas=0.2) as collector:
        with pytest.raises(ValueError, match="dias_futuros"):
            collector.coletar_eventos_previstos(dias_futuros=-1)

        res1 = collector.coletar_eventos_previstos(
            dias_futuros=7,
            data_referencia=date(2026, 4, 20),
        )
        assert res1.cache_hit is False
        assert res1.dataset == "eventos_previstos"
        assert res1.registros_ou_bytes == 3
        destino = Path(res1.caminho_arquivo)
        assert destino == collector.bronze_dir / "eventos_previstos_2026-04-20_a_2026-04-27.json"
        assert destino.exists()
        assert len(requests_capturadas) == 2
        assert requests_capturadas[0].url.params.get("dataInicio") == "2026-04-20"
        assert requests_capturadas[0].url.params.get("dataFim") == "2026-04-27"
        assert requests_capturadas[0].url.params.get("ordem") == "ASC"
        assert requests_capturadas[0].url.params.get("ordenarPor") == "dataHoraInicio"
        assert "dataInicio" not in requests_capturadas[1].url.params
        assert sleeps == [0.2]

        salvo = json.loads(destino.read_text(encoding="utf-8"))
        assert salvo["endpoint"] == "/eventos"
        assert salvo["data_inicio"] == "2026-04-20"
        assert salvo["data_fim"] == "2026-04-27"
        assert len(salvo["dados"]) == 3

        assert _extrair_ids_eventos_previstos(destino) == ["71001", "71002", "71003"]
        assert _extrair_ids_eventos_previstos(tmp_path / "nao_existe.json") == []

        # Cache hit: sem novas requisições nem sleep
        res2 = collector.coletar_eventos_previstos(
            dias_futuros=7,
            data_referencia=date(2026, 4, 20),
        )
        assert res2.cache_hit is True
        assert res2.registros_ou_bytes == 3
        assert len(requests_capturadas) == 2

        # force_refresh=True: consulta novamente respeitando max_paginas
        res3 = collector.coletar_eventos_previstos(
            dias_futuros=7,
            force_refresh=True,
            data_referencia=date(2026, 4, 20),
            max_paginas=1,
        )
        assert res3.cache_hit is False
        assert res3.registros_ou_bytes == 2
        assert len(requests_capturadas) == 3


@pytest.mark.unit
def test_coletar_pauta_evento_cache_404_400_503_e_lote(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(camara_mod.time, "sleep", lambda s: sleeps.append(s))

    chamadas: dict[str, int] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        chamadas[path] = chamadas.get(path, 0) + 1
        if path.endswith("/eventos/71001/pauta"):
            return httpx.Response(
                200,
                json={"dados": [{"ordem": 1, "titulo": "PL 100/2026", "proposicao_": {"id": 2600100}}]},
            )
        if path.endswith("/eventos/71404/pauta"):
            return httpx.Response(404, json={"detail": "Sem pauta"})
        if path.endswith("/eventos/71400/pauta"):
            return httpx.Response(400, json={"detail": "Parâmetro inválido"})
        if path.endswith("/eventos/71503/pauta"):
            if chamadas[path] == 1:
                return httpx.Response(503, json={"detail": "Indisponível"})
            return httpx.Response(200, json={"dados": [{"ordem": 1, "titulo": "Item recuperado"}]})
        return httpx.Response(200, json={"dados": []})

    with _criar_collector_mock(tmp_path, handler, max_retries=3, delay_entre_paginas=0.25) as collector:
        with pytest.raises(ValueError, match="evento_id"):
            collector.coletar_pauta_evento("   ")

        # 1. Sucesso + cache em pauta_evento_{id}.json + sleep de delay_entre_paginas
        res_ok = collector.coletar_pauta_evento(71001)
        assert res_ok.cache_hit is False
        assert res_ok.registros_ou_bytes == 1
        assert Path(res_ok.caminho_arquivo) == collector.bronze_dir / "pauta_evento_71001.json"
        assert sleeps == [0.25]

        # 2. Cache hit: zero HTTP e zero sleep
        sleeps.clear()
        res_cache = collector.coletar_pauta_evento("71001")
        assert res_cache.cache_hit is True
        assert res_cache.registros_ou_bytes == 1
        assert chamadas["/api/v2/eventos/71001/pauta"] == 1
        assert sleeps == []

        # 3. HTTP 404: falha rápido (1 chamada, sem retry) e grava "dados": [] no cache
        res_404 = collector.coletar_pauta_evento("71404")
        assert res_404.cache_hit is False
        assert res_404.registros_ou_bytes == 0
        assert chamadas["/api/v2/eventos/71404/pauta"] == 1
        assert sleeps == [0.25]
        salvo_404 = json.loads(Path(res_404.caminho_arquivo).read_text(encoding="utf-8"))
        assert salvo_404["dados"] == []
        assert collector.coletar_pauta_evento("71404").cache_hit is True

        # 4. HTTP 400: propaga HTTPStatusError imediatamente sem retry nem sleep
        sleeps.clear()
        with pytest.raises(httpx.HTTPStatusError):
            collector.coletar_pauta_evento("71400")
        assert chamadas["/api/v2/eventos/71400/pauta"] == 1
        assert sleeps == []

        # 5. HTTP 503 transitório: aplica retry exponencial e conclui com sucesso
        res_503 = collector.coletar_pauta_evento("71503")
        assert res_503.cache_hit is False
        assert res_503.registros_ou_bytes == 1
        assert chamadas["/api/v2/eventos/71503/pauta"] == 2
        assert sleeps == [1.5, 0.25]

        # 6. Lote: deduplicação, limite, isolamento de erro 400 e sem duplicar sleep
        sleeps.clear()
        lote = collector.coletar_pautas_eventos_lote(
            evento_ids=["71001", "71001", "71400", "71002", "71003"],
            limite=3,
        )
        # IDs únicos limitados a 3: ["71001" (cache), "71400" (erro 400 isolado), "71002" (HTTP 200)]
        assert [r.dataset for r in lote] == ["pauta_evento_71001", "pauta_evento_71002"]
        assert lote[0].cache_hit is True
        assert lote[1].cache_hit is False
        assert sleeps == [0.25]
