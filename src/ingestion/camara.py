"""Coletor híbrido de Dados Abertos da Câmara dos Deputados (Camada Bronze).

Combina três estratégias recomendadas pela Câmara:
1. Carga histórica via arquivos estáticos anuais (CSV/JSON) em streaming.
2. Atualizações incrementais via API RESTful v2 com paginação automática.
3. Tabelas de referência (catálogo de temas) e enriquecimento sob demanda de
   temas por proposição, com cache local em disco.
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.camara")

CAMARA_API_BASE_URL = "https://dadosabertos.camara.leg.br/api/v2"
CAMARA_STATIC_BASE_URL = "https://dadosabertos.camara.leg.br/arquivos"
STATUS_TRANSITORIOS = {429, 500, 502, 503, 504}

FormatoArquivo = Literal["json", "csv"]
DatasetEstatico = Literal[
    "proposicoes",
    "proposicoesTemas",
    "proposicoesAutores",
    "votacoes",
    "votacoesProposicoes",
    "votacoesOrientacoes",
]

DATASETS_PADRAO: tuple[DatasetEstatico, ...] = (
    "proposicoes",
    "proposicoesTemas",
    "proposicoesAutores",
    "votacoes",
    "votacoesProposicoes",
)


class ResultadoColetaCamara(BaseModel):
    """Resumo estruturado de uma execução de coleta na camada Bronze."""

    modo: Literal["estatico", "incremental", "referencia"]
    dataset: str
    registros_ou_bytes: int = Field(..., ge=0)
    caminho_arquivo: str
    cache_hit: bool = False


class CamaraCollector:
    """Cliente de ingestão para arquivos estáticos e API REST v2 da Câmara."""

    def __init__(
        self,
        bronze_dir: Path | str = Path("data/bronze/camara"),
        timeout: float = 60.0,
        max_retries: int = 3,
        delay_entre_paginas: float = 0.25,
    ) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.estaticos_dir = self.bronze_dir / "estaticos"
        self.incremental_dir = self.bronze_dir / "incremental"
        self.temas_incremental_dir = self.incremental_dir / "temas"
        self.referencias_dir = self.bronze_dir / "referencias"
        self.max_retries = max_retries
        self.delay_entre_paginas = delay_entre_paginas

        self.estaticos_dir.mkdir(parents=True, exist_ok=True)
        self.incremental_dir.mkdir(parents=True, exist_ok=True)
        self.temas_incremental_dir.mkdir(parents=True, exist_ok=True)
        self.referencias_dir.mkdir(parents=True, exist_ok=True)

        self._client = httpx.Client(
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "User-Agent": "monitor-dados-publicos/1.0",
            },
            follow_redirects=True,
        )

    def __enter__(self) -> CamaraCollector:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Executa GET JSON com backoff exponencial apenas para erros transitórios."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self._client.get(url, params=params)
                if response.status_code in STATUS_TRANSITORIOS:
                    raise httpx.HTTPStatusError(
                        f"Status transitório {response.status_code}",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                return response.json()
            except httpx.HTTPStatusError as exc:
                if exc.response is not None and exc.response.status_code not in STATUS_TRANSITORIOS:
                    raise
                last_exc = exc
            except httpx.RequestError as exc:
                last_exc = exc

            wait_seconds = 1.5 * (2 ** (attempt - 1))
            logger.warning(
                "Tentativa %d/%d falhou em %s (%s). Aguardando %.1fs...",
                attempt,
                self.max_retries,
                url,
                last_exc,
                wait_seconds,
            )
            time.sleep(wait_seconds)
        raise RuntimeError(f"Falha ao consultar {url} após {self.max_retries} tentativas") from last_exc

    # ------------------------------------------------------------------
    # 1. Carga Histórica (Arquivos Estáticos Anuais)
    # ------------------------------------------------------------------

    def baixar_arquivo_estatico(
        self,
        dataset: DatasetEstatico,
        ano: int,
        formato: FormatoArquivo = "json",
        force_refresh: bool = False,
    ) -> ResultadoColetaCamara:
        """Baixa arquivo anual estático em streaming para a camada Bronze."""
        sub_dir = self.estaticos_dir / dataset
        sub_dir.mkdir(parents=True, exist_ok=True)
        dest_path = sub_dir / f"{dataset}-{ano}.{formato}"

        if dest_path.exists() and not force_refresh:
            size = dest_path.stat().st_size
            logger.info("Cache Bronze encontrado: %s (%d bytes)", dest_path, size)
            return ResultadoColetaCamara(
                modo="estatico",
                dataset=f"{dataset}-{ano}",
                registros_ou_bytes=size,
                caminho_arquivo=str(dest_path),
                cache_hit=True,
            )

        url = f"{CAMARA_STATIC_BASE_URL}/{dataset}/{formato}/{dataset}-{ano}.{formato}"
        tmp_path = dest_path.with_suffix(f".{formato}.part")

        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info("Baixando arquivo estático (streaming): %s", url)
                total_bytes = 0
                with self._client.stream("GET", url) as response:
                    if response.status_code in STATUS_TRANSITORIOS:
                        raise httpx.HTTPStatusError(
                            f"Status transitório {response.status_code}",
                            request=response.request,
                            response=response,
                        )
                    response.raise_for_status()
                    with tmp_path.open("wb") as fh:
                        for chunk in response.iter_bytes(chunk_size=65_536):
                            fh.write(chunk)
                            total_bytes += len(chunk)
                tmp_path.replace(dest_path)
                logger.info("Arquivo salvo: %s (%.2f MB)", dest_path, total_bytes / (1024 * 1024))
                return ResultadoColetaCamara(
                    modo="estatico",
                    dataset=f"{dataset}-{ano}",
                    registros_ou_bytes=total_bytes,
                    caminho_arquivo=str(dest_path),
                    cache_hit=False,
                )
            except httpx.HTTPStatusError as exc:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
                if exc.response is not None and exc.response.status_code not in STATUS_TRANSITORIOS:
                    raise
                last_exc = exc
            except httpx.RequestError as exc:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
                last_exc = exc

            wait_seconds = 2.0 * (2 ** (attempt - 1))
            logger.warning(
                "Tentativa %d/%d falhou no download %s (%s). Aguardando %.1fs...",
                attempt,
                self.max_retries,
                url,
                last_exc,
                wait_seconds,
            )
            time.sleep(wait_seconds)

        raise RuntimeError(f"Falha ao baixar {url} após {self.max_retries} tentativas") from last_exc

    def carga_historica_ano(
        self,
        ano: int,
        datasets: tuple[DatasetEstatico, ...] = DATASETS_PADRAO,
        formato: FormatoArquivo = "json",
        force_refresh: bool = False,
    ) -> list[ResultadoColetaCamara]:
        """Baixa o conjunto completo de arquivos estáticos para um ano."""
        resultados: list[ResultadoColetaCamara] = []
        for ds in datasets:
            resultados.append(
                self.baixar_arquivo_estatico(
                    dataset=ds,
                    ano=ano,
                    formato=formato,
                    force_refresh=force_refresh,
                )
            )
        return resultados

    # ------------------------------------------------------------------
    # 2. Referências e Taxonomia Oficial (Temas)
    # ------------------------------------------------------------------

    def coletar_catalogo_temas(self, force_refresh: bool = False) -> ResultadoColetaCamara:
        """Baixa o catálogo oficial /referencias/proposicoes/codTema com cache local."""
        dest_path = self.referencias_dir / "temas.json"
        if dest_path.exists() and not force_refresh:
            cached = json.loads(dest_path.read_text(encoding="utf-8"))
            dados = cached.get("dados", cached) if isinstance(cached, dict) else cached
            qtd = len(dados) if isinstance(dados, list) else 0
            logger.info("Cache Bronze encontrado: %s (%d temas)", dest_path, qtd)
            return ResultadoColetaCamara(
                modo="referencia",
                dataset="codTema",
                registros_ou_bytes=qtd,
                caminho_arquivo=str(dest_path),
                cache_hit=True,
            )

        url = f"{CAMARA_API_BASE_URL}/referencias/proposicoes/codTema"
        logger.info("Coletando catálogo oficial de temas da Câmara: %s", url)
        payload = self._get_json(url)
        dados = payload.get("dados") or []

        dest_path.write_text(
            json.dumps(
                {
                    "fonte": "camara_api_v2",
                    "endpoint": "/referencias/proposicoes/codTema",
                    "dados": dados,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        logger.info("Catálogo de temas salvo em %s (%d temas)", dest_path, len(dados))
        return ResultadoColetaCamara(
            modo="referencia",
            dataset="codTema",
            registros_ou_bytes=len(dados),
            caminho_arquivo=str(dest_path),
            cache_hit=False,
        )

    def coletar_temas_proposicao(
        self,
        proposicao_id: int | str,
        force_refresh: bool = False,
    ) -> ResultadoColetaCamara:
        """Coleta áreas temáticas de uma proposição via /proposicoes/{id}/temas."""
        prop_id = str(proposicao_id).strip()
        dest_path = self.temas_incremental_dir / f"proposicao_temas_{prop_id}.json"

        if dest_path.exists() and not force_refresh:
            cached = json.loads(dest_path.read_text(encoding="utf-8"))
            temas = cached.get("temas") or cached.get("dados") or []
            return ResultadoColetaCamara(
                modo="incremental",
                dataset=f"proposicao_temas_{prop_id}",
                registros_ou_bytes=len(temas),
                caminho_arquivo=str(dest_path),
                cache_hit=True,
            )

        url = f"{CAMARA_API_BASE_URL}/proposicoes/{prop_id}/temas"
        try:
            payload = self._get_json(url)
            temas = payload.get("dados") or []
        except httpx.HTTPStatusError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                logger.warning("Proposição %s não retornou temas (HTTP 404).", prop_id)
                temas = []
            else:
                raise

        dest_path.write_text(
            json.dumps(
                {
                    "proposicao_id": prop_id,
                    "temas": temas,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return ResultadoColetaCamara(
            modo="incremental",
            dataset=f"proposicao_temas_{prop_id}",
            registros_ou_bytes=len(temas),
            caminho_arquivo=str(dest_path),
            cache_hit=False,
        )

    def coletar_temas_proposicoes_lote(
        self,
        proposicao_ids: list[int | str],
        force_refresh: bool = False,
        limite: int | None = None,
    ) -> list[ResultadoColetaCamara]:
        """Coleta temas sob demanda para um lote de proposições com cache e rate control."""
        unicos = list(dict.fromkeys(str(pid).strip() for pid in proposicao_ids if str(pid).strip()))
        if limite is not None and limite >= 0:
            unicos = unicos[:limite]

        resultados: list[ResultadoColetaCamara] = []
        baixados = 0
        em_cache = 0

        for idx, prop_id in enumerate(unicos, start=1):
            try:
                res = self.coletar_temas_proposicao(prop_id, force_refresh=force_refresh)
                resultados.append(res)
                if res.cache_hit:
                    em_cache += 1
                else:
                    baixados += 1
                    if idx < len(unicos) and self.delay_entre_paginas > 0:
                        time.sleep(self.delay_entre_paginas)
            except Exception as exc:
                logger.warning("Falha ao coletar temas da proposição %s: %s", prop_id, exc)

        logger.info(
            "Coleta de temas em lote concluída | total=%d | baixados=%d | cache=%d",
            len(resultados),
            baixados,
            em_cache,
        )
        return resultados

    # ------------------------------------------------------------------
    # 3. Atualização Incremental (API RESTful v2)
    # ------------------------------------------------------------------

    def _paginar_api(
        self,
        endpoint: str,
        params: dict[str, Any],
        max_paginas: int | None = None,
    ) -> list[dict[str, Any]]:
        """Percorre todas as páginas seguindo o link HATEOAS rel='next'."""
        url: str | None = f"{CAMARA_API_BASE_URL}/{endpoint.lstrip('/')}"
        query_params: dict[str, Any] | None = {**params, "itens": min(int(params.get("itens", 100)), 100)}
        acumulado: list[dict[str, Any]] = []
        pagina = 0

        while url:
            pagina += 1
            payload = self._get_json(url, params=query_params)
            dados = payload.get("dados") or []
            acumulado.extend(dados)
            logger.info(
                "API %s | página %d | +%d itens (total=%d)",
                endpoint,
                pagina,
                len(dados),
                len(acumulado),
            )

            if max_paginas is not None and pagina >= max_paginas:
                break

            links = payload.get("links") or []
            next_url = next((lk["href"] for lk in links if lk.get("rel") == "next"), None)
            url = next_url
            query_params = None

            if url and self.delay_entre_paginas > 0:
                time.sleep(self.delay_entre_paginas)

        return acumulado

    def coletar_proposicoes_incremental(
        self,
        data_inicio: date,
        data_fim: date,
        siglas_tipo: list[str] | None = None,
        max_paginas: int | None = None,
    ) -> ResultadoColetaCamara:
        """Coleta proposições apresentadas ou tramitadas no intervalo via API v2."""
        params: dict[str, Any] = {
            "dataInicio": data_inicio.isoformat(),
            "dataFim": data_fim.isoformat(),
            "ordem": "DESC",
            "ordenarPor": "id",
            "itens": 100,
        }
        if siglas_tipo:
            params["siglaTipo"] = siglas_tipo

        registros = self._paginar_api("proposicoes", params=params, max_paginas=max_paginas)
        dest_path = (
            self.incremental_dir
            / f"proposicoes_{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        )
        dest_path.write_text(
            json.dumps(registros, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        logger.info("Salvas %d proposições incrementais em %s", len(registros), dest_path)
        return ResultadoColetaCamara(
            modo="incremental",
            dataset="proposicoes",
            registros_ou_bytes=len(registros),
            caminho_arquivo=str(dest_path),
        )

    def coletar_votacoes_incremental(
        self,
        data_inicio: date,
        data_fim: date,
        max_paginas: int | None = None,
    ) -> ResultadoColetaCamara:
        """Coleta votações ocorridas no intervalo via API v2."""
        params: dict[str, Any] = {
            "dataInicio": data_inicio.isoformat(),
            "dataFim": data_fim.isoformat(),
            "ordem": "DESC",
            "ordenarPor": "dataHoraRegistro",
            "itens": 100,
        }
        registros = self._paginar_api("votacoes", params=params, max_paginas=max_paginas)
        dest_path = (
            self.incremental_dir
            / f"votacoes_{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        )
        dest_path.write_text(
            json.dumps(registros, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        logger.info("Salvas %d votações incrementais em %s", len(registros), dest_path)
        return ResultadoColetaCamara(
            modo="incremental",
            dataset="votacoes",
            registros_ou_bytes=len(registros),
            caminho_arquivo=str(dest_path),
        )

    def coletar_detalhes_votacao(self, votacao_id: str) -> dict[str, Any]:
        """Busca votos nominais e orientações de bancada de uma votação específica."""
        votos = self._get_json(f"{CAMARA_API_BASE_URL}/votacoes/{votacao_id}/votos").get("dados", [])
        orientacoes = self._get_json(
            f"{CAMARA_API_BASE_URL}/votacoes/{votacao_id}/orientacoes"
        ).get("dados", [])
        detalhe = {"votacao_id": votacao_id, "votos": votos, "orientacoes": orientacoes}

        dest_path = self.incremental_dir / f"votacao_detalhe_{votacao_id}.json"
        dest_path.write_text(json.dumps(detalhe, ensure_ascii=False, indent=2), encoding="utf-8")
        return detalhe

    # ------------------------------------------------------------------
    # 4. Pautas Futuras (Eventos Previstos e Itens de Pauta)
    # ------------------------------------------------------------------

    def coletar_eventos_previstos(
        self,
        dias_futuros: int = 7,
        force_refresh: bool = False,
        *,
        data_referencia: date | None = None,
        max_paginas: int | None = None,
    ) -> ResultadoColetaCamara:
        """Coleta eventos previstos da Câmara via GET /eventos na janela futura."""
        if dias_futuros < 0:
            raise ValueError("dias_futuros deve ser maior ou igual a zero.")

        data_inicio = data_referencia or date.today()
        data_fim = data_inicio + timedelta(days=dias_futuros)
        dest_path = (
            self.bronze_dir
            / f"eventos_previstos_{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        )

        if dest_path.exists() and not force_refresh:
            cached = json.loads(dest_path.read_text(encoding="utf-8"))
            dados = cached.get("dados", cached) if isinstance(cached, dict) else cached
            qtd = len(dados) if isinstance(dados, list) else 0
            logger.info("Cache Bronze encontrado: %s (%d eventos previstos)", dest_path, qtd)
            return ResultadoColetaCamara(
                modo="incremental",
                dataset="eventos_previstos",
                registros_ou_bytes=qtd,
                caminho_arquivo=str(dest_path),
                cache_hit=True,
            )

        params: dict[str, Any] = {
            "dataInicio": data_inicio.isoformat(),
            "dataFim": data_fim.isoformat(),
            "ordem": "ASC",
            "ordenarPor": "dataHoraInicio",
            "itens": 100,
        }
        registros = self._paginar_api("eventos", params=params, max_paginas=max_paginas)
        dest_path.write_text(
            json.dumps(
                {
                    "fonte": "camara_api_v2",
                    "endpoint": "/eventos",
                    "data_inicio": data_inicio.isoformat(),
                    "data_fim": data_fim.isoformat(),
                    "dados": registros,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        logger.info("Salvos %d eventos previstos em %s", len(registros), dest_path)
        return ResultadoColetaCamara(
            modo="incremental",
            dataset="eventos_previstos",
            registros_ou_bytes=len(registros),
            caminho_arquivo=str(dest_path),
            cache_hit=False,
        )

    def coletar_pauta_evento(
        self,
        evento_id: int | str,
        force_refresh: bool = False,
    ) -> ResultadoColetaCamara:
        """Coleta itens da pauta de um evento via GET /eventos/{id}/pauta com cache Bronze."""
        ev_id = str(evento_id).strip()
        if not ev_id:
            raise ValueError("evento_id não pode ser vazio.")

        dest_path = self.bronze_dir / f"pauta_evento_{ev_id}.json"
        if dest_path.exists() and not force_refresh:
            cached = json.loads(dest_path.read_text(encoding="utf-8"))
            dados = cached.get("dados", cached) if isinstance(cached, dict) else cached
            qtd = len(dados) if isinstance(dados, list) else 0
            return ResultadoColetaCamara(
                modo="incremental",
                dataset=f"pauta_evento_{ev_id}",
                registros_ou_bytes=qtd,
                caminho_arquivo=str(dest_path),
                cache_hit=True,
            )

        url = f"{CAMARA_API_BASE_URL}/eventos/{ev_id}/pauta"
        try:
            payload = self._get_json(url)
            dados = payload.get("dados") or []
        except httpx.HTTPStatusError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                logger.warning("Evento %s não retornou pauta (HTTP 404).", ev_id)
                dados = []
            else:
                raise

        if self.delay_entre_paginas > 0:
            time.sleep(self.delay_entre_paginas)

        dest_path.write_text(
            json.dumps(
                {
                    "fonte": "camara_api_v2",
                    "endpoint": f"/eventos/{ev_id}/pauta",
                    "evento_id": ev_id,
                    "dados": dados,
                },
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return ResultadoColetaCamara(
            modo="incremental",
            dataset=f"pauta_evento_{ev_id}",
            registros_ou_bytes=len(dados),
            caminho_arquivo=str(dest_path),
            cache_hit=False,
        )

    def coletar_pautas_eventos_lote(
        self,
        evento_ids: list[int | str],
        force_refresh: bool = False,
        limite: int | None = None,
    ) -> list[ResultadoColetaCamara]:
        """Coleta pautas para um lote de eventos com deduplicação, limite e isolamento de falhas."""
        unicos = list(dict.fromkeys(str(eid).strip() for eid in evento_ids if str(eid).strip()))
        if limite is not None and limite >= 0:
            unicos = unicos[:limite]

        resultados: list[ResultadoColetaCamara] = []
        baixados = 0
        em_cache = 0

        for ev_id in unicos:
            try:
                res = self.coletar_pauta_evento(ev_id, force_refresh=force_refresh)
                resultados.append(res)
                if res.cache_hit:
                    em_cache += 1
                else:
                    baixados += 1
            except Exception as exc:
                logger.warning("Falha ao coletar pauta do evento %s: %s", ev_id, exc)

        logger.info(
            "Coleta de pautas em lote concluída | total=%d | baixados=%d | cache=%d",
            len(resultados),
            baixados,
            em_cache,
        )
        return resultados


def _extrair_ids_arquivo_proposicoes(caminho: Path) -> list[str]:
    """Extrai lista de IDs de um JSON incremental ou estático de proposições."""
    payload = json.loads(caminho.read_text(encoding="utf-8"))
    registros = payload.get("dados", []) if isinstance(payload, dict) else payload
    ids: list[str] = []
    if isinstance(registros, list):
        for item in registros:
            if isinstance(item, dict) and item.get("id") is not None:
                ids.append(str(item["id"]))
    return ids


def _extrair_ids_eventos_previstos(caminho: Path) -> list[str]:
    """Extrai lista deduplicada de IDs de um JSON de eventos previstos na Bronze."""
    if not caminho.exists():
        return []
    payload = json.loads(caminho.read_text(encoding="utf-8"))
    registros = payload.get("dados", []) if isinstance(payload, dict) else payload
    ids: list[str] = []
    if isinstance(registros, list):
        for item in registros:
            if isinstance(item, dict) and item.get("id") is not None:
                ev_id = str(item["id"]).strip()
                if ev_id:
                    ids.append(ev_id)
    return list(dict.fromkeys(ids))


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Coletor Câmara dos Deputados (Camada Bronze)")
    sub = parser.add_subparsers(dest="comando", required=True)

    p_hist = sub.add_parser("historico", help="Baixa arquivos estáticos anuais")
    p_hist.add_argument("--ano", type=int, default=date.today().year, help="Ano de referência")
    p_hist.add_argument(
        "--dataset",
        type=str,
        choices=list(DATASETS_PADRAO) + ["votacoesOrientacoes", "todos"],
        default="votacoes",
        help="Dataset específico ou 'todos'",
    )
    p_hist.add_argument("--formato", choices=["json", "csv"], default="json")
    p_hist.add_argument("--force", action="store_true", help="Ignora cache Bronze")

    p_inc = sub.add_parser("incremental", help="Consulta API REST v2 por janela de datas")
    p_inc.add_argument("--dias", type=int, default=7, help="Janela retroativa em dias")
    p_inc.add_argument("--max-paginas", type=int, default=2, help="Limite de páginas (teste rápido)")
    p_inc.add_argument(
        "--com-temas",
        action="store_true",
        help="Coleta também catálogo codTema e /proposicoes/{id}/temas para os itens coletados",
    )
    p_inc.add_argument(
        "--limite-temas",
        type=int,
        default=25,
        help="Máximo de proposições para buscar temas sob demanda quando --com-temas estiver ativo",
    )

    p_ref = sub.add_parser("referencias", help="Baixa tabelas de referência da API (catálogo de temas)")
    p_ref.add_argument("--force", action="store_true", help="Ignora cache local de referências")

    p_temas = sub.add_parser("temas", help="Coleta temas sob demanda de proposições específicas")
    p_temas.add_argument(
        "--proposicao-id",
        action="append",
        dest="proposicao_ids",
        default=[],
        help="ID de proposição da Câmara (pode ser repetido)",
    )
    p_temas.add_argument(
        "--arquivo-proposicoes",
        type=str,
        default=None,
        help="Arquivo JSON de proposições incrementais para extrair IDs",
    )
    p_temas.add_argument("--limite", type=int, default=20, help="Limite de proposições por execução")
    p_temas.add_argument("--force", action="store_true", help="Ignora cache local")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    with CamaraCollector() as collector:
        if args.comando == "historico":
            if args.dataset == "todos":
                res = collector.carga_historica_ano(
                    ano=args.ano,
                    formato=args.formato,
                    force_refresh=args.force,
                )
                print(json.dumps([r.model_dump() for r in res], ensure_ascii=False, indent=2))
            else:
                res_unico = collector.baixar_arquivo_estatico(
                    dataset=args.dataset,
                    ano=args.ano,
                    formato=args.formato,
                    force_refresh=args.force,
                )
                print(json.dumps(res_unico.model_dump(), ensure_ascii=False, indent=2))

        elif args.comando == "referencias":
            res_ref = collector.coletar_catalogo_temas(force_refresh=args.force)
            print(json.dumps(res_ref.model_dump(), ensure_ascii=False, indent=2))

        elif args.comando == "temas":
            ids = list(args.proposicao_ids)
            if args.arquivo_proposicoes:
                ids.extend(_extrair_ids_arquivo_proposicoes(Path(args.arquivo_proposicoes)))
            if not ids:
                raise SystemExit("Informe ao menos um --proposicao-id ou --arquivo-proposicoes.")
            res_lote = collector.coletar_temas_proposicoes_lote(
                proposicao_ids=ids,
                force_refresh=args.force,
                limite=args.limite,
            )
            print(json.dumps([r.model_dump() for r in res_lote], ensure_ascii=False, indent=2))

        elif args.comando == "incremental":
            hoje = date.today()
            inicio = hoje - timedelta(days=args.dias)
            res_prop = collector.coletar_proposicoes_incremental(
                data_inicio=inicio,
                data_fim=hoje,
                siglas_tipo=["PL", "PEC", "MPV"],
                max_paginas=args.max_paginas,
            )
            res_vot = collector.coletar_votacoes_incremental(
                data_inicio=inicio,
                data_fim=hoje,
                max_paginas=args.max_paginas,
            )
            saida: list[dict[str, Any]] = [res_prop.model_dump(), res_vot.model_dump()]

            if args.com_temas:
                res_cat = collector.coletar_catalogo_temas()
                saida.append(res_cat.model_dump())
                ids_inc = _extrair_ids_arquivo_proposicoes(Path(res_prop.caminho_arquivo))
                res_temas = collector.coletar_temas_proposicoes_lote(
                    proposicao_ids=ids_inc,
                    limite=args.limite_temas,
                )
                saida.append(
                    {
                        "modo": "incremental",
                        "dataset": "proposicoes_temas_lote",
                        "total_processado": len(res_temas),
                        "cache_hits": sum(1 for r in res_temas if r.cache_hit),
                    }
                )

            print(json.dumps(saida, ensure_ascii=False, indent=2))