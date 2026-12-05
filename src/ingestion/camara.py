"""Coletor híbrido de Dados Abertos da Câmara dos Deputados (Camada Bronze).

Combina duas estratégias recomendadas pela Câmara:
1. Carga histórica via arquivos estáticos anuais (CSV/JSON) em streaming.
2. Atualizações incrementais via API RESTful v2 com paginação automática.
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

    modo: Literal["estatico", "incremental"]
    dataset: str
    registros_ou_bytes: int = Field(..., ge=0)
    caminho_arquivo: str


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
        self.max_retries = max_retries
        self.delay_entre_paginas = delay_entre_paginas

        self.estaticos_dir.mkdir(parents=True, exist_ok=True)
        self.incremental_dir.mkdir(parents=True, exist_ok=True)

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

    def __exit__(self, *args: Any) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _get_json(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """Executa GET JSON com backoff exponencial para erros 5xx/429/rede."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self._client.get(url, params=params)
                if response.status_code in {429, 500, 502, 503, 504}:
                    raise httpx.HTTPStatusError(
                        f"Status transitório {response.status_code}",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                return response.json()
            except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                last_exc = exc
                wait_seconds = 1.5 * (2 ** (attempt - 1))
                logger.warning(
                    "Tentativa %d/%d falhou em %s (%s). Aguardando %.1fs...",
                    attempt,
                    self.max_retries,
                    url,
                    exc,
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
            )

        url = f"{CAMARA_STATIC_BASE_URL}/{dataset}/{formato}/{dataset}-{ano}.{formato}"
        tmp_path = dest_path.with_suffix(f".{formato}.part")

        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info("Baixando arquivo estático (streaming): %s", url)
                total_bytes = 0
                with self._client.stream("GET", url) as response:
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
                )
            except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                last_exc = exc
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)
                wait_seconds = 2.0 * (2 ** (attempt - 1))
                logger.warning(
                    "Tentativa %d/%d falhou no download %s (%s). Aguardando %.1fs...",
                    attempt,
                    self.max_retries,
                    url,
                    exc,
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
    # 2. Atualização Incremental (API RESTful v2)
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
            # O href de rel="next" já contém os parâmetros de query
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
            print(
                json.dumps(
                    [res_prop.model_dump(), res_vot.model_dump()],
                    ensure_ascii=False,
                    indent=2,
                )
            )