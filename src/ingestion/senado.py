"""Coletor de Dados Abertos Legislativos do Senado Federal (Camada Bronze).

Implementa rate limiting estrito (< 10 req/s), jitter para evitar picos em
horários redondos, backoff para HTTP 429/503 e monitoramento automático dos
cabeçalhos HTTP Deprecation, Sunset e Link.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import threading
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import httpx
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.senado")

SENADO_BASE_URL = "https://legis.senado.leg.br/dadosabertos"


class ResultadoColetaSenado(BaseModel):
    """Resumo estruturado de uma coleta na camada Bronze do Senado."""

    recurso: str
    quantidade_registros: int = Field(..., ge=0)
    caminho_arquivo: str
    avisos_depreciacao: list[dict[str, str]] = Field(default_factory=list)


class StrictRateLimiter:
    """Limitador de taxa baseado em intervalo mínimo entre requisições + jitter."""

    def __init__(self, max_rps: float = 5.0, jitter_max_s: float = 0.08) -> None:
        if not (0 < max_rps < 10.0):
            raise ValueError("max_rps deve ser estritamente maior que 0 e menor que 10.0")
        self._min_interval = 1.0 / max_rps
        self._jitter_max_s = max(0.0, jitter_max_s)
        self._lock = threading.Lock()
        self._last_call = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_call
            jitter = random.uniform(0.0, self._jitter_max_s) if self._jitter_max_s > 0 else 0.0
            sleep_for = (self._min_interval - elapsed) + jitter
            if sleep_for > 0:
                time.sleep(sleep_for)
            self._last_call = time.monotonic()


def aplicar_jitter_agendamento(max_segundos: float = 45.0) -> float:
    """Aplica atraso aleatório inicial para jobs agendados (evita horários redondos)."""
    atraso = random.uniform(1.0, max_segundos)
    logger.info("Aplicando jitter de agendamento: aguardando %.2fs...", atraso)
    time.sleep(atraso)
    return atraso


class SenadoCollector:
    """Cliente de ingestão para rotas atuais da API de Dados Abertos do Senado."""

    def __init__(
        self,
        bronze_dir: Path | str = Path("data/bronze/senado"),
        max_rps: float = 5.0,
        timeout: float = 30.0,
        max_retries: int = 4,
    ) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.bronze_dir.mkdir(parents=True, exist_ok=True)
        self.max_retries = max_retries
        self._limiter = StrictRateLimiter(max_rps=max_rps)
        self._deprecation_warnings: list[dict[str, str]] = []

        self._client = httpx.Client(
            base_url=SENADO_BASE_URL,
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "User-Agent": "monitor-dados-publicos/1.0",
            },
            follow_redirects=True,
        )

    def __enter__(self) -> SenadoCollector:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _inspecionar_depreciacao(self, response: httpx.Response) -> None:
        """Registra cabeçalhos Deprecation, Sunset e Link quando retornados pela API."""
        deprecation = response.headers.get("Deprecation")
        sunset = response.headers.get("Sunset")
        link = response.headers.get("Link")

        if deprecation or sunset:
            aviso = {
                "url": str(response.request.url),
                "deprecation": deprecation or "",
                "sunset": sunset or "",
                "link": link or "",
            }
            self._deprecation_warnings.append(aviso)
            logger.warning(
                "ROTA DEPRECIADA DETECTADA | url=%s | Deprecation=%s | Sunset=%s | Link=%s",
                aviso["url"],
                aviso["deprecation"],
                aviso["sunset"],
                aviso["link"],
            )

    def _get_json(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """Executa GET respeitando rate limit, jitter e backoff para 429/503."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            self._limiter.wait()
            try:
                response = self._client.get(path, params=params)
                self._inspecionar_depreciacao(response)

                if response.status_code in {429, 500, 502, 503, 504}:
                    retry_after = response.headers.get("Retry-After")
                    raise httpx.HTTPStatusError(
                        f"Status transitório {response.status_code} (Retry-After={retry_after})",
                        request=response.request,
                        response=response,
                    )

                if response.status_code == 204 or not response.content.strip():
                    return []

                response.raise_for_status()
                return response.json()

            except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                last_exc = exc
                base_wait = 1.5 * (2 ** (attempt - 1))
                # Respeita Retry-After quando enviado em HTTP 429/503
                if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                    ra = exc.response.headers.get("Retry-After")
                    if ra and ra.isdigit():
                        base_wait = max(base_wait, float(ra))

                wait_seconds = base_wait + random.uniform(0.2, 1.0)
                logger.warning(
                    "Tentativa %d/%d falhou em %s (%s). Aguardando %.2fs...",
                    attempt,
                    self.max_retries,
                    path,
                    exc,
                    wait_seconds,
                )
                time.sleep(wait_seconds)

        raise RuntimeError(f"Falha ao consultar {path} após {self.max_retries} tentativas") from last_exc

    @staticmethod
    def _contar_itens(payload: Any) -> int:
        if isinstance(payload, list):
            return len(payload)
        if isinstance(payload, dict):
            # Extrai contagem comum em envelopes JSON do Senado
            for valor in payload.values():
                if isinstance(valor, list):
                    return len(valor)
            return 1 if payload else 0
        return 0

    # ------------------------------------------------------------------
    # Endpoints atuais (sem rotas depreciadas)
    # ------------------------------------------------------------------

    def coletar_processos(
        self,
        data_inicio: date,
        data_fim: date,
        sigla: str | None = None,
        tramitando: str | None = "S",
    ) -> ResultadoColetaSenado:
        """Coleta processos legislativos via rota atual /processo."""
        params: dict[str, Any] = {
            "dataInicioApresentacao": data_inicio.isoformat(),
            "dataFimApresentacao": data_fim.isoformat(),
        }
        if sigla:
            params["sigla"] = sigla.upper()
        if tramitando:
            params["tramitando"] = tramitando

        logger.info("Coletando processos no Senado (/processo) | params=%s", params)
        payload = self._get_json("/processo", params=params)

        sufixo_sigla = f"_{sigla.upper()}" if sigla else ""
        dest_path = (
            self.bronze_dir
            / f"processos{sufixo_sigla}_{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        )
        dest_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

        qtd = self._contar_itens(payload)
        logger.info("Salvos %d processos do Senado em %s", qtd, dest_path)
        return ResultadoColetaSenado(
            recurso="processo",
            quantidade_registros=qtd,
            caminho_arquivo=str(dest_path),
            avisos_depreciacao=list(self._deprecation_warnings),
        )

    def coletar_detalhe_processo(self, codigo_processo: int | str) -> dict[str, Any]:
        """Coleta detalhes completos de um processo legislativo via /processo/{id}."""
        payload = self._get_json(f"/processo/{codigo_processo}")
        dest_path = self.bronze_dir / f"processo_detalhe_{codigo_processo}.json"
        dest_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        return payload

    def coletar_votacoes(
        self,
        data_inicio: date,
        data_fim: date,
    ) -> ResultadoColetaSenado:
        """Coleta votações nominais via rota atual /votacao."""
        params = {
            "dataInicio": data_inicio.isoformat(),
            "dataFim": data_fim.isoformat(),
        }
        logger.info("Coletando votações no Senado (/votacao) | params=%s", params)
        payload = self._get_json("/votacao", params=params)

        dest_path = (
            self.bronze_dir
            / f"votacoes_{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        )
        dest_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

        qtd = self._contar_itens(payload)
        logger.info("Salvas %d votações do Senado em %s", qtd, dest_path)
        return ResultadoColetaSenado(
            recurso="votacao",
            quantidade_registros=qtd,
            caminho_arquivo=str(dest_path),
            avisos_depreciacao=list(self._deprecation_warnings),
        )

    def coletar_agenda_plenario(self, data_ref: date) -> ResultadoColetaSenado:
        """Coleta agenda diária do Plenário via /plenario/agenda/dia/{YYYYMMDD}."""
        data_fmt = data_ref.strftime("%Y%m%d")
        logger.info("Coletando agenda do Plenário (/plenario/agenda/dia/%s)", data_fmt)
        payload = self._get_json(f"/plenario/agenda/dia/{data_fmt}")

        dest_path = self.bronze_dir / f"agenda_plenario_{data_ref.isoformat()}.json"
        dest_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

        qtd = self._contar_itens(payload)
        logger.info("Agenda salva em %s", dest_path)
        return ResultadoColetaSenado(
            recurso="plenario_agenda_dia",
            quantidade_registros=qtd,
            caminho_arquivo=str(dest_path),
            avisos_depreciacao=list(self._deprecation_warnings),
        )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Coletor Senado Federal (Camada Bronze)")
    parser.add_argument(
        "--dias",
        type=int,
        default=15,
        help="Janela retroativa em dias para processos e votações",
    )
    parser.add_argument(
        "--sigla",
        type=str,
        default="PL",
        help="Sigla para filtrar processos (ex: PL, PEC, PLP). Use '' para todas.",
    )
    parser.add_argument(
        "--com-jitter-inicial",
        action="store_true",
        help="Aplica jitter inicial antes de iniciar a coleta (ideal para cron)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    if args.com_jitter_inicial:
        aplicar_jitter_agendamento(max_segundos=10.0)

    hoje = date.today()
    inicio = hoje - timedelta(days=args.dias)

    with SenadoCollector(max_rps=5.0) as collector:
        res_proc = collector.coletar_processos(
            data_inicio=inicio,
            data_fim=hoje,
            sigla=args.sigla or None,
        )
        res_vot = collector.coletar_votacoes(data_inicio=inicio, data_fim=hoje)
        res_agenda = collector.coletar_agenda_plenario(data_ref=hoje)

        print(
            json.dumps(
                [res_proc.model_dump(), res_vot.model_dump(), res_agenda.model_dump()],
                ensure_ascii=False,
                indent=2,
            )
        )