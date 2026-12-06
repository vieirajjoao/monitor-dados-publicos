"""Coletor de Diários Oficiais Municipais via API do Querido Diário (Camada Bronze).

Consome o endpoint público /gazettes da Open Knowledge Brasil filtrando por
código IBGE (7 dígitos), palavras-chave de interesse e período de publicação.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import httpx
import yaml
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.querido_diario")

QUERIDO_DIARIO_BASE_URL = "https://api.queridodiario.org.br"

class ResultadoColetaQueridoDiario(BaseModel):
    """Resumo estruturado de uma coleta municipal na camada Bronze."""

    territorios: list[str]
    termo_busca: str | None = None
    total_encontrado_api: int = Field(..., ge=0)
    registros_coletados: int = Field(..., ge=0)
    caminho_arquivo: str


def _slugify(texto: str) -> str:
    limpo = re.sub(r"[^a-zA-Z0-9]+", "_", texto.strip().lower()).strip("_")
    return limpo[:50] or "todos"


def carregar_keywords_yaml(caminho: Path | str) -> list[str]:
    """Extrai lista de palavras-chave de um arquivo config/keywords.yaml."""
    path = Path(caminho)
    if not path.exists():
        raise FileNotFoundError(f"Arquivo de keywords não encontrado: {path}")

    conteudo = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if isinstance(conteudo, list):
        return [str(item).strip() for item in conteudo if str(item).strip()]

    termos: list[str] = []
    if isinstance(conteudo, dict):
        # Suporta formatos como {"keywords": [...]} ou agrupados por tema
        for valor in conteudo.values():
            if isinstance(valor, list):
                termos.extend(str(v).strip() for v in valor if str(v).strip())
            elif isinstance(valor, dict):
                for sub in valor.values():
                    if isinstance(sub, list):
                        termos.extend(str(v).strip() for v in sub if str(v).strip())
    return list(dict.fromkeys(termos))


class QueridoDiarioCollector:
    """Cliente de ingestão para a API pública do Querido Diário."""

    def __init__(
        self,
        bronze_dir: Path | str = Path("data/bronze/querido_diario"),
        base_url: str = QUERIDO_DIARIO_BASE_URL,
        timeout: float = 30.0,
        max_retries: int = 3,
        delay_entre_requisicoes: float = 1.0,
    ) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.bronze_dir.mkdir(parents=True, exist_ok=True)
        self.max_retries = max_retries
        self.delay_entre_requisicoes = max(0.0, delay_entre_requisicoes)
        self._last_call = 0.0

        self._client = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "User-Agent": "monitor-dados-publicos/1.0",
            },
            follow_redirects=True,
        )

    def __enter__(self) -> QueridoDiarioCollector:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _aguardar_rate_limit(self) -> None:
        """Mantém taxa gentil (~60 req/min) conforme recomendação da OKBR."""
        elapsed = time.monotonic() - self._last_call
        if elapsed < self.delay_entre_requisicoes:
            time.sleep(self.delay_entre_requisicoes - elapsed)
        self._last_call = time.monotonic()

    def _get_json(self, path: str, params: list[tuple[str, Any]]) -> dict[str, Any]:
        """Executa GET com backoff exponencial para erros transitórios."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            self._aguardar_rate_limit()
            try:
                response = self._client.get(path, params=params)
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
                    path,
                    exc,
                    wait_seconds,
                )
                time.sleep(wait_seconds)
        raise RuntimeError(f"Falha ao consultar {path} após {self.max_retries} tentativas") from last_exc

    def coletar_diarios(
        self,
        territory_ids: list[str],
        data_inicio: date,
        data_fim: date,
        querystring: str | None = None,
        excerpt_size: int = 500,
        number_of_excerpts: int = 3,
        page_size: int = 50,
        max_paginas: int | None = None,
    ) -> ResultadoColetaQueridoDiario:
        """Busca publicações municipais paginadas e grava o JSON bruto na Bronze."""
        if not territory_ids:
            raise ValueError("Informe ao menos um código IBGE em territory_ids.")

        size = min(max(1, page_size), 100)
        offset = 0
        pagina = 0
        total_api = 0
        gazettes_acumulados: list[dict[str, Any]] = []

        while True:
            pagina += 1
            # Usa lista de tuplas para enviar múltiplos territory_ids corretamente
            params: list[tuple[str, Any]] = [("territory_ids", str(tid)) for tid in territory_ids]
            params.extend(
                [
                    ("published_since", data_inicio.isoformat()),
                    ("published_until", data_fim.isoformat()),
                    ("excerpt_size", excerpt_size),
                    ("number_of_excerpts", number_of_excerpts),
                    ("size", size),
                    ("offset", offset),
                    ("sort_by", "descending_date"),
                ]
            )
            if querystring:
                params.append(("querystring", querystring))

            payload = self._get_json("/gazettes", params=params)
            total_api = int(payload.get("total_gazettes", 0))
            lote = payload.get("gazettes") or []
            gazettes_acumulados.extend(lote)

            logger.info(
                "Querido Diário | termo=%r | página %d | +%d itens (%d/%d)",
                querystring or "*",
                pagina,
                len(lote),
                len(gazettes_acumulados),
                total_api,
            )

            if not lote or len(gazettes_acumulados) >= total_api:
                break
            if max_paginas is not None and pagina >= max_paginas:
                break

            offset += size

        territorios_slug = "_".join(sorted(set(territory_ids)))[:40]
        termo_slug = _slugify(querystring) if querystring else "geral"
        dest_path = (
            self.bronze_dir
            / f"diarios_{territorios_slug}_{termo_slug}_{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        )

        envelope = {
            "metadados_coleta": {
                "territory_ids": territory_ids,
                "querystring": querystring,
                "published_since": data_inicio.isoformat(),
                "published_until": data_fim.isoformat(),
                "total_gazettes": total_api,
                "coletados": len(gazettes_acumulados),
            },
            "gazettes": gazettes_acumulados,
        }
        dest_path.write_text(json.dumps(envelope, ensure_ascii=False, indent=2), encoding="utf-8")
        logger.info("Salvas %d publicações municipais em %s", len(gazettes_acumulados), dest_path)

        return ResultadoColetaQueridoDiario(
            territorios=territory_ids,
            termo_busca=querystring,
            total_encontrado_api=total_api,
            registros_coletados=len(gazettes_acumulados),
            caminho_arquivo=str(dest_path),
        )

    def coletar_por_keywords(
        self,
        territory_ids: list[str],
        keywords: list[str],
        data_inicio: date,
        data_fim: date,
        max_paginas_por_termo: int | None = None,
    ) -> list[ResultadoColetaQueridoDiario]:
        """Executa a coleta iterando sobre uma lista de palavras-chave."""
        resultados: list[ResultadoColetaQueridoDiario] = []
        for termo in keywords:
            resultados.append(
                self.coletar_diarios(
                    territory_ids=territory_ids,
                    data_inicio=data_inicio,
                    data_fim=data_fim,
                    querystring=termo,
                    max_paginas=max_paginas_por_termo,
                )
            )
        return resultados


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Coletor Querido Diário (Camada Bronze)")
    parser.add_argument(
        "--ibge",
        nargs="+",
        default=["3106200"],
        help="Um ou mais códigos IBGE de 7 dígitos (ex: 3106200 3170206)",
    )
    parser.add_argument(
        "--query",
        type=str,
        default="orçamento",
        help="Palavra-chave de busca nos diários oficiais",
    )
    parser.add_argument(
        "--keywords-file",
        type=str,
        default=None,
        help="Caminho opcional para config/keywords.yaml (substitui --query)",
    )
    parser.add_argument("--dias", type=int, default=30, help="Janela retroativa em dias")
    parser.add_argument("--max-paginas", type=int, default=1, help="Limite de páginas por consulta")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    hoje = date.today()
    inicio = hoje - timedelta(days=args.dias)

    with QueridoDiarioCollector() as collector:
        if args.keywords_file:
            termos = carregar_keywords_yaml(args.keywords_file)
            res = collector.coletar_por_keywords(
                territory_ids=args.ibge,
                keywords=termos,
                data_inicio=inicio,
                data_fim=hoje,
                max_paginas_por_termo=args.max_paginas,
            )
            print(json.dumps([r.model_dump() for r in res], ensure_ascii=False, indent=2))
        else:
            res_unico = collector.coletar_diarios(
                territory_ids=args.ibge,
                data_inicio=inicio,
                data_fim=hoje,
                querystring=args.query or None,
                max_paginas=args.max_paginas,
            )
            print(json.dumps(res_unico.model_dump(), ensure_ascii=False, indent=2))