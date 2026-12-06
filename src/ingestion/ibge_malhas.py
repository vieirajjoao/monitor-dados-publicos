"""Coletor de malhas geográficas (GeoJSON) e metadados (centroides) do IBGE.

Consome a API de Malhas Geográficas v3 do IBGE para baixar geometrias
simplificadas e metadados de centroides, além da API de Localidades v1 para
obter nomes e siglas oficiais. Os dados brutos são armazenados em cache na
camada Bronze (data/bronze/ibge/).
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path
from typing import Any, Literal

import httpx
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.ibge_malhas")

IBGE_MALHAS_BASE_URL = "https://servicodados.ibge.gov.br/api/v3/malhas"
IBGE_LOCALIDADES_BASE_URL = "https://servicodados.ibge.gov.br/api/v1/localidades"

NivelGeografico = Literal["paises", "regioes", "estados", "municipios"]
QualidadeMalha = Literal["minima", "intermediaria", "maxima"]


class LocalidadeBronze(BaseModel):
    """Registro validado pronto para enriquecimento e carga na dim_localidade."""

    codigo_ibge: str = Field(..., description="Código IBGE oficial (ex: 31, 3170206, BR)")
    nome: str = Field(..., description="Nome oficial da localidade")
    sigla_uf: str | None = Field(default=None, description="Sigla da UF quando aplicável")
    nivel_geografico: str = Field(..., description="Nível retornado pelos metadados do IBGE")
    latitude: float = Field(..., description="Latitude do centroide")
    longitude: float = Field(..., description="Longitude do centroide")
    area_km2: float | None = Field(default=None, description="Área territorial em km²")
    caminho_geojson: str | None = Field(
        default=None, description="Caminho relativo do GeoJSON na camada Bronze"
    )


class IBGEMalhasCollector:
    """Cliente de ingestão para a API de Malhas v3 e Localidades v1 do IBGE."""

    def __init__(
        self,
        bronze_dir: Path | str = Path("data/bronze/ibge"),
        qualidade: QualidadeMalha = "intermediaria",
        timeout: float = 30.0,
        max_retries: int = 3,
    ) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.geojson_dir = self.bronze_dir / "geojson"
        self.metadados_dir = self.bronze_dir / "metadados"
        self.qualidade = qualidade
        self.max_retries = max_retries

        self.geojson_dir.mkdir(parents=True, exist_ok=True)
        self.metadados_dir.mkdir(parents=True, exist_ok=True)

        self._client = httpx.Client(
            timeout=timeout,
            headers={"User-Agent": "monitor-dados-publicos/1.0"},
            follow_redirects=True,
        )

    def __enter__(self) -> IBGEMalhasCollector:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        """Executa GET com backoff exponencial para resiliência contra falhas transitórias."""
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                response = self._client.get(url, params=params)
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

    def fetch_malha_geojson(
        self,
        nivel: NivelGeografico,
        identificador: str,
        intrarregiao: str | None = None,
        force_refresh: bool = False,
    ) -> Path:
        """Baixa a malha em GeoJSON e salva em cache na camada Bronze."""
        sufixo_intra = f"_intra_{intrarregiao}" if intrarregiao else ""
        dest_path = self.geojson_dir / f"{nivel}_{identificador}{sufixo_intra}.geojson"

        if dest_path.exists() and not force_refresh:
            logger.info("Cache Bronze encontrado para malha: %s", dest_path)
            return dest_path

        url = f"{IBGE_MALHAS_BASE_URL}/{nivel}/{identificador}"
        params: dict[str, str] = {
            "formato": "application/vnd.geo+json",
            "qualidade": self.qualidade,
        }
        if intrarregiao:
            params["intrarregiao"] = intrarregiao

        logger.info("Baixando malha GeoJSON: %s (params=%s)", url, params)
        payload = self._get_json(url, params=params)

        dest_path.write_text(
            json.dumps(payload, ensure_ascii=False),
            encoding="utf-8",
        )
        logger.info("Malha salva em %s", dest_path)
        return dest_path

    def fetch_metadados(
        self,
        nivel: NivelGeografico,
        identificador: str,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        """Consulta /metadados da malha (centroide, área e região limítrofe) com cache Bronze."""
        dest_path = self.metadados_dir / f"{nivel}_{identificador}_metadados.json"

        if dest_path.exists() and not force_refresh:
            logger.info("Cache Bronze encontrado para metadados: %s", dest_path)
            return json.loads(dest_path.read_text(encoding="utf-8"))

        url = f"{IBGE_MALHAS_BASE_URL}/{nivel}/{identificador}/metadados"
        logger.info("Consultando metadados IBGE: %s", url)
        raw = self._get_json(url)

        # A API v3 retorna uma lista com um dicionário de metadados
        metadado = raw[0] if isinstance(raw, list) and raw else raw
        if not isinstance(metadado, dict):
            raise ValueError(f"Formato inesperado em {url}: {type(raw)}")

        dest_path.write_text(
            json.dumps(metadado, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return metadado

    def _parse_localidade(
        self,
        codigo_ibge: str,
        nome: str,
        sigla_uf: str | None,
        metadado: dict[str, Any],
        caminho_geojson: Path | None = None,
    ) -> LocalidadeBronze:
        centroide = metadado.get("centroide") or {}
        area_info = metadado.get("area") or {}
        area_raw = area_info.get("dimensao")

        return LocalidadeBronze(
            codigo_ibge=str(codigo_ibge),
            nome=nome,
            sigla_uf=sigla_uf,
            nivel_geografico=str(metadado.get("nivel-geografico", "desconhecido")),
            latitude=float(centroide["latitude"]),
            longitude=float(centroide["longitude"]),
            area_km2=float(area_raw) if area_raw is not None else None,
            caminho_geojson=str(caminho_geojson) if caminho_geojson else None,
        )

    def coletar_estado(
        self,
        uf_id_ou_sigla: str,
        baixar_municipios_intra: bool = False,
        force_refresh: bool = False,
    ) -> LocalidadeBronze:
        """Coleta dados oficiais, malha GeoJSON e centroide de uma UF."""
        info_uf = self._get_json(f"{IBGE_LOCALIDADES_BASE_URL}/estados/{uf_id_ou_sigla}")
        codigo = str(info_uf["id"])
        nome = str(info_uf["nome"])
        sigla = str(info_uf["sigla"])

        intrarregiao = "municipio" if baixar_municipios_intra else None
        geojson_path = self.fetch_malha_geojson(
            nivel="estados",
            identificador=codigo,
            intrarregiao=intrarregiao,
            force_refresh=force_refresh,
        )
        metadado = self.fetch_metadados(
            nivel="estados",
            identificador=codigo,
            force_refresh=force_refresh,
        )
        return self._parse_localidade(codigo, nome, sigla, metadado, geojson_path)

    def coletar_municipio(
        self,
        codigo_ibge: str,
        force_refresh: bool = False,
    ) -> LocalidadeBronze:
        """Coleta dados oficiais, malha GeoJSON e centroide de um município."""
        info_mun = self._get_json(f"{IBGE_LOCALIDADES_BASE_URL}/municipios/{codigo_ibge}")
        codigo = str(info_mun["id"])
        nome = str(info_mun["nome"])
        sigla_uf = (
            info_mun.get("microrregiao", {})
            .get("mesorregiao", {})
            .get("UF", {})
            .get("sigla")
        )

        geojson_path = self.fetch_malha_geojson(
            nivel="municipios",
            identificador=codigo,
            force_refresh=force_refresh,
        )
        metadado = self.fetch_metadados(
            nivel="municipios",
            identificador=codigo,
            force_refresh=force_refresh,
        )
        return self._parse_localidade(codigo, nome, sigla_uf, metadado, geojson_path)

    def coletar_todas_ufs(self, force_refresh: bool = False) -> list[LocalidadeBronze]:
        """Coleta a malha nacional por UF + metadados de todas as 27 UFs."""
        self.fetch_malha_geojson(
            nivel="paises",
            identificador="BR",
            intrarregiao="UF",
            force_refresh=force_refresh,
        )
        ufs = self._get_json(f"{IBGE_LOCALIDADES_BASE_URL}/estados")
        resultados: list[LocalidadeBronze] = []

        for uf in ufs:
            codigo = str(uf["id"])
            metadado = self.fetch_metadados(
                nivel="estados",
                identificador=codigo,
                force_refresh=force_refresh,
            )
            resultados.append(
                self._parse_localidade(
                    codigo_ibge=codigo,
                    nome=str(uf["nome"]),
                    sigla_uf=str(uf["sigla"]),
                    metadado=metadado,
                    caminho_geojson=self.geojson_dir / "paises_BR_intra_UF.geojson",
                )
            )

        out_index = self.bronze_dir / "ufs_catalogo.json"
        out_index.write_text(
            json.dumps([r.model_dump() for r in resultados], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        logger.info("Catálogo de %d UFs salvo em %s", len(resultados), out_index)
        return resultados


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Coletor IBGE Malhas v3 (Camada Bronze)")
    parser.add_argument("--uf", type=str, help="Sigla ou código IBGE de um estado (ex: MG ou 31)")
    parser.add_argument("--municipio", type=str, help="Código IBGE de 7 dígitos (ex: 3170206)")
    parser.add_argument(
        "--todas-ufs",
        action="store_true",
        help="Baixa a malha nacional com UFs e os metadados de todas as 27 UFs",
    )
    parser.add_argument("--force", action="store_true", help="Ignora cache Bronze existente")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    with IBGEMalhasCollector() as collector:
        if args.uf:
            loc = collector.coletar_estado(args.uf, force_refresh=args.force)
            print(json.dumps(loc.model_dump(), ensure_ascii=False, indent=2))
        elif args.municipio:
            loc = collector.coletar_municipio(args.municipio, force_refresh=args.force)
            print(json.dumps(loc.model_dump(), ensure_ascii=False, indent=2))
        elif args.todas_ufs:
            locs = collector.coletar_todas_ufs(force_refresh=args.force)
            print(f"Total de UFs coletadas: {len(locs)}")
        else:
            # Teste rápido padrão: MG + Uberlândia (3170206)
            uf_loc = collector.coletar_estado("MG", force_refresh=args.force)
            mun_loc = collector.coletar_municipio("3170206", force_refresh=args.force)
            print(json.dumps([uf_loc.model_dump(), mun_loc.model_dump()], ensure_ascii=False, indent=2))