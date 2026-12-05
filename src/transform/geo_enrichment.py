"""Enriquecimento geoespacial com GeoPandas e agregação regional no DuckDB.

Lê as malhas GeoJSON da camada Bronze (IBGE v3), completa nomes oficiais de
municípios na dim_localidade, detecta menções regionais em atos/votações
federais, cria a view analítica vw_resumo_regional no DuckDB e exporta as
camadas geográficas prontas para o mapa:
  - data/silver/malhas_enriquecidas.parquet (GeoParquet)
  - data/gold/mapa_regionalizado.geojson (GeoJSON)
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from pathlib import Path
from typing import Any

import duckdb
import geopandas as gpd
import httpx
import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform.geo_enrichment")

IBGE_LOCALIDADES_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"

# Mapa (codigo_ibge_uf -> (nome_uf, sigla_uf))
UFS_IBGE: dict[str, tuple[str, str]] = {
    "11": ("Rondônia", "RO"),
    "12": ("Acre", "AC"),
    "13": ("Amazonas", "AM"),
    "14": ("Roraima", "RR"),
    "15": ("Pará", "PA"),
    "16": ("Amapá", "AP"),
    "17": ("Tocantins", "TO"),
    "21": ("Maranhão", "MA"),
    "22": ("Piauí", "PI"),
    "23": ("Ceará", "CE"),
    "24": ("Rio Grande do Norte", "RN"),
    "25": ("Paraíba", "PB"),
    "26": ("Pernambuco", "PE"),
    "27": ("Alagoas", "AL"),
    "28": ("Sergipe", "SE"),
    "29": ("Bahia", "BA"),
    "31": ("Minas Gerais", "MG"),
    "32": ("Espírito Santo", "ES"),
    "33": ("Rio de Janeiro", "RJ"),
    "35": ("São Paulo", "SP"),
    "41": ("Paraná", "PR"),
    "42": ("Santa Catarina", "SC"),
    "43": ("Rio Grande do Sul", "RS"),
    "50": ("Mato Grosso do Sul", "MS"),
    "51": ("Mato Grosso", "MT"),
    "52": ("Goiás", "GO"),
    "53": ("Distrito Federal", "DF"),
}

SIGLA_PARA_IBGE: dict[str, str] = {sigla: cod for cod, (_, sigla) in UFS_IBGE.items()}

# Padrões para identificar menções a UFs em textos legislativos (ex: "(PT-MG)", "Juiz de Fora/MG", "Minas Gerais")
_RE_SIGLA_DELIMITADA = re.compile(
    r"(?:[-/(\s])(" + "|".join(SIGLA_PARA_IBGE.keys()) + r")(?=[)\s.,;:]|$)"
)
_PADROES_NOME_UF: list[tuple[str, re.Pattern[str]]] = [
    (cod, re.compile(rf"\b{re.escape(nome)}\b", re.IGNORECASE))
    for cod, (nome, _) in UFS_IBGE.items()
]


def detectar_ufs_no_texto(texto: str) -> list[str]:
    """Retorna códigos IBGE de UFs mencionadas explicitamente em um texto."""
    if not texto:
        return []
    encontrados: set[str] = set()

    for match in _RE_SIGLA_DELIMITADA.finditer(texto):
        sigla = match.group(1)
        if sigla in SIGLA_PARA_IBGE:
            encontrados.add(SIGLA_PARA_IBGE[sigla])

    for cod, padrao in _PADROES_NOME_UF:
        if padrao.search(texto):
            encontrados.add(cod)

    return sorted(encontrados)


class GeoEnricher:
    """Enriquece o DuckDB e consolida malhas GeoJSON com métricas legislativas."""

    def __init__(
        self,
        bronze_ibge_dir: Path | str = Path("data/bronze/ibge"),
        silver_dir: Path | str = Path("data/silver"),
        gold_dir: Path | str = Path("data/gold"),
        gold_db_path: Path | str = Path("data/gold/monitor.duckdb"),
    ) -> None:
        self.geojson_dir = Path(bronze_ibge_dir) / "geojson"
        self.silver_dir = Path(silver_dir)
        self.gold_dir = Path(gold_dir)
        self.gold_db_path = Path(gold_db_path)

        self.silver_dir.mkdir(parents=True, exist_ok=True)
        self.gold_dir.mkdir(parents=True, exist_ok=True)

    def resolver_nomes_municipios(self, con: duckdb.DuckDBPyConnection) -> int:
        """Completa nomes oficiais de municípios que ainda usam o fallback 'Município <id>'."""
        pendentes = con.execute(
            """
            SELECT codigo_ibge
            FROM dim_localidade
            WHERE LENGTH(codigo_ibge) = 7
              AND nome LIKE 'Município %'
            """
        ).fetchall()

        if not pendentes:
            return 0

        atualizados = 0
        with httpx.Client(timeout=15.0, headers={"User-Agent": "monitor-dados-publicos/1.0"}) as client:
            for (cod_ibge,) in pendentes:
                try:
                    resp = client.get(f"{IBGE_LOCALIDADES_URL}/{cod_ibge}")
                    resp.raise_for_status()
                    dados = resp.json()
                    nome = str(dados.get("nome") or "").strip()
                    sigla_uf = (
                        dados.get("microrregiao", {})
                        .get("mesorregiao", {})
                        .get("UF", {})
                        .get("sigla")
                    )
                    if nome:
                        con.execute(
                            """
                            UPDATE dim_localidade
                            SET nome = ?, sigla_uf = COALESCE(?, sigla_uf)
                            WHERE codigo_ibge = ?
                            """,
                            [nome, sigla_uf, cod_ibge],
                        )
                        atualizados += 1
                        logger.info("Nome resolvido via IBGE: %s -> %s (%s)", cod_ibge, nome, sigla_uf)
                except Exception as exc:
                    logger.warning("Não foi possível resolver nome do município %s (%s).", cod_ibge, exc)

        if atualizados > 0:
            parquet_path = self.silver_dir / "dim_localidade.parquet"
            con.execute(f"COPY dim_localidade TO '{parquet_path.as_posix()}' (FORMAT PARQUET)")
        return atualizados

    def construir_mencoes_geograficas(self, con: duckdb.DuckDBPyConnection) -> int:
        """Detecta menções a UFs em atos e votações e cria a tabela fato_mencao_geografica."""
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS fato_mencao_geografica (
                entidade_tipo VARCHAR,
                entidade_id VARCHAR,
                codigo_ibge VARCHAR,
                origem_vinculo VARCHAR,
                PRIMARY KEY (entidade_tipo, entidade_id, codigo_ibge)
            );
            DELETE FROM fato_mencao_geografica;
            """
        )

        vinculos: set[tuple[str, str, str, str]] = set()

        # 1. Atos legislativos (vínculo direto + menções textuais na ementa)
        atos = con.execute(
            "SELECT ato_id, codigo_ibge, ementa FROM fato_ato_legislativo"
        ).fetchall()
        for ato_id, cod_ibge, ementa in atos:
            if cod_ibge:
                vinculos.add(("ATO", ato_id, cod_ibge, "DIRETO"))
            for uf_cod in detectar_ufs_no_texto(ementa or ""):
                if uf_cod != cod_ibge:
                    vinculos.add(("ATO", ato_id, uf_cod, "MENCAO_TEXTUAL"))

        # 2. Votações (vínculo direto + menções textuais na descrição)
        votacoes = con.execute(
            "SELECT votacao_id, codigo_ibge, descricao FROM fato_votacao"
        ).fetchall()
        for vot_id, cod_ibge, descricao in votacoes:
            if cod_ibge:
                vinculos.add(("VOTACAO", vot_id, cod_ibge, "DIRETO"))
            for uf_cod in detectar_ufs_no_texto(descricao or ""):
                if uf_cod != cod_ibge:
                    vinculos.add(("VOTACAO", vot_id, uf_cod, "MENCAO_TEXTUAL"))

        if vinculos:
            con.executemany(
                """
                INSERT INTO fato_mencao_geografica
                    (entidade_tipo, entidade_id, codigo_ibge, origem_vinculo)
                VALUES (?, ?, ?, ?)
                """,
                list(vinculos),
            )

        # Cria view agregada por localidade para consumo analítico e do mapa
        con.execute(
            """
            CREATE OR REPLACE VIEW vw_resumo_regional AS
            WITH atos_agg AS (
                SELECT
                    codigo_ibge,
                    COUNT(DISTINCT entidade_id) FILTER (WHERE origem_vinculo = 'DIRETO') AS atos_diretos,
                    COUNT(DISTINCT entidade_id) FILTER (WHERE origem_vinculo = 'MENCAO_TEXTUAL') AS atos_mencionados
                FROM fato_mencao_geografica
                WHERE entidade_tipo = 'ATO'
                GROUP BY codigo_ibge
            ),
            vot_agg AS (
                SELECT
                    codigo_ibge,
                    COUNT(DISTINCT entidade_id) FILTER (WHERE origem_vinculo = 'DIRETO') AS votacoes_diretas,
                    COUNT(DISTINCT entidade_id) FILTER (WHERE origem_vinculo = 'MENCAO_TEXTUAL') AS votacoes_mencionadas
                FROM fato_mencao_geografica
                WHERE entidade_tipo = 'VOTACAO'
                GROUP BY codigo_ibge
            ),
            alertas_agg AS (
                SELECT
                    codigo_ibge,
                    COUNT(*) AS total_alertas
                FROM fato_alerta
                GROUP BY codigo_ibge
            )
            SELECT
                l.codigo_ibge,
                l.nome,
                l.sigla_uf,
                l.nivel_geografico,
                l.latitude,
                l.longitude,
                l.area_km2,
                COALESCE(a.atos_diretos, 0)::INTEGER AS atos_diretos,
                COALESCE(a.atos_mencionados, 0)::INTEGER AS atos_mencionados,
                COALESCE(v.votacoes_diretas, 0)::INTEGER AS votacoes_diretas,
                COALESCE(v.votacoes_mencionadas, 0)::INTEGER AS votacoes_mencionadas,
                COALESCE(al.total_alertas, 0)::INTEGER AS total_alertas,
                (
                    COALESCE(a.atos_diretos, 0)
                    + COALESCE(a.atos_mencionados, 0)
                    + COALESCE(v.votacoes_diretas, 0)
                    + COALESCE(v.votacoes_mencionadas, 0)
                )::INTEGER AS total_ocorrencias
            FROM dim_localidade l
            LEFT JOIN atos_agg a ON a.codigo_ibge = l.codigo_ibge
            LEFT JOIN vot_agg v ON v.codigo_ibge = l.codigo_ibge
            LEFT JOIN alertas_agg al ON al.codigo_ibge = l.codigo_ibge;
            """
        )

        parquet_path = self.silver_dir / "fato_mencao_geografica.parquet"
        con.execute(f"COPY fato_mencao_geografica TO '{parquet_path.as_posix()}' (FORMAT PARQUET)")
        return len(vinculos)

    def carregar_malhas_bronze(self) -> gpd.GeoDataFrame:
        """Lê e unifica todas as malhas GeoJSON da Bronze em um GeoDataFrame EPSG:4326."""
        if not self.geojson_dir.exists():
            raise FileNotFoundError(f"Diretório de malhas GeoJSON não encontrado: {self.geojson_dir}")

        arquivos = sorted(self.geojson_dir.glob("*.geojson"))
        if not arquivos:
            raise FileNotFoundError(f"Nenhum arquivo .geojson encontrado em {self.geojson_dir}")

        frames: list[gpd.GeoDataFrame] = []
        for path in arquivos:
            try:
                gdf = gpd.read_file(path)
            except Exception as exc:
                logger.warning("Falha ao ler GeoJSON %s: %s", path, exc)
                continue

            if "codarea" in gdf.columns:
                gdf["codigo_ibge"] = gdf["codarea"].astype(str).str.strip()
            elif "id" in gdf.columns:
                gdf["codigo_ibge"] = gdf["id"].astype(str).str.strip()
            else:
                logger.warning("GeoJSON %s sem coluna 'codarea' ou 'id'; ignorado.", path)
                continue

            if gdf.crs is None:
                gdf = gdf.set_crs(epsg=4326)
            else:
                gdf = gdf.to_crs(epsg=4326)

            gdf["arquivo_malha"] = path.name
            frames.append(gdf[["codigo_ibge", "arquivo_malha", "geometry"]])

        if not frames:
            raise RuntimeError("Nenhuma malha GeoJSON válida pôde ser carregada.")

        unificado = gpd.GeoDataFrame(pd.concat(frames, ignore_index=True), crs="EPSG:4326")
        unificado = unificado.drop_duplicates(subset=["codigo_ibge"], keep="first").reset_index(drop=True)
        return unificado

    def executar(self, resolver_nomes: bool = True) -> dict[str, Any]:
        """Executa o enriquecimento completo e exporta GeoParquet + GeoJSON."""
        with duckdb.connect(str(self.gold_db_path)) as con:
            nomes_resolvidos = self.resolver_nomes_municipios(con) if resolver_nomes else 0
            total_vinculos = self.construir_mencoes_geograficas(con)
            resumo_df = con.execute("SELECT * FROM vw_resumo_regional").df()

        malhas_gdf = self.carregar_malhas_bronze()
        enriquecido = malhas_gdf.merge(resumo_df, on="codigo_ibge", how="left")

        # Preenche colunas numéricas ausentes caso exista malha sem registro correspondente na dimensão
        for col in (
            "atos_diretos",
            "atos_mencionados",
            "votacoes_diretas",
            "votacoes_mencionadas",
            "total_alertas",
            "total_ocorrencias",
        ):
            if col in enriquecido.columns:
                enriquecido[col] = enriquecido[col].fillna(0).astype(int)

        geoparquet_path = self.silver_dir / "malhas_enriquecidas.parquet"
        geojson_out_path = self.gold_dir / "mapa_regionalizado.geojson"

        enriquecido.to_parquet(geoparquet_path, index=False)
        enriquecido.to_file(geojson_out_path, driver="GeoJSON")

        resultado = {
            "nomes_municipios_resolvidos": nomes_resolvidos,
            "vinculos_geograficos": total_vinculos,
            "feicoes_geograficas": int(len(enriquecido)),
            "geoparquet_silver": str(geoparquet_path),
            "geojson_gold": str(geojson_out_path),
        }
        logger.info("Enriquecimento geoespacial concluído: %s", resultado)
        return resultado


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Enriquecimento Geoespacial (GeoPandas + DuckDB)")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Não consulta a API de Localidades do IBGE para resolver nomes de municípios",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    enricher = GeoEnricher()
    res = enricher.executar(resolver_nomes=not args.offline)
    print(json.dumps(res, ensure_ascii=False, indent=2))