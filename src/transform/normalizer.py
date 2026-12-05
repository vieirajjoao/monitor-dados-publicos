"""Normalizador Bronze -> Silver (Parquet) -> Gold (DuckDB).

Lê os dados brutos coletados na camada Bronze (IBGE, Câmara, Senado,
Querido Diário e coletores estaduais), aplica limpeza, deduplicação e
padronização para o esquema canônico:
  - dim_localidade
  - fato_ato_legislativo
  - fato_votacao
  - fato_alerta

Persiste o banco analítico em data/gold/monitor.duckdb e exporta as tabelas
normalizadas em Parquet para data/silver/.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform.normalizer")

UFS_REFERENCIA: dict[str, tuple[str, str]] = {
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

_RE_SIM = re.compile(r"Sim:\s*(\d+)", re.IGNORECASE)
_RE_NAO = re.compile(r"N[ãa]o:\s*(\d+)", re.IGNORECASE)
_RE_ABST = re.compile(r"Absten[çc][ãa]o:\s*(\d+)", re.IGNORECASE)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _safe_load_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning("Ignorando JSON inválido %s: %s", path, exc)
        return None


def _extrair_lista_registros(payload: Any, chaves_preferidas: tuple[str, ...] = ("dados", "gazettes")) -> list[dict[str, Any]]:
    """Normaliza payloads que podem ser lista pura ou objeto com envelope."""
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for chave in chaves_preferidas:
            if isinstance(payload.get(chave), list):
                return [item for item in payload[chave] if isinstance(item, dict)]
        # Fallback para envelopes aninhados (ex: Senado)
        for valor in payload.values():
            if isinstance(valor, list):
                return [item for item in valor if isinstance(item, dict)]
    return []


def _parse_placar_descricao(descricao: str) -> tuple[int | None, int | None, int | None]:
    """Extrai votos Sim/Não/Abstenção do texto quando a API incremental omite os campos."""
    if not descricao:
        return None, None, None
    m_sim = _RE_SIM.search(descricao)
    m_nao = _RE_NAO.search(descricao)
    m_abst = _RE_ABST.search(descricao)
    return (
        int(m_sim.group(1)) if m_sim else None,
        int(m_nao.group(1)) if m_nao else None,
        int(m_abst.group(1)) if m_abst else None,
    )


def _normalizar_resultado_camara(aprovacao: Any, descricao: str) -> str:
    if aprovacao == 1:
        return "APROVADO"
    if aprovacao == 0:
        return "REJEITADO"
    desc_low = (descricao or "").lower()
    if "mantido o texto" in desc_low:
        return "MANTIDO"
    if "suprimido o texto" in desc_low:
        return "SUPRIMIDO"
    return "INDETERMINADO"


class DataNormalizer:
    """Orquestra a transformação Bronze -> Silver (Parquet) -> Gold (DuckDB)."""

    def __init__(
        self,
        bronze_dir: Path | str = Path("data/bronze"),
        silver_dir: Path | str = Path("data/silver"),
        gold_db_path: Path | str = Path("data/gold/monitor.duckdb"),
    ) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.silver_dir = Path(silver_dir)
        self.gold_db_path = Path(gold_db_path)

        self.silver_dir.mkdir(parents=True, exist_ok=True)
        self.gold_db_path.parent.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # 1. dim_localidade (IBGE)
    # ------------------------------------------------------------------

    def _carregar_localidades(self) -> list[dict[str, Any]]:
        agora = _utc_now_iso()
        localidades: dict[str, dict[str, Any]] = {
            # Registro canônico nacional para atos/votações federais
            "BR": {
                "codigo_ibge": "BR",
                "nome": "Brasil",
                "sigla_uf": "BR",
                "nivel_geografico": "País",
                "latitude": -15.7939,
                "longitude": -47.8828,
                "area_km2": 8510417.771,
                "caminho_geojson": None,
                "atualizado_em": agora,
            }
        }

        ibge_dir = self.bronze_dir / "ibge"
        geojson_dir = ibge_dir / "geojson"

        # 1. Catálogo de UFs (se coletado via --todas-ufs)
        catalogo_path = ibge_dir / "ufs_catalogo.json"
        if catalogo_path.exists():
            itens = _safe_load_json(catalogo_path) or []
            for item in itens:
                cod = str(item.get("codigo_ibge", "")).strip()
                if not cod:
                    continue
                localidades[cod] = {
                    "codigo_ibge": cod,
                    "nome": str(item.get("nome") or cod),
                    "sigla_uf": item.get("sigla_uf"),
                    "nivel_geografico": str(item.get("nivel_geografico") or "Unidade da Federação"),
                    "latitude": float(item["latitude"]),
                    "longitude": float(item["longitude"]),
                    "area_km2": float(item["area_km2"]) if item.get("area_km2") is not None else None,
                    "caminho_geojson": item.get("caminho_geojson"),
                    "atualizado_em": agora,
                }

        # 2. Arquivos individuais de metadados (/metadados)
        metadados_dir = ibge_dir / "metadados"
        if metadados_dir.exists():
            for path in sorted(metadados_dir.glob("*_metadados.json")):
                meta = _safe_load_json(path)
                if not isinstance(meta, dict):
                    continue
                cod = str(meta.get("id", "")).strip()
                centroide = meta.get("centroide") or {}
                if not cod or "latitude" not in centroide or "longitude" not in centroide:
                    continue

                area_raw = (meta.get("area") or {}).get("dimensao")
                area_km2 = float(area_raw) if area_raw is not None else None

                # Tenta associar GeoJSON correspondente na Bronze
                geojson_match = next(geojson_dir.glob(f"*_{cod}*.geojson"), None) if geojson_dir.exists() else None

                existente = localidades.get(cod)
                uf_ref = UFS_REFERENCIA.get(cod[:2])
                if existente:
                    nome = existente["nome"]
                    sigla_uf = existente["sigla_uf"]
                elif len(cod) == 2 and cod in UFS_REFERENCIA:
                    nome, sigla_uf = UFS_REFERENCIA[cod]
                else:
                    nome = f"Município {cod}" if len(cod) == 7 else f"Localidade {cod}"
                    sigla_uf = uf_ref[1] if uf_ref else None

                localidades[cod] = {
                    "codigo_ibge": cod,
                    "nome": nome,
                    "sigla_uf": sigla_uf,
                    "nivel_geografico": str(meta.get("nivel-geografico") or "desconhecido"),
                    "latitude": float(centroide["latitude"]),
                    "longitude": float(centroide["longitude"]),
                    "area_km2": area_km2,
                    "caminho_geojson": str(geojson_match) if geojson_match else (existente["caminho_geojson"] if existente else None),
                    "atualizado_em": agora,
                }

        return list(localidades.values())

    # ------------------------------------------------------------------
    # 2. fato_ato_legislativo (Câmara + Senado + Querido Diário + Estaduais)
    # ------------------------------------------------------------------

    def _carregar_atos(self) -> list[dict[str, Any]]:
        agora = _utc_now_iso()
        atos: dict[str, dict[str, Any]] = {}

        # A. Câmara dos Deputados (estáticos + incrementais)
        camara_files = list((self.bronze_dir / "camara").rglob("proposicoes*.json")) if (self.bronze_dir / "camara").exists() else []
        for path in sorted(camara_files):
            if any(x in path.name for x in ("Temas", "Autores")):
                continue
            payload = _safe_load_json(path)
            for item in _extrair_lista_registros(payload):
                id_origem = str(item.get("id", "")).strip()
                if not id_origem:
                    continue
                ato_id = f"CAMARA:{id_origem}"
                status_prop = item.get("statusProposicao") or {}
                data_pub = (item.get("dataApresentacao") or "")[:10] or None
                atos[ato_id] = {
                    "ato_id": ato_id,
                    "id_origem": id_origem,
                    "codigo_ibge": "BR",
                    "esfera": "FEDERAL",
                    "fonte": "CAMARA",
                    "casa_legislativa": "Câmara dos Deputados",
                    "tipo_ato": str(item.get("siglaTipo") or "DESCONHECIDO"),
                    "numero": str(item.get("numero")) if item.get("numero") is not None else None,
                    "ano": int(item["ano"]) if str(item.get("ano", "")).isdigit() else None,
                    "data_publicacao": data_pub,
                    "ementa": str(item.get("ementa") or "").strip(),
                    "situacao": status_prop.get("descricaoSituacao"),
                    "url_origem": item.get("uri") or item.get("urlInteiroTeor"),
                    "atualizado_em": agora,
                }

        # B. Senado Federal (/processo)
        senado_dir = self.bronze_dir / "senado"
        if senado_dir.exists():
            for path in sorted(senado_dir.glob("processos*.json")):
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    id_origem = str(item.get("id") or item.get("codigoMateria") or "").strip()
                    if not id_origem:
                        continue
                    ato_id = f"SENADO:{id_origem}"
                    ident = str(item.get("identificacao") or "")
                    partes = ident.split()
                    tipo_ato = partes[0] if partes else str(item.get("sigla") or "PROCESSO")
                    numero = None
                    ano = None
                    if len(partes) > 1 and "/" in partes[1]:
                        num_str, ano_str = partes[1].split("/", 1)
                        numero = num_str
                        ano = int(ano_str) if ano_str.isdigit() else None

                    data_pub = (item.get("dataApresentacao") or item.get("data") or "")[:10] or None
                    atos[ato_id] = {
                        "ato_id": ato_id,
                        "id_origem": id_origem,
                        "codigo_ibge": "BR",
                        "esfera": "FEDERAL",
                        "fonte": "SENADO",
                        "casa_legislativa": "Senado Federal",
                        "tipo_ato": tipo_ato,
                        "numero": numero,
                        "ano": ano,
                        "data_publicacao": data_pub,
                        "ementa": str(item.get("ementa") or "").strip(),
                        "situacao": item.get("tramitando") or item.get("situacao"),
                        "url_origem": item.get("urlDocumento") or f"https://www25.senado.leg.br/web/atividade/materias/-/materia/{id_origem}",
                        "atualizado_em": agora,
                    }

        # C. Querido Diário (Municipal)
        qd_dir = self.bronze_dir / "querido_diario"
        if qd_dir.exists():
            for path in sorted(qd_dir.glob("diarios_*.json")):
                payload = _safe_load_json(path)
                for idx, item in enumerate(_extrair_lista_registros(payload, chaves_preferidas=("gazettes",))):
                    cod_ibge = str(item.get("territory_id") or "").strip()
                    data_pub = (item.get("date") or "")[:10] or None
                    edicao = str(item.get("edition") or idx)
                    id_origem = f"{cod_ibge}:{data_pub}:{edicao}"
                    ato_id = f"QUERIDO_DIARIO:{id_origem}"
                    excerpts = item.get("excerpts") or []
                    ementa = " | ".join(str(e).strip() for e in excerpts if e) if isinstance(excerpts, list) else str(excerpts)

                    atos[ato_id] = {
                        "ato_id": ato_id,
                        "id_origem": id_origem,
                        "codigo_ibge": cod_ibge or "BR",
                        "esfera": "MUNICIPAL",
                        "fonte": "QUERIDO_DIARIO",
                        "casa_legislativa": f"Diário Oficial - {item.get('territory_name', cod_ibge)}",
                        "tipo_ato": "DIARIO_OFICIAL",
                        "numero": str(item.get("edition")) if item.get("edition") else None,
                        "ano": int(data_pub[:4]) if data_pub and data_pub[:4].isdigit() else None,
                        "data_publicacao": data_pub,
                        "ementa": ementa[:2000],
                        "situacao": "PUBLICADO",
                        "url_origem": item.get("url") or item.get("txt_url"),
                        "atualizado_em": agora,
                    }

        # D. Coletores Estaduais (BaseStateCollector)
        est_dir = self.bronze_dir / "estaduais"
        if est_dir.exists():
            for path in sorted(est_dir.rglob("atos_*.json")):
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    id_origem = str(item.get("id_origem") or "").strip()
                    casa = str(item.get("casa_legislativa") or "ALE")
                    if not id_origem:
                        continue
                    ato_id = f"{casa}:{id_origem}"
                    atos[ato_id] = {
                        "ato_id": ato_id,
                        "id_origem": id_origem,
                        "codigo_ibge": str(item.get("codigo_ibge_uf") or "BR"),
                        "esfera": "ESTADUAL",
                        "fonte": casa,
                        "casa_legislativa": casa,
                        "tipo_ato": str(item.get("tipo_ato") or "ATO"),
                        "numero": str(item["numero"]) if item.get("numero") is not None else None,
                        "ano": int(item["ano"]) if item.get("ano") is not None else None,
                        "data_publicacao": (item.get("data_apresentacao") or "")[:10] or None,
                        "ementa": str(item.get("ementa") or "").strip(),
                        "situacao": item.get("situacao"),
                        "url_origem": item.get("url_origem"),
                        "atualizado_em": agora,
                    }

        return list(atos.values())

    # ------------------------------------------------------------------
    # 3. fato_votacao (Câmara + Senado + Estaduais)
    # ------------------------------------------------------------------

    def _carregar_votacoes(self) -> list[dict[str, Any]]:
        agora = _utc_now_iso()
        votacoes: dict[str, dict[str, Any]] = {}

        # A. Câmara dos Deputados (estáticos primeiro, incrementais depois com merge inteligente)
        camara_dir = self.bronze_dir / "camara"
        if camara_dir.exists():
            arquivos_camara = sorted(
                camara_dir.rglob("votacoes*.json"),
                key=lambda p: ("incremental" in p.parts, p.name),
            )
            for path in arquivos_camara:
                if any(x in path.name for x in ("Proposicoes", "Orientacoes", "detalhe")):
                    continue
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    raw_id = str(item.get("id") or "").strip()
                    if not raw_id:
                        continue
                    votacao_id = f"CAMARA:{raw_id}"
                    descricao = str(item.get("descricao") or "").strip()

                    # Extrai placar explícito (arquivo estático) ou via regex na descrição (incremental)
                    v_sim = item.get("votosSim")
                    v_nao = item.get("votosNao")
                    v_outros = item.get("votosOutros")
                    if v_sim is None and v_nao is None:
                        v_sim, v_nao, v_outros = _parse_placar_descricao(descricao)

                    # Preserva placar mais rico se já carregado do estático
                    anterior = votacoes.get(votacao_id)
                    if anterior:
                        if v_sim is None:
                            v_sim = anterior["votos_sim"]
                        if v_nao is None:
                            v_nao = anterior["votos_nao"]
                        if v_outros is None:
                            v_outros = anterior["votos_outros"]

                    # Identifica proposição relacionada (objeto explícito, última apresentação ou prefixo do ID)
                    prop_id = None
                    uri_prop = item.get("uriProposicaoObjeto") or (item.get("ultimaApresentacaoProposicao") or {}).get("uriProposicao")
                    if uri_prop and "/" in str(uri_prop):
                        prop_id = f"CAMARA:{str(uri_prop).rstrip('/').split('/')[-1]}"
                    elif "-" in raw_id:
                        prop_id = f"CAMARA:{raw_id.split('-', 1)[0]}"

                    aprovacao = item.get("aprovacao")
                    votacoes[votacao_id] = {
                        "votacao_id": votacao_id,
                        "ato_id": prop_id,
                        "codigo_ibge": "BR",
                        "esfera": "FEDERAL",
                        "fonte": "CAMARA",
                        "orgao": str(item.get("siglaOrgao") or ""),
                        "data_votacao": (item.get("data") or "")[:10] or None,
                        "data_hora_registro": item.get("dataHoraRegistro") or None,
                        "descricao": descricao,
                        "aprovacao": int(aprovacao) if aprovacao in (0, 1) else None,
                        "resultado": _normalizar_resultado_camara(aprovacao, descricao),
                        "votos_sim": int(v_sim) if v_sim is not None else None,
                        "votos_nao": int(v_nao) if v_nao is not None else None,
                        "votos_outros": int(v_outros) if v_outros is not None else None,
                        "url_origem": item.get("uri"),
                        "atualizado_em": agora,
                    }

        # B. Senado Federal (/votacao)
        senado_dir = self.bronze_dir / "senado"
        if senado_dir.exists():
            for path in sorted(senado_dir.glob("votacoes_*.json")):
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    raw_id = str(item.get("codigoSessaoVotacao") or item.get("sequencial") or "").strip()
                    if not raw_id:
                        continue
                    votacao_id = f"SENADO:{raw_id}"
                    cod_mat = item.get("codigoMateria") or item.get("idProcesso")
                    resultado = str(item.get("resultadoVotacao") or item.get("resultado") or "INDETERMINADO").upper()
                    aprovacao = 1 if resultado.startswith("A") else (0 if resultado.startswith("R") else None)

                    votacoes[votacao_id] = {
                        "votacao_id": votacao_id,
                        "ato_id": f"SENADO:{cod_mat}" if cod_mat else None,
                        "codigo_ibge": "BR",
                        "esfera": "FEDERAL",
                        "fonte": "SENADO",
                        "orgao": str(item.get("siglaCasa") or "SF"),
                        "data_votacao": (item.get("dataSessao") or "")[:10] or None,
                        "data_hora_registro": item.get("dataSessao") or None,
                        "descricao": str(item.get("descricaoVotacao") or item.get("ementa") or "").strip(),
                        "aprovacao": aprovacao,
                        "resultado": resultado,
                        "votos_sim": item.get("totalVotosSim"),
                        "votos_nao": item.get("totalVotosNao"),
                        "votos_outros": item.get("totalVotosAbstencao"),
                        "url_origem": f"https://legis.senado.leg.br/dadosabertos/votacao",
                        "atualizado_em": agora,
                    }

        # C. Coletores Estaduais (BaseStateCollector)
        est_dir = self.bronze_dir / "estaduais"
        if est_dir.exists():
            for path in sorted(est_dir.rglob("votacoes_*.json")):
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    raw_id = str(item.get("id_votacao_origem") or "").strip()
                    casa = str(item.get("casa_legislativa") or "ALE")
                    if not raw_id:
                        continue
                    votacao_id = f"{casa}:{raw_id}"
                    res = str(item.get("resultado") or "INDETERMINADO").upper()
                    aprovacao = 1 if "APROV" in res else (0 if "REJEIT" in res else None)

                    votacoes[votacao_id] = {
                        "votacao_id": votacao_id,
                        "ato_id": f"{casa}:{item['id_ato_origem']}" if item.get("id_ato_origem") else None,
                        "codigo_ibge": str(item.get("codigo_ibge_uf") or "BR"),
                        "esfera": "ESTADUAL",
                        "fonte": casa,
                        "orgao": casa,
                        "data_votacao": (item.get("data_votacao") or "")[:10] or None,
                        "data_hora_registro": item.get("data_votacao") or None,
                        "descricao": str(item.get("descricao") or "").strip(),
                        "aprovacao": aprovacao,
                        "resultado": res,
                        "votos_sim": item.get("votos_sim"),
                        "votos_nao": item.get("votos_nao"),
                        "votos_outros": item.get("abstencoes"),
                        "url_origem": None,
                        "atualizado_em": agora,
                    }

        return list(votacoes.values())

    # ------------------------------------------------------------------
    # 4. Carga no DuckDB (Gold) + Exportação Parquet (Silver)
    # ------------------------------------------------------------------

    def _criar_esquema(self, con: duckdb.DuckDBPyConnection) -> None:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS dim_localidade (
                codigo_ibge VARCHAR PRIMARY KEY,
                nome VARCHAR NOT NULL,
                sigla_uf VARCHAR,
                nivel_geografico VARCHAR,
                latitude DOUBLE,
                longitude DOUBLE,
                area_km2 DOUBLE,
                caminho_geojson VARCHAR,
                atualizado_em TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS fato_ato_legislativo (
                ato_id VARCHAR PRIMARY KEY,
                id_origem VARCHAR,
                codigo_ibge VARCHAR,
                esfera VARCHAR,
                fonte VARCHAR,
                casa_legislativa VARCHAR,
                tipo_ato VARCHAR,
                numero VARCHAR,
                ano INTEGER,
                data_publicacao DATE,
                ementa VARCHAR,
                situacao VARCHAR,
                url_origem VARCHAR,
                atualizado_em TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS fato_votacao (
                votacao_id VARCHAR PRIMARY KEY,
                ato_id VARCHAR,
                codigo_ibge VARCHAR,
                esfera VARCHAR,
                fonte VARCHAR,
                orgao VARCHAR,
                data_votacao DATE,
                data_hora_registro VARCHAR,
                descricao VARCHAR,
                aprovacao INTEGER,
                resultado VARCHAR,
                votos_sim INTEGER,
                votos_nao INTEGER,
                votos_outros INTEGER,
                url_origem VARCHAR,
                atualizado_em TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS fato_alerta (
                alerta_id VARCHAR PRIMARY KEY,
                ato_id VARCHAR,
                votacao_id VARCHAR,
                codigo_ibge VARCHAR,
                palavra_chave VARCHAR,
                categoria VARCHAR,
                severidade VARCHAR,
                trecho VARCHAR,
                criado_em TIMESTAMP,
                enviado BOOLEAN DEFAULT FALSE
            );
            """
        )

    def _recarregar_tabela(
        self,
        con: duckdb.DuckDBPyConnection,
        tabela: str,
        colunas: list[str],
        registros: list[dict[str, Any]],
    ) -> int:
        con.execute(f"DELETE FROM {tabela}")
        if registros:
            placeholders = ", ".join(["?"] * len(colunas))
            cols_sql = ", ".join(colunas)
            linhas = [tuple(r.get(c) for c in colunas) for r in registros]
            con.executemany(f"INSERT INTO {tabela} ({cols_sql}) VALUES ({placeholders})", linhas)

        parquet_path = self.silver_dir / f"{tabela}.parquet"
        con.execute(f"COPY {tabela} TO '{parquet_path.as_posix()}' (FORMAT PARQUET)")
        return len(registros)

    def executar(self) -> dict[str, int]:
        """Executa normalização completa da camada Bronze para Silver e Gold."""
        localidades = self._carregar_localidades()
        atos = self._carregar_atos()
        votacoes = self._carregar_votacoes()

        with duckdb.connect(str(self.gold_db_path)) as con:
            self._criar_esquema(con)

            n_loc = self._recarregar_tabela(
                con,
                "dim_localidade",
                [
                    "codigo_ibge",
                    "nome",
                    "sigla_uf",
                    "nivel_geografico",
                    "latitude",
                    "longitude",
                    "area_km2",
                    "caminho_geojson",
                    "atualizado_em",
                ],
                localidades,
            )
            n_atos = self._recarregar_tabela(
                con,
                "fato_ato_legislativo",
                [
                    "ato_id",
                    "id_origem",
                    "codigo_ibge",
                    "esfera",
                    "fonte",
                    "casa_legislativa",
                    "tipo_ato",
                    "numero",
                    "ano",
                    "data_publicacao",
                    "ementa",
                    "situacao",
                    "url_origem",
                    "atualizado_em",
                ],
                atos,
            )
            n_vot = self._recarregar_tabela(
                con,
                "fato_votacao",
                [
                    "votacao_id",
                    "ato_id",
                    "codigo_ibge",
                    "esfera",
                    "fonte",
                    "orgao",
                    "data_votacao",
                    "data_hora_registro",
                    "descricao",
                    "aprovacao",
                    "resultado",
                    "votos_sim",
                    "votos_nao",
                    "votos_outros",
                    "url_origem",
                    "atualizado_em",
                ],
                votacoes,
            )
            # Exporta fato_alerta (preserva alertas já gerados pelo motor)
            alerta_parquet = self.silver_dir / "fato_alerta.parquet"
            con.execute(f"COPY fato_alerta TO '{alerta_parquet.as_posix()}' (FORMAT PARQUET)")
            n_alertas = con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0]

        resumo = {
            "dim_localidade": n_loc,
            "fato_ato_legislativo": n_atos,
            "fato_votacao": n_vot,
            "fato_alerta": int(n_alertas),
        }
        logger.info("Normalização concluída | Gold=%s | Resumo=%s", self.gold_db_path, resumo)
        return resumo


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Normalizador Bronze -> Silver -> Gold (DuckDB)")
    parser.add_argument("--bronze", type=str, default="data/bronze")
    parser.add_argument("--silver", type=str, default="data/silver")
    parser.add_argument("--gold", type=str, default="data/gold/monitor.duckdb")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    normalizer = DataNormalizer(
        bronze_dir=args.bronze,
        silver_dir=args.silver,
        gold_db_path=args.gold,
    )
    resumo = normalizer.executar()
    print(json.dumps(resumo, ensure_ascii=False, indent=2))