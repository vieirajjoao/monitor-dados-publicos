"""Normalizador Bronze -> Silver (Parquet) -> Gold (DuckDB).

Lê os dados brutos coletados na camada Bronze (IBGE, Câmara, Senado,
Querido Diário e coletores estaduais), aplica limpeza, deduplicação e
padronização para o esquema canônico:
  - dim_localidade
  - fato_ato_legislativo
  - fato_votacao
  - fato_votacao_proposicao
  - fato_ato_tema
  - fato_pauta_legislativa
  - fato_alerta

Persiste o banco analítico em data/gold/monitor.duckdb e exporta as tabelas
normalizadas em Parquet para data/silver/.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import unicodedata
from datetime import UTC, date, datetime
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
_RE_SLUG_INVALIDO = re.compile(r"[^a-z0-9]+")
_RE_DATA_ISO = re.compile(r"(\d{4}-\d{2}-\d{2})")
_RE_DATA_BR = re.compile(r"(\d{2})/(\d{2})/(\d{4})")
_RE_DATA_COMPACTA = re.compile(r"^(\d{4})(\d{2})(\d{2})$")
_RE_HORA = re.compile(r"(\d{2}:\d{2})")
_RE_EVENTO_ID_ARQUIVO = re.compile(r"pauta_evento_(.+?)\.json$", re.IGNORECASE)


def _utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()


def _slugify(texto: str) -> str:
    """Converte texto livre para slug ASCII minúsculo (sem acentos)."""
    normalizado = unicodedata.normalize("NFKD", (texto or "").strip().lower())
    sem_acentos = normalizado.encode("ascii", "ignore").decode("ascii")
    return _RE_SLUG_INVALIDO.sub("-", sem_acentos).strip("-")


def _safe_load_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning("Ignorando JSON inválido %s: %s", path, exc)
        return None


def _extrair_lista_registros(
    payload: Any,
    chaves_preferidas: tuple[str, ...] = ("dados", "gazettes"),
) -> list[dict[str, Any]]:
    """Normaliza payloads que podem ser lista pura ou objeto com envelope."""
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for chave in chaves_preferidas:
            if isinstance(payload.get(chave), list):
                return [item for item in payload[chave] if isinstance(item, dict)]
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


def _extrair_id_uri(uri: Any) -> str:
    if not uri:
        return ""
    texto = str(uri).strip().rstrip("/")
    if "/" in texto:
        return texto.rsplit("/", 1)[-1].strip()
    return texto


def _eh_situacao_cancelada(situacao: Any) -> bool:
    """Identifica situações canceladas que não devem aparecer como 'Em pauta'."""
    texto = str(situacao or "").strip().lower()
    return texto.startswith("cancelad")


def _extrair_data_iso(valor: Any) -> str | None:
    """Normaliza data (ISO, DD/MM/YYYY ou YYYYMMDD) para string YYYY-MM-DD válida."""
    if not valor:
        return None
    texto = str(valor).strip()
    if not texto:
        return None

    candidato: str | None = None
    m_iso = _RE_DATA_ISO.search(texto)
    if m_iso:
        candidato = m_iso.group(1)
    else:
        m_br = _RE_DATA_BR.search(texto)
        if m_br:
            candidato = f"{m_br.group(3)}-{m_br.group(2)}-{m_br.group(1)}"
        else:
            m_comp = _RE_DATA_COMPACTA.match(texto)
            if m_comp:
                candidato = f"{m_comp.group(1)}-{m_comp.group(2)}-{m_comp.group(3)}"

    if not candidato:
        return None
    try:
        return date.fromisoformat(candidato).isoformat()
    except ValueError:
        return None


def _extrair_hora(valor: Any) -> str | None:
    """Extrai horário HH:MM de timestamp ISO ou string de hora."""
    if not valor:
        return None
    texto = str(valor).strip()
    if not texto:
        return None
    if "T" in texto:
        texto = texto.split("T", 1)[1]
    elif " " in texto and _RE_DATA_ISO.search(texto):
        texto = texto.split(" ", 1)[1]
    m = _RE_HORA.search(texto)
    return m.group(1) if m else None


def _como_lista_dicts(valor: Any) -> list[dict[str, Any]]:
    """Converte dict único ou lista heterogênea (padrão XML->JSON) para list[dict]."""
    if isinstance(valor, list):
        return [item for item in valor if isinstance(item, dict)]
    if isinstance(valor, dict):
        return [valor]
    return []


def _extrair_sessoes_senado(payload: Any) -> list[dict[str, Any]]:
    """Extrai sessões de payloads da agenda do Senado (PascalCase, camelCase ou lista)."""
    if isinstance(payload, list):
        dicts = [item for item in payload if isinstance(item, dict)]
        if not dicts:
            return []
        chaves_materias = ("Materias", "materias", "ItensPauta", "itensPauta", "itens", "OrdemDoDia", "ordemDoDia")
        if any(any(k in d for k in chaves_materias) for d in dicts):
            return dicts
        return [{"materias": dicts}]

    if not isinstance(payload, dict):
        return []

    for raiz_chave in ("AgendaPlenario", "Agenda", "agendaPlenario", "agenda"):
        raiz = payload.get(raiz_chave)
        if isinstance(raiz, dict):
            sessoes_container = raiz.get("Sessoes") or raiz.get("sessoes")
            if isinstance(sessoes_container, dict):
                return _como_lista_dicts(
                    sessoes_container.get("Sessao") or sessoes_container.get("sessao")
                )
            if sessoes_container is not None:
                return _como_lista_dicts(sessoes_container)
            if any(k in raiz for k in ("Materias", "materias", "ItensPauta", "itens")):
                return [raiz]
        elif isinstance(raiz, list):
            return _extrair_sessoes_senado(raiz)

    sessoes_direto = payload.get("Sessoes") or payload.get("sessoes")
    if isinstance(sessoes_direto, dict):
        return _como_lista_dicts(sessoes_direto.get("Sessao") or sessoes_direto.get("sessao"))
    if sessoes_direto is not None:
        return _como_lista_dicts(sessoes_direto)

    if any(k in payload for k in ("Materias", "materias", "ItensPauta", "itensPauta", "itens", "OrdemDoDia", "ordemDoDia")):
        return [payload]

    if "dados" in payload:
        return _extrair_sessoes_senado(payload.get("dados"))

    return []


def _extrair_materias_sessao_senado(sessao: dict[str, Any]) -> list[dict[str, Any]]:
    """Extrai matérias de uma sessão da agenda do Senado lidando com dict único ou lista."""
    for chave in ("Materias", "materias", "ItensPauta", "itensPauta", "itens", "OrdemDoDia", "ordemDoDia"):
        bloco = sessao.get(chave)
        if bloco is None:
            continue
        if isinstance(bloco, dict):
            for subchave in ("Materia", "materia", "ItemPauta", "itemPauta", "Item", "item"):
                if subchave in bloco:
                    return _como_lista_dicts(bloco.get(subchave))
            return [bloco]
        return _como_lista_dicts(bloco)
    return []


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

    def _carregar_atos(self) -> dict[str, dict[str, Any]]:
        agora = _utc_now_iso()
        atos: dict[str, dict[str, Any]] = {}

        # A. Câmara dos Deputados (estáticos + incrementais)
        camara_dir = self.bronze_dir / "camara"
        camara_files = list(camara_dir.rglob("proposicoes*.json")) if camara_dir.exists() else []
        for path in sorted(camara_files):
            if any(x in path.name for x in ("Temas", "Autores")) or "temas" in path.parts:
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

        # B. Senado Federal (/processo + complemento via /processo/{id})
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

            for path in sorted(senado_dir.rglob("processo_detalhe_*.json")):
                item = _safe_load_json(path)
                if not isinstance(item, dict):
                    continue
                id_origem = str(item.get("id") or item.get("codigoMateria") or "").strip()
                if not id_origem:
                    continue
                ato_id = f"SENADO:{id_origem}"
                conteudo = item.get("conteudo") if isinstance(item.get("conteudo"), dict) else {}
                doc = item.get("documento") if isinstance(item.get("documento"), dict) else {}
                ementa_det = str(
                    conteudo.get("ementa")
                    or item.get("ementa")
                    or doc.get("ementa")
                    or ""
                ).strip()
                data_pub = (doc.get("dataApresentacao") or item.get("dataInicioEfetivo") or "")[:10] or None
                existente = atos.get(ato_id)
                if existente:
                    if not existente.get("ementa") and ementa_det:
                        existente["ementa"] = ementa_det
                    if not existente.get("data_publicacao") and data_pub:
                        existente["data_publicacao"] = data_pub
                else:
                    atos[ato_id] = {
                        "ato_id": ato_id,
                        "id_origem": id_origem,
                        "codigo_ibge": "BR",
                        "esfera": "FEDERAL",
                        "fonte": "SENADO",
                        "casa_legislativa": "Senado Federal",
                        "tipo_ato": str(item.get("sigla") or "PROCESSO"),
                        "numero": str(item.get("numero")) if item.get("numero") is not None else None,
                        "ano": int(item["ano"]) if str(item.get("ano", "")).isdigit() else None,
                        "data_publicacao": data_pub,
                        "ementa": ementa_det,
                        "situacao": item.get("siglaSituacaoAtual") or item.get("tramitando"),
                        "url_origem": f"https://www25.senado.leg.br/web/atividade/materias/-/materia/{id_origem}",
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

        return atos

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

                    v_sim = item.get("votosSim")
                    v_nao = item.get("votosNao")
                    v_outros = item.get("votosOutros")
                    if v_sim is None and v_nao is None:
                        v_sim, v_nao, v_outros = _parse_placar_descricao(descricao)

                    anterior = votacoes.get(votacao_id)
                    if anterior:
                        if v_sim is None:
                            v_sim = anterior["votos_sim"]
                        if v_nao is None:
                            v_nao = anterior["votos_nao"]
                        if v_outros is None:
                            v_outros = anterior["votos_outros"]

                    prop_id = None
                    uri_prop = item.get("uriProposicaoObjeto") or (item.get("ultimaApresentacaoProposicao") or {}).get("uriProposicao")
                    if uri_prop and "/" in str(uri_prop):
                        prop_id = f"CAMARA:{_extrair_id_uri(uri_prop)}"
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
                    cod_mat = item.get("idProcesso") or item.get("codigoMateria")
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
                        "url_origem": "https://legis.senado.leg.br/dadosabertos/votacao",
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
    # 4. fato_votacao_proposicao (N:N) + backfill de proposições votadas
    # ------------------------------------------------------------------

    def _carregar_votacoes_proposicoes(
        self,
        atos_index: dict[str, dict[str, Any]],
        votacoes: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        agora = _utc_now_iso()
        vinculos: dict[tuple[str, str], dict[str, Any]] = {}
        votacoes_com_vinculo_oficial: set[str] = set()
        atos_backfill = 0

        camara_vp_dir = self.bronze_dir / "camara" / "estaticos" / "votacoesProposicoes"
        if camara_vp_dir.exists():
            for path in sorted(camara_vp_dir.glob("votacoesProposicoes*.json")):
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    raw_vot_id = str(item.get("idVotacao") or "").strip()
                    prop = item.get("proposicao_") or item.get("proposicao") or {}
                    if not isinstance(prop, dict):
                        prop = {}

                    raw_prop_id = str(prop.get("id") or "").strip() or _extrair_id_uri(prop.get("uri"))
                    if not raw_vot_id or not raw_prop_id:
                        continue

                    votacao_id = f"CAMARA:{raw_vot_id}"
                    ato_id = f"CAMARA:{raw_prop_id}"
                    descricao_efeito = str(item.get("descricao") or "").strip() or None

                    chave = (votacao_id, ato_id)
                    anterior = vinculos.get(chave)
                    if anterior is None or (not anterior.get("descricao_efeito") and descricao_efeito):
                        vinculos[chave] = {
                            "votacao_id": votacao_id,
                            "ato_id": ato_id,
                            "descricao_efeito": descricao_efeito,
                        }
                    votacoes_com_vinculo_oficial.add(votacao_id)

                    # Backfill em fato_ato_legislativo para proposições de anos anteriores votadas neste ano
                    ementa = str(prop.get("ementa") or "").strip()
                    existente = atos_index.get(ato_id)
                    if existente is None:
                        ano_raw = prop.get("ano")
                        atos_index[ato_id] = {
                            "ato_id": ato_id,
                            "id_origem": raw_prop_id,
                            "codigo_ibge": "BR",
                            "esfera": "FEDERAL",
                            "fonte": "CAMARA",
                            "casa_legislativa": "Câmara dos Deputados",
                            "tipo_ato": str(prop.get("siglaTipo") or "DESCONHECIDO"),
                            "numero": str(prop.get("numero")) if prop.get("numero") is not None else None,
                            "ano": int(ano_raw) if str(ano_raw or "").isdigit() else None,
                            "data_publicacao": None,
                            "ementa": ementa,
                            "situacao": None,
                            "url_origem": prop.get("uri"),
                            "atualizado_em": agora,
                        }
                        atos_backfill += 1
                    elif not existente.get("ementa") and ementa:
                        existente["ementa"] = ementa

        # Fallback: votações do Senado, Estaduais ou incrementais ainda fora de votacoesProposicoes
        for vot in votacoes:
            vot_id = vot["votacao_id"]
            ato_id = vot.get("ato_id")
            if ato_id and vot_id not in votacoes_com_vinculo_oficial:
                vinculos.setdefault(
                    (vot_id, ato_id),
                    {
                        "votacao_id": vot_id,
                        "ato_id": ato_id,
                        "descricao_efeito": None,
                    },
                )

        if atos_backfill:
            logger.info(
                "Backfill de %d proposições históricas em fato_ato_legislativo via votacoesProposicoes",
                atos_backfill,
            )
        return list(vinculos.values())

    # ------------------------------------------------------------------
    # 5. fato_ato_tema (Taxonomia oficial Câmara + Senado)
    # ------------------------------------------------------------------

    def _carregar_catalogo_temas_camara(self) -> dict[str, str]:
        path = self.bronze_dir / "camara" / "referencias" / "temas.json"
        if not path.exists():
            return {}
        payload = _safe_load_json(path)
        catalogo: dict[str, str] = {}
        for item in _extrair_lista_registros(payload):
            cod = str(item.get("cod") or item.get("id") or "").strip()
            nome = str(item.get("nome") or item.get("tema") or "").strip()
            if cod and nome:
                catalogo[cod] = nome
        return catalogo

    def _carregar_catalogo_assuntos_senado(self) -> dict[str, str]:
        path = self.bronze_dir / "senado" / "referencias" / "assuntos.json"
        if not path.exists():
            return {}
        payload = _safe_load_json(path)
        catalogo: dict[str, str] = {}
        for item in _extrair_lista_registros(payload):
            cod = str(item.get("id") or item.get("codigo") or "").strip()
            nome = str(item.get("assuntoEspecifico") or item.get("assuntoGeral") or "").strip()
            if cod and nome:
                catalogo[cod] = nome
        return catalogo

    def _carregar_temas_atos(self) -> list[dict[str, Any]]:
        temas: dict[tuple[str, str, str], dict[str, Any]] = {}

        def _registrar(
            ato_id: str,
            tema_codigo: str | None,
            tema_nome: str,
            origem: str,
            relevancia: int | None = None,
        ) -> None:
            nome_limpo = tema_nome.strip()
            slug = _slugify(nome_limpo)
            if not ato_id or not nome_limpo or not slug:
                return
            chave = (ato_id, slug, origem)
            atual = temas.get(chave)
            if atual is None or (
                relevancia is not None
                and (atual["relevancia"] is None or relevancia > atual["relevancia"])
            ):
                temas[chave] = {
                    "ato_id": ato_id,
                    "tema_codigo": tema_codigo,
                    "tema_nome": nome_limpo,
                    "tema_slug": slug,
                    "origem": origem,
                    "relevancia": relevancia,
                }

        # A. Câmara: arquivos estáticos anuais (proposicoesTemas-*.json)
        catalogo_camara = self._carregar_catalogo_temas_camara()
        camara_temas_est = self.bronze_dir / "camara" / "estaticos" / "proposicoesTemas"
        if camara_temas_est.exists():
            for path in sorted(camara_temas_est.glob("proposicoesTemas*.json")):
                payload = _safe_load_json(path)
                for item in _extrair_lista_registros(payload):
                    prop_id = (
                        _extrair_id_uri(item.get("uriProposicao"))
                        or str(item.get("idProposicao") or item.get("id") or "").strip()
                    )
                    if not prop_id:
                        continue
                    cod_raw = item.get("codTema")
                    cod = str(cod_raw).strip() if cod_raw is not None else None
                    nome = str(item.get("tema") or "").strip() or (catalogo_camara.get(cod, "") if cod else "")
                    rel_raw = item.get("relevancia")
                    relevancia = int(rel_raw) if str(rel_raw or "").lstrip("-").isdigit() else None
                    _registrar(f"CAMARA:{prop_id}", cod, nome, "CAMARA_OFICIAL", relevancia)

        # B. Câmara: temas incrementais sob demanda (/proposicoes/{id}/temas)
        camara_temas_inc = self.bronze_dir / "camara" / "incremental" / "temas"
        if camara_temas_inc.exists():
            for path in sorted(camara_temas_inc.glob("proposicao_temas_*.json")):
                payload = _safe_load_json(path)
                if not isinstance(payload, dict):
                    continue
                prop_id = str(payload.get("proposicao_id") or "").strip()
                if not prop_id:
                    continue
                for item in payload.get("temas") or payload.get("dados") or []:
                    if not isinstance(item, dict):
                        continue
                    cod_raw = item.get("codTema")
                    cod = str(cod_raw).strip() if cod_raw is not None else None
                    nome = str(item.get("tema") or "").strip() or (catalogo_camara.get(cod, "") if cod else "")
                    rel_raw = item.get("relevancia")
                    relevancia = int(rel_raw) if str(rel_raw or "").lstrip("-").isdigit() else None
                    _registrar(f"CAMARA:{prop_id}", cod, nome, "CAMARA_OFICIAL", relevancia)

        # C. Senado: classificações e assuntos em detalhes de processos (/processo/{id})
        catalogo_senado = self._carregar_catalogo_assuntos_senado()
        senado_dir = self.bronze_dir / "senado"
        if senado_dir.exists():
            for path in sorted(senado_dir.rglob("processo_detalhe_*.json")):
                payload = _safe_load_json(path)
                if not isinstance(payload, dict):
                    continue
                proc_id = str(payload.get("id") or payload.get("codigoMateria") or "").strip()
                if not proc_id:
                    continue
                ato_id = f"SENADO:{proc_id}"

                # 1. Classificações oficiais (/processo/{id} -> classificacoes)
                for clf in payload.get("classificacoes") or []:
                    if not isinstance(clf, dict):
                        continue
                    cod_raw = clf.get("codigo")
                    cod = str(cod_raw).strip() if cod_raw is not None else None
                    nome = str(clf.get("descricao") or "").strip()
                    if nome:
                        _registrar(ato_id, cod, nome, "SENADO_OFICIAL")

                # 2. Assuntos explícitos (caso retornados em outros processos)
                assuntos_raw = payload.get("assuntos")
                if isinstance(assuntos_raw, list):
                    for ass in assuntos_raw:
                        if not isinstance(ass, dict):
                            continue
                        cod_raw = ass.get("id") or ass.get("codigo")
                        cod = str(cod_raw).strip() if cod_raw is not None else None
                        nome = (
                            str(ass.get("assuntoEspecifico") or ass.get("assuntoGeral") or ass.get("descricao") or "").strip()
                            or (catalogo_senado.get(cod, "") if cod else "")
                        )
                        if nome:
                            _registrar(ato_id, cod, nome, "SENADO_OFICIAL")

        return list(temas.values())

    # ------------------------------------------------------------------
    # 5.5. fato_pauta_legislativa (Câmara + Senado)
    # ------------------------------------------------------------------

    def _carregar_pautas(self) -> list[dict[str, Any]]:
        agora = _utc_now_iso()
        pautas: dict[str, dict[str, Any]] = {}

        # A. Câmara dos Deputados: eventos_previstos_*.json + pauta_evento_*.json
        camara_dir = self.bronze_dir / "camara"
        if camara_dir.exists():
            eventos_index: dict[str, dict[str, Any]] = {}
            for path in sorted(camara_dir.glob("eventos_previstos_*.json")):
                payload = _safe_load_json(path)
                for ev in _extrair_lista_registros(payload):
                    ev_id = str(ev.get("id") or "").strip()
                    if not ev_id:
                        continue

                    orgao_nome: str | None = None
                    orgaos = ev.get("orgaos")
                    if isinstance(orgaos, list) and orgaos:
                        primeiro = orgaos[0]
                        if isinstance(primeiro, dict):
                            orgao_nome = (
                                str(
                                    primeiro.get("sigla")
                                    or primeiro.get("apelido")
                                    or primeiro.get("nome")
                                    or ""
                                ).strip()
                                or None
                            )
                    if not orgao_nome:
                        orgao_nome = str(ev.get("siglaOrgao") or ev.get("orgao") or "").strip() or None

                    dt_inicio = ev.get("dataHoraInicio") or ev.get("dataInicio")
                    eventos_index[ev_id] = {
                        "data_prevista": _extrair_data_iso(dt_inicio),
                        "hora_prevista": _extrair_hora(dt_inicio),
                        "orgao": orgao_nome,
                        "situacao": str(ev.get("situacao") or "").strip() or None,
                        "descricao": str(ev.get("descricao") or ev.get("descricaoTipo") or "").strip() or None,
                        "url_origem": ev.get("uri") or ev.get("urlRegistro"),
                    }

            for path in sorted(camara_dir.glob("pauta_evento_*.json")):
                payload = _safe_load_json(path)
                if payload is None:
                    continue
                ev_id = ""
                if isinstance(payload, dict) and payload.get("evento_id") is not None:
                    ev_id = str(payload.get("evento_id")).strip()
                if not ev_id:
                    m_id = _RE_EVENTO_ID_ARQUIVO.search(path.name)
                    ev_id = m_id.group(1).strip() if m_id else path.stem
                if not ev_id:
                    continue

                ev_meta = eventos_index.get(ev_id, {})
                ev_situacao = ev_meta.get("situacao")
                if _eh_situacao_cancelada(ev_situacao):
                    continue

                for idx, item in enumerate(_extrair_lista_registros(payload), start=1):
                    item_situacao = str(item.get("situacaoItem") or item.get("situacao") or "").strip() or None
                    if _eh_situacao_cancelada(item_situacao):
                        continue

                    prop = item.get("proposicao_") or item.get("proposicao") or {}
                    if not isinstance(prop, dict):
                        prop = {}

                    raw_prop_id = str(prop.get("id") or "").strip() or _extrair_id_uri(prop.get("uri"))
                    ato_id = f"CAMARA:{raw_prop_id}" if raw_prop_id else None

                    ordem_raw = item.get("ordem")
                    ordem = str(ordem_raw).strip() if ordem_raw is not None and str(ordem_raw).strip() else str(idx)
                    pauta_id = (
                        f"CAMARA:{ev_id}:{raw_prop_id}"
                        if raw_prop_id
                        else f"CAMARA:{ev_id}:ITEM-{ordem}"
                    )

                    sigla_tipo = str(prop.get("siglaTipo") or "").strip()
                    numero_prop = str(prop.get("numero")).strip() if prop.get("numero") is not None else ""
                    ano_prop = str(prop.get("ano")).strip() if prop.get("ano") is not None else ""
                    if sigla_tipo and numero_prop and ano_prop:
                        rotulo_prop: str | None = f"{sigla_tipo} {numero_prop}/{ano_prop}"
                    elif sigla_tipo and numero_prop:
                        rotulo_prop = f"{sigla_tipo} {numero_prop}"
                    elif sigla_tipo:
                        rotulo_prop = sigla_tipo
                    else:
                        rotulo_prop = str(item.get("titulo") or "").strip() or None

                    titulo_item = (
                        str(item.get("titulo") or "").strip()
                        or rotulo_prop
                        or ev_meta.get("descricao")
                        or f"Item {ordem} da pauta"
                    )
                    ementa_item = (
                        str(prop.get("ementa") or item.get("ementa") or "").strip() or None
                    )
                    situacao = item_situacao or ev_situacao or "Prevista"
                    data_prevista = ev_meta.get("data_prevista") or _extrair_data_iso(
                        item.get("dataHoraInicio") or item.get("data")
                    )
                    hora_prevista = ev_meta.get("hora_prevista") or _extrair_hora(
                        item.get("dataHoraInicio")
                    )
                    orgao = ev_meta.get("orgao") or str(item.get("siglaOrgao") or "").strip() or None
                    url_origem = prop.get("uri") or item.get("uriVotacao") or ev_meta.get("url_origem")

                    pautas[pauta_id] = {
                        "pauta_id": pauta_id,
                        "fonte": "CAMARA",
                        "esfera": "FEDERAL",
                        "casa_legislativa": "Câmara dos Deputados",
                        "codigo_ibge": "BR",
                        "orgao": orgao,
                        "ato_id": ato_id,
                        "rotulo_proposicao": rotulo_prop,
                        "titulo_item": titulo_item,
                        "ementa_item": ementa_item,
                        "data_prevista": data_prevista,
                        "hora_prevista": hora_prevista,
                        "situacao": situacao,
                        "url_origem": str(url_origem).strip() if url_origem else None,
                        "atualizado_em": agora,
                    }

        # B. Senado Federal: agenda_plenario_*.json
        senado_dir = self.bronze_dir / "senado"
        if senado_dir.exists():
            for path in sorted(senado_dir.glob("agenda_plenario_*.json")):
                payload = _safe_load_json(path)
                if payload is None:
                    continue
                data_arquivo = _extrair_data_iso(path.name)

                for sessao_idx, sessao in enumerate(_extrair_sessoes_senado(payload), start=1):
                    sessao_situacao = (
                        str(
                            sessao.get("Situacao")
                            or sessao.get("situacao")
                            or sessao.get("Status")
                            or sessao.get("status")
                            or ""
                        ).strip()
                        or None
                    )
                    if _eh_situacao_cancelada(sessao_situacao):
                        continue

                    sessao_id = (
                        str(
                            sessao.get("CodigoSessao")
                            or sessao.get("codigoSessao")
                            or sessao.get("NumeroSessao")
                            or sessao.get("numeroSessao")
                            or sessao.get("numero")
                            or sessao_idx
                        ).strip()
                        or str(sessao_idx)
                    )
                    sessao_data = _extrair_data_iso(
                        sessao.get("DataSessao")
                        or sessao.get("dataSessao")
                        or sessao.get("Data")
                        or sessao.get("data")
                    ) or data_arquivo
                    sessao_hora = _extrair_hora(
                        sessao.get("HoraInicio")
                        or sessao.get("horaInicio")
                        or sessao.get("HoraSessao")
                        or sessao.get("hora")
                        or sessao.get("DataSessao")
                        or sessao.get("dataSessao")
                    )
                    sessao_orgao = (
                        str(
                            sessao.get("Orgao")
                            or sessao.get("orgao")
                            or sessao.get("SiglaCasa")
                            or sessao.get("siglaCasa")
                            or sessao.get("NomeCasa")
                            or "SF"
                        ).strip()
                        or "SF"
                    )

                    for seq, mat in enumerate(_extrair_materias_sessao_senado(sessao), start=1):
                        mat_situacao = (
                            str(
                                mat.get("Situacao")
                                or mat.get("situacao")
                                or mat.get("Resultado")
                                or mat.get("resultado")
                                or ""
                            ).strip()
                            or None
                        )
                        if _eh_situacao_cancelada(mat_situacao):
                            continue

                        ident_mat = mat.get("IdentificacaoMateria")
                        if not isinstance(ident_mat, dict):
                            ident_mat = {}

                        cod_raw = (
                            mat.get("CodigoProcesso")
                            or mat.get("codigoProcesso")
                            or mat.get("idProcesso")
                            or mat.get("CodigoMateria")
                            or mat.get("codigoMateria")
                            or ident_mat.get("CodigoMateria")
                            or mat.get("id")
                        )
                        cod_str = str(cod_raw).strip() if cod_raw is not None else ""
                        ato_id = f"SENADO:{cod_str}" if cod_str else None

                        rotulo_raw = (
                            mat.get("Identificacao")
                            or mat.get("identificacao")
                            or mat.get("DescricaoIdentificacaoMateria")
                            or ident_mat.get("DescricaoIdentificacaoMateria")
                        )
                        if rotulo_raw and str(rotulo_raw).strip():
                            rotulo_prop = str(rotulo_raw).strip()
                        else:
                            sigla_m = str(
                                mat.get("SiglaSubtipoMateria")
                                or mat.get("SiglaMateria")
                                or mat.get("sigla")
                                or ident_mat.get("SiglaSubtipoMateria")
                                or ""
                            ).strip()
                            num_m = str(
                                mat.get("NumeroMateria")
                                or mat.get("numero")
                                or ident_mat.get("NumeroMateria")
                                or ""
                            ).strip()
                            ano_m = str(
                                mat.get("AnoMateria")
                                or mat.get("ano")
                                or ident_mat.get("AnoMateria")
                                or ""
                            ).strip()
                            if sigla_m and num_m and ano_m:
                                rotulo_prop = f"{sigla_m} {num_m}/{ano_m}"
                            elif sigla_m and num_m:
                                rotulo_prop = f"{sigla_m} {num_m}"
                            elif sigla_m:
                                rotulo_prop = sigla_m
                            else:
                                rotulo_prop = None

                        ementa_item = (
                            str(
                                mat.get("Ementa")
                                or mat.get("ementa")
                                or mat.get("EmentaMateria")
                                or mat.get("ementaMateria")
                                or ""
                            ).strip()
                            or None
                        )
                        titulo_item = (
                            str(
                                mat.get("Titulo")
                                or mat.get("titulo")
                                or rotulo_prop
                                or mat.get("Descricao")
                                or mat.get("descricao")
                                or ""
                            ).strip()
                            or f"Item {seq} da pauta do Senado"
                        )
                        data_prevista = (
                            _extrair_data_iso(mat.get("DataSessao") or mat.get("dataSessao"))
                            or sessao_data
                        )
                        hora_prevista = (
                            _extrair_hora(mat.get("HoraInicio") or mat.get("horaInicio"))
                            or sessao_hora
                        )
                        situacao = mat_situacao or sessao_situacao or "Prevista"
                        url_origem = (
                            mat.get("UrlDocumento")
                            or mat.get("urlDocumento")
                            or mat.get("url")
                            or (
                                f"https://www25.senado.leg.br/web/atividade/materias/-/materia/{cod_str}"
                                if cod_str
                                else "https://www25.senado.leg.br/web/atividade/sessao-plenaria"
                            )
                        )
                        data_chave = data_prevista or data_arquivo or "sem-data"
                        pauta_id = f"SENADO:{data_chave}:{sessao_id}:{cod_str or f'ITEM-{seq}'}"

                        pautas[pauta_id] = {
                            "pauta_id": pauta_id,
                            "fonte": "SENADO",
                            "esfera": "FEDERAL",
                            "casa_legislativa": "Senado Federal",
                            "codigo_ibge": "BR",
                            "orgao": sessao_orgao,
                            "ato_id": ato_id,
                            "rotulo_proposicao": rotulo_prop,
                            "titulo_item": titulo_item,
                            "ementa_item": ementa_item,
                            "data_prevista": data_prevista,
                            "hora_prevista": hora_prevista,
                            "situacao": situacao,
                            "url_origem": str(url_origem).strip() if url_origem else None,
                            "atualizado_em": agora,
                        }

        return list(pautas.values())

    # ------------------------------------------------------------------
    # 6. Carga no DuckDB (Gold) + Exportação Parquet (Silver)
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

            CREATE TABLE IF NOT EXISTS fato_votacao_proposicao (
                votacao_id VARCHAR NOT NULL,
                ato_id VARCHAR NOT NULL,
                descricao_efeito VARCHAR,
                PRIMARY KEY (votacao_id, ato_id)
            );

            CREATE TABLE IF NOT EXISTS fato_ato_tema (
                ato_id VARCHAR NOT NULL,
                tema_codigo VARCHAR,
                tema_nome VARCHAR NOT NULL,
                tema_slug VARCHAR NOT NULL,
                origem VARCHAR NOT NULL,
                relevancia INTEGER,
                PRIMARY KEY (ato_id, tema_slug, origem)
            );

            CREATE TABLE IF NOT EXISTS fato_pauta_legislativa (
                pauta_id VARCHAR PRIMARY KEY,
                fonte VARCHAR,
                esfera VARCHAR,
                casa_legislativa VARCHAR,
                codigo_ibge VARCHAR,
                orgao VARCHAR,
                ato_id VARCHAR,
                rotulo_proposicao VARCHAR,
                titulo_item VARCHAR,
                ementa_item VARCHAR,
                data_prevista DATE,
                hora_prevista VARCHAR,
                situacao VARCHAR,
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

    def _inserir_lote(
        self,
        con: duckdb.DuckDBPyConnection,
        tabela: str,
        colunas: list[str],
        registros: list[dict[str, Any]],
    ) -> None:
        if not registros:
            return
        cols_sql = ", ".join(colunas)
        try:
            import pyarrow as pa

            col_arrays = {c: [r.get(c) for r in registros] for c in colunas}
            arrow_tbl = pa.table(col_arrays)
            con.register("_tmp_batch", arrow_tbl)
            try:
                con.execute(f"INSERT INTO {tabela} ({cols_sql}) SELECT {cols_sql} FROM _tmp_batch")
            finally:
                con.unregister("_tmp_batch")
        except Exception as exc:
            logger.debug("Fallback para executemany em %s (%s)", tabela, exc)
            placeholders = ", ".join(["?"] * len(colunas))
            linhas = [tuple(r.get(c) for c in colunas) for r in registros]
            con.executemany(f"INSERT INTO {tabela} ({cols_sql}) VALUES ({placeholders})", linhas)

    def _recarregar_tabela(
        self,
        con: duckdb.DuckDBPyConnection,
        tabela: str,
        colunas: list[str],
        registros: list[dict[str, Any]],
        where_delete: str | None = None,
    ) -> int:
        if where_delete:
            con.execute(f"DELETE FROM {tabela} WHERE {where_delete}")
        else:
            con.execute(f"DELETE FROM {tabela}")

        self._inserir_lote(con, tabela, colunas, registros)

        parquet_path = self.silver_dir / f"{tabela}.parquet"
        con.execute(f"COPY {tabela} TO '{parquet_path.as_posix()}' (FORMAT PARQUET)")
        return int(con.execute(f"SELECT COUNT(*) FROM {tabela}").fetchone()[0])

    def executar(self) -> dict[str, int]:
        """Executa normalização completa da camada Bronze para Silver e Gold."""
        localidades = self._carregar_localidades()
        atos_index = self._carregar_atos()
        votacoes = self._carregar_votacoes()
        votacoes_proposicoes = self._carregar_votacoes_proposicoes(atos_index, votacoes)
        atos = list(atos_index.values())
        temas_atos = self._carregar_temas_atos()
        pautas = self._carregar_pautas()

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
            n_vp = self._recarregar_tabela(
                con,
                "fato_votacao_proposicao",
                [
                    "votacao_id",
                    "ato_id",
                    "descricao_efeito",
                ],
                votacoes_proposicoes,
            )
            n_temas = self._recarregar_tabela(
                con,
                "fato_ato_tema",
                [
                    "ato_id",
                    "tema_codigo",
                    "tema_nome",
                    "tema_slug",
                    "origem",
                    "relevancia",
                ],
                temas_atos,
                where_delete="origem IN ('CAMARA_OFICIAL', 'SENADO_OFICIAL')",
            )
            n_pautas = self._recarregar_tabela(
                con,
                "fato_pauta_legislativa",
                [
                    "pauta_id",
                    "fonte",
                    "esfera",
                    "casa_legislativa",
                    "codigo_ibge",
                    "orgao",
                    "ato_id",
                    "rotulo_proposicao",
                    "titulo_item",
                    "ementa_item",
                    "data_prevista",
                    "hora_prevista",
                    "situacao",
                    "url_origem",
                    "atualizado_em",
                ],
                pautas,
            )

            alerta_parquet = self.silver_dir / "fato_alerta.parquet"
            con.execute(f"COPY fato_alerta TO '{alerta_parquet.as_posix()}' (FORMAT PARQUET)")
            n_alertas = con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0]

        resumo = {
            "dim_localidade": n_loc,
            "fato_ato_legislativo": n_atos,
            "fato_votacao": n_vot,
            "fato_votacao_proposicao": n_vp,
            "fato_ato_tema": n_temas,
            "fato_pauta_legislativa": n_pautas,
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