"""Pipeline de Linguagem Simples e Resumo Cidadão em lote (Camada Silver/Gold).

Seleciona atos legislativos elegíveis (com alerta ou votação), gera:
  - titulo_amigavel
  - resumo_cidadao
  - palavras_chave (VARCHAR[])
  - notas_glossario (JSON via config/glossariy.yaml)

Persiste em tabela isolada no DuckDB (fato_ato_enriquecimento) com cache por
(ato_id, hash_ementa) para sobreviver às recargas do normalizer.py e exporta
data/silver/fato_ato_enriquecimento.parquet.

Suporta enriquecimento via LLM (GEMINI_API_KEY ou OPENAI_API_KEY) usando httpx
puro e modo fallback determinístico (--sem-llm ou ausência de credenciais).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import duckdb
import httpx
import yaml
from pydantic import BaseModel, Field, field_validator

try:
    from src.transform.glossary import detectar_termos_glossario
except ModuleNotFoundError:
    from src.transform.glossary import detectar_termos_glossario

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform.summarizer")

ProvedorLLM = Literal["auto", "gemini", "openai", "none"]

STOPWORDS_LEGISLATIVAS: set[str] = {
    "a", "o", "as", "os", "um", "uma", "uns", "umas", "de", "do", "da", "dos", "das",
    "em", "no", "na", "nos", "nas", "por", "pelo", "pela", "pelos", "pelas", "para",
    "com", "sem", "sob", "sobre", "entre", "ate", "apos", "ante", "contra", "desde",
    "que", "qual", "quais", "cujo", "cuja", "como", "onde", "quando", "porque", "se",
    "e", "ou", "mas", "nem", "tambem", "ainda", "ja", "nao", "mais", "menos", "muito",
    "ser", "estar", "ter", "haver", "fazer", "dar", "esta", "este", "esse", "essa",
    "isso", "isto", "aquele", "aquela", "seu", "sua", "seus", "suas", "ao", "aos",
    "lei", "leis", "decreto", "art", "artigo", "inciso", "paragrafo", "dispoe",
    "altera", "acrescenta", "institui", "estabelece", "revoga", "modifica", "cria",
    "federal", "nacional", "brasil", "brasileiro", "brasileira", "publico", "publica",
    "providencias", "outras", "outros", "numero", "janeiro", "fevereiro", "marco",
    "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro",
    "dezembro", "forma", "termos", "ambito", "fins", "efeitos", "medida", "projeto",
    "codigo", "normas", "diretrizes", "dispositivos", "consolidacao", "redacao",
    "complementar", "constitucional", "regimento", "interno", "camara", "senado",
}

_RE_ESPACOS = re.compile(r"\s+")
_RE_PARA_OBJETIVO = re.compile(
    r"(?:altera|acrescenta|modifica|revoga)\s+.{10,220}?\s+para\s+(?:dispor\s+sobre\s+|estabelecer\s+|instituir\s+|determinar\s+|garantir\s+|prever\s+)?(.+)",
    re.IGNORECASE,
)
_RE_PREFIXO_EMENTA = re.compile(
    r"^(?:esta\s+lei\s+)?(?:dispoe\s+sobre|dispõe\s+sobre|institui|estabelece|cria|autoriza|proibe|proíbe|regulamenta|assegura|garante)\s+",
    re.IGNORECASE,
)
_RE_SUFIXO_PADRAO = re.compile(
    r",?\s*e\s+d[áa]\s+outras\s+provid[êe]ncias\.?$",
    re.IGNORECASE,
)
_RE_PALAVRA = re.compile(r"[a-zA-ZÀ-ÿ0-9]{4,}")
_RE_JSON_BLOCO = re.compile(r"\{.*\}", re.DOTALL)


class SaidaEnriquecimentoCidadao(BaseModel):
    """Contrato estruturado validado para saída de LLM ou fallback determinístico."""

    titulo_amigavel: str = Field(..., min_length=5, max_length=120)
    resumo_cidadao: str = Field(..., min_length=10, max_length=700)
    palavras_chave: list[str] = Field(default_factory=list, max_length=8)

    @field_validator("titulo_amigavel", "resumo_cidadao")
    @classmethod
    def _limpar_texto(cls, v: str) -> str:
        return _RE_ESPACOS.sub(" ", (v or "").strip())

    @field_validator("palavras_chave")
    @classmethod
    def _normalizar_tags(cls, tags: list[str]) -> list[str]:
        limpas: list[str] = []
        vistos: set[str] = set()
        for tag in tags:
            t = _RE_ESPACOS.sub(" ", str(tag).strip()).lower()
            chave = _sem_acentos(t)
            if len(t) >= 2 and chave not in vistos:
                vistos.add(chave)
                limpas.append(t[:40])
            if len(limpas) >= 6:
                break
        return limpas


class ResumoExecucaoSummarizer(BaseModel):
    """Resumo estruturado da execução em lote do summarizer."""

    elegiveis_encontrados: int = Field(..., ge=0)
    pulados_cache: int = Field(..., ge=0)
    processados_lote: int = Field(..., ge=0)
    gerados_via_llm: int = Field(..., ge=0)
    gerados_deterministico: int = Field(..., ge=0)
    falhas_llm_fallback: int = Field(..., ge=0)
    total_enriquecidos_banco: int = Field(..., ge=0)
    provedor_ativo: str


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _limpar_espacos(texto: str | None) -> str:
    return _RE_ESPACOS.sub(" ", (texto or "").strip())


def _sem_acentos(texto: str) -> str:
    nfd = unicodedata.normalize("NFD", texto or "")
    return "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn").lower()


def _formatar_rotulo(tipo_ato: str | None, numero: str | None, ano: int | None) -> str:
    tipo = (tipo_ato or "").strip()
    num = str(numero).strip() if numero is not None and str(numero).strip() else ""
    ano_str = str(ano).strip() if ano is not None else ""
    if tipo and num and ano_str:
        return f"{tipo} {num}/{ano_str}"
    if tipo and num:
        return f"{tipo} {num}"
    return tipo or "Proposição"


def _calcular_hash_ementa(rotulo: str, ementa: str) -> str:
    base = f"{rotulo.strip()}|{_limpar_espacos(ementa)}".encode("utf-8")
    return hashlib.sha256(base).hexdigest()


def _capitalizar_frase(texto: str) -> str:
    limpo = _limpar_espacos(texto).lstrip("-,:; ")
    if not limpo:
        return ""
    return limpo[0].upper() + limpo[1:]


def _truncar_inteligente(texto: str, max_chars: int) -> str:
    limpo = _limpar_espacos(texto)
    if len(limpo) <= max_chars:
        return limpo
    corte = limpo[: max_chars - 3].rsplit(" ", 1)[0].rstrip(",;:-")
    if len(corte) < max_chars // 2:
        corte = limpo[: max_chars - 3].rstrip()
    return corte + "..."


def _extrair_palavras_chave_deterministico(
    ementa: str,
    temas_oficiais: list[str],
    palavras_alerta: list[str],
    tipo_ato: str | None,
) -> list[str]:
    candidatas: list[str] = []

    # 1. Prioriza termos exatos que dispararam alertas
    for kw in palavras_alerta:
        if kw and kw.strip():
            candidatas.append(kw.strip().lower())

    # 2. Adiciona temas oficiais (quebrando nomes muito longos por vírgula se necessário)
    for tema in temas_oficiais:
        t = _limpar_espacos(tema)
        if not t:
            continue
        if len(t) <= 32:
            candidatas.append(t.lower())
        else:
            primeiro = t.split(",", 1)[0].strip().lower()
            if primeiro:
                candidatas.append(primeiro)

    # 3. Extrai termos relevantes da própria ementa (frequência + posição)
    texto_limpo = _RE_SUFIXO_PADRAO.sub("", _limpar_espacos(ementa))
    for match in _RE_PALAVRA.finditer(texto_limpo):
        palavra = match.group(0)
        norm = _sem_acentos(palavra)
        if palavra.isdigit() or norm in STOPWORDS_LEGISLATIVAS or len(norm) < 4:
            continue
        candidatas.append(palavra.lower())

    if tipo_ato and len(candidatas) < 3:
        candidatas.append(tipo_ato.strip().lower())

    # Deduplica preservando ordem
    unicas: list[str] = []
    vistos: set[str] = set()
    for item in candidatas:
        chave = _sem_acentos(item)
        if chave and chave not in vistos:
            vistos.add(chave)
            unicas.append(item[:40])
        if len(unicas) >= 6:
            break
    return unicas


def gerar_enriquecimento_deterministico(
    rotulo: str,
    tipo_ato: str | None,
    casa_legislativa: str | None,
    ementa: str,
    temas_oficiais: list[str],
    palavras_alerta: list[str],
) -> SaidaEnriquecimentoCidadao:
    """Fallback determinístico sem LLM para linguagem simples e palavras-chave."""
    ementa_limpa = _RE_SUFIXO_PADRAO.sub("", _limpar_espacos(ementa)).strip()
    if not ementa_limpa:
        titulo = _truncar_inteligente(f"{rotulo} — Proposição em tramitação", 100)
        resumo = (
            f"Proposta ({rotulo}) em tramitação em {casa_legislativa or 'casa legislativa'}, "
            "ainda sem ementa detalhada disponível na fonte oficial."
        )
        tags = _extrair_palavras_chave_deterministico("", temas_oficiais, palavras_alerta, tipo_ato)
        return SaidaEnriquecimentoCidadao(
            titulo_amigavel=titulo,
            resumo_cidadao=resumo,
            palavras_chave=tags,
        )

    # Tenta extrair o objetivo prático ("Altera a Lei nº ... para <objetivo>")
    m_obj = _RE_PARA_OBJETIVO.search(ementa_limpa)
    nucleo = m_obj.group(1) if m_obj else _RE_PREFIXO_EMENTA.sub("", ementa_limpa)
    nucleo = _capitalizar_frase(nucleo.rstrip("."))

    sufixo_rotulo = f" ({rotulo})" if rotulo else ""
    max_nucleo = max(35, 105 - len(sufixo_rotulo))
    titulo = f"{_truncar_inteligente(nucleo, max_nucleo)}{sufixo_rotulo}"

    casa = casa_legislativa or "Congresso Nacional"
    temas_txt = ", ".join(temas_oficiais[:3])
    frase_ementa = _truncar_inteligente(ementa_limpa.rstrip(".") + ".", 420)

    if temas_txt:
        resumo = (
            f"Proposta {rotulo} ({casa}) ligada a {temas_txt}. "
            f"Objetivo oficial: {frase_ementa}"
        )
    else:
        resumo = f"Proposta {rotulo} ({casa}). Objetivo oficial: {frase_ementa}"

    tags = _extrair_palavras_chave_deterministico(
        ementa=ementa_limpa,
        temas_oficiais=temas_oficiais,
        palavras_alerta=palavras_alerta,
        tipo_ato=tipo_ato,
    )
    return SaidaEnriquecimentoCidadao(
        titulo_amigavel=_truncar_inteligente(titulo, 118),
        resumo_cidadao=_truncar_inteligente(resumo, 680),
        palavras_chave=tags,
    )


class LegislativeSummarizer:
    """Orquestra o enriquecimento em linguagem simples com cache permanente no DuckDB."""

    def __init__(
        self,
        settings_path: Path | str = Path("config/settings.yaml"),
        gold_db_path: Path | str | None = None,
        silver_dir: Path | str | None = None,
        glossario_path: Path | str | None = None,
        provedor: ProvedorLLM = "auto",
        modelo: str | None = None,
        timeout_llm: float = 25.0,
    ) -> None:
        self.settings = self._carregar_yaml(Path(settings_path))
        paths_cfg = self.settings.get("paths") or {}
        sum_cfg = self.settings.get("summarizer") or {}

        self.gold_db_path = Path(gold_db_path or paths_cfg.get("duckdb_path", "data/gold/monitor.duckdb"))
        self.silver_dir = Path(silver_dir or paths_cfg.get("silver_dir", "data/silver"))
        self.glossario_path = Path(
            glossario_path or paths_cfg.get("glossario_path", "config/glossary.yaml")
        )
        self.silver_dir.mkdir(parents=True, exist_ok=True)
        self.timeout_llm = timeout_llm

        self.gemini_api_key = os.getenv("GEMINI_API_KEY", "").strip()
        self.openai_api_key = os.getenv("OPENAI_API_KEY", "").strip()
        self.openai_base_url = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1").rstrip("/")

        self.provedor_ativo, self.modelo_ativo = self._resolver_provedor(
            provedor=provedor,
            modelo_override=modelo,
            sum_cfg=sum_cfg,
        )

    @staticmethod
    def _carregar_yaml(path: Path) -> dict[str, Any]:
        if not path.exists():
            return {}
        return yaml.safe_load(path.read_text(encoding="utf-8")) or {}

    def _resolver_provedor(
        self,
        provedor: ProvedorLLM,
        modelo_override: str | None,
        sum_cfg: dict[str, Any],
    ) -> tuple[str, str | None]:
        if provedor == "none":
            return "deterministico", None

        if provedor == "gemini" or (provedor == "auto" and self.gemini_api_key):
            if not self.gemini_api_key:
                logger.warning("GEMINI_API_KEY ausente; operando em modo determinístico.")
                return "deterministico", None
            modelo = modelo_override or str(sum_cfg.get("modelo_gemini", "gemini-2.5-flash"))
            return "gemini", modelo

        if provedor == "openai" or (provedor == "auto" and self.openai_api_key):
            if not self.openai_api_key:
                logger.warning("OPENAI_API_KEY ausente; operando em modo determinístico.")
                return "deterministico", None
            modelo = modelo_override or str(sum_cfg.get("modelo_openai", "gpt-4o-mini"))
            return "openai", modelo

        return "deterministico", None

    @staticmethod
    def _criar_tabela(con: duckdb.DuckDBPyConnection) -> None:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS fato_ato_enriquecimento (
                ato_id VARCHAR PRIMARY KEY,
                hash_ementa VARCHAR NOT NULL,
                titulo_amigavel VARCHAR,
                resumo_cidadao VARCHAR,
                palavras_chave VARCHAR[],
                notas_glossario JSON,
                modelo_llm VARCHAR,
                gerado_em TIMESTAMP
            );
            """
        )

    @staticmethod
    def _montar_prompt(
        rotulo: str,
        casa: str,
        ementa: str,
        temas: list[str],
        contexto_votacoes: str,
    ) -> str:
        temas_str = ", ".join(temas[:5]) if temas else "Não classificado"
        return (
            "Você traduz proposições legislativas brasileiras para linguagem simples, "
            "neutra, factual e acessível a qualquer cidadão.\n"
            "Retorne APENAS um JSON válido com exatamente as chaves:\n"
            '  "titulo_amigavel": string curta (máximo 90 caracteres) explicando o tema sem juridiquês,\n'
            '  "resumo_cidadao": string com 2 a 3 frases explicando o que muda na prática para a população,\n'
            '  "palavras_chave": lista com 3 a 6 termos simples em português minúsculo para busca.\n\n'
            f"Proposição: {rotulo}\n"
            f"Casa: {casa}\n"
            f"Temas oficiais: {temas_str}\n"
            f"Ementa oficial: {ementa}\n"
            f"Movimentação/votação recente: {contexto_votacoes or 'Sem votação recente'}\n"
        )

    @staticmethod
    def _extrair_json_resposta(texto: str) -> dict[str, Any]:
        limpo = texto.strip()
        if limpo.startswith("```"):
            limpo = re.sub(r"^```(?:json)?\s*|\s*```$", "", limpo, flags=re.IGNORECASE | re.DOTALL)
        try:
            return json.loads(limpo)
        except json.JSONDecodeError:
            m = _RE_JSON_BLOCO.search(limpo)
            if not m:
                raise
            return json.loads(m.group(0))

    def _chamar_llm(
        self,
        client: httpx.Client,
        prompt: str,
    ) -> SaidaEnriquecimentoCidadao:
        if self.provedor_ativo == "gemini" and self.modelo_ativo:
            url = (
                f"[https://generativelanguage.googleapis.com/v1beta/models/](https://generativelanguage.googleapis.com/v1beta/models/)"
                f"{self.modelo_ativo}:generateContent"
            )
            resp = client.post(
                url,
                params={"key": self.gemini_api_key},
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {
                        "temperature": 0.2,
                        "responseMimeType": "application/json",
                    },
                },
            )
            resp.raise_for_status()
            data = resp.json()
            raw_text = data["candidates"][0]["content"]["parts"][0]["text"]
            parsed = self._extrair_json_resposta(raw_text)
            return SaidaEnriquecimentoCidadao.model_validate(parsed)

        if self.provedor_ativo == "openai" and self.modelo_ativo:
            url = f"{self.openai_base_url}/chat/completions"
            resp = client.post(
                url,
                headers={"Authorization": f"Bearer {self.openai_api_key}"},
                json={
                    "model": self.modelo_ativo,
                    "temperature": 0.2,
                    "response_format": {"type": "json_object"},
                    "messages": [
                        {
                            "role": "system",
                            "content": "Responda apenas com JSON válido em português brasileiro.",
                        },
                        {"role": "user", "content": prompt},
                    ],
                },
            )
            resp.raise_for_status()
            data = resp.json()
            raw_text = data["choices"][0]["message"]["content"]
            parsed = self._extrair_json_resposta(raw_text)
            return SaidaEnriquecimentoCidadao.model_validate(parsed)

        raise RuntimeError(f"Provedor LLM não configurado: {self.provedor_ativo}")

    def _buscar_atos_elegiveis(self, con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
        """Busca atos com alerta ou votação, priorizados por severidade e recência."""
        rows = con.execute(
            """
            WITH alertas_agg AS (
                SELECT
                    ato_id,
                    MAX(
                        CASE severidade
                            WHEN 'CRITICA' THEN 4
                            WHEN 'ALTA' THEN 3
                            WHEN 'MEDIA' THEN 2
                            WHEN 'BAIXA' THEN 1
                            ELSE 0
                        END
                    ) AS peso_sev,
                    LIST(DISTINCT palavra_chave) FILTER (WHERE palavra_chave IS NOT NULL) AS palavras_alerta
                FROM fato_alerta
                WHERE ato_id IS NOT NULL
                GROUP BY ato_id
            ),
            votacoes_vinc AS (
                SELECT
                    COALESCE(vp.ato_id, v.ato_id) AS ato_id,
                    MAX(v.data_votacao) AS ultima_votacao,
                    STRING_AGG(DISTINCT LEFT(v.descricao, 240), ' | ') AS contexto_votacoes
                FROM fato_votacao v
                LEFT JOIN fato_votacao_proposicao vp ON vp.votacao_id = v.votacao_id
                WHERE COALESCE(vp.ato_id, v.ato_id) IS NOT NULL
                GROUP BY 1
            ),
            temas_agg AS (
                SELECT
                    ato_id,
                    LIST(DISTINCT tema_nome) FILTER (WHERE tema_nome IS NOT NULL) AS temas_oficiais
                FROM fato_ato_tema
                WHERE origem IN ('CAMARA_OFICIAL', 'SENADO_OFICIAL')
                GROUP BY ato_id
            )
            SELECT
                a.ato_id,
                a.tipo_ato,
                a.numero,
                a.ano,
                a.casa_legislativa,
                a.ementa,
                COALESCE(al.peso_sev, 0) AS peso_sev,
                COALESCE(vv.ultima_votacao, a.data_publicacao) AS data_ref,
                al.palavras_alerta,
                t.temas_oficiais,
                vv.contexto_votacoes,
                e.hash_ementa AS hash_cache,
                e.modelo_llm AS modelo_cache
            FROM fato_ato_legislativo a
            LEFT JOIN alertas_agg al ON al.ato_id = a.ato_id
            LEFT JOIN votacoes_vinc vv ON vv.ato_id = a.ato_id
            LEFT JOIN temas_agg t ON t.ato_id = a.ato_id
            LEFT JOIN fato_ato_enriquecimento e ON e.ato_id = a.ato_id
            WHERE (al.ato_id IS NOT NULL OR vv.ato_id IS NOT NULL)
              AND COALESCE(TRIM(a.ementa), '') <> ''
            ORDER BY
                peso_sev DESC,
                data_ref DESC NULLS LAST,
                a.ato_id ASC
            """
        ).fetchall()

        chaves = [
            "ato_id",
            "tipo_ato",
            "numero",
            "ano",
            "casa_legislativa",
            "ementa",
            "peso_sev",
            "data_ref",
            "palavras_alerta",
            "temas_oficiais",
            "contexto_votacoes",
            "hash_cache",
            "modelo_cache",
        ]
        return [dict(zip(chaves, r)) for r in rows]

    def executar(
        self,
        limite: int = 50,
        forcar: bool = False,
        upgrade_llm: bool = False,
        dry_run: bool = False,
    ) -> ResumoExecucaoSummarizer:
        """Executa enriquecimento em lote com cache persistente em DuckDB e Parquet Silver."""
        usar_llm = self.provedor_ativo in {"gemini", "openai"} and self.modelo_ativo is not None

        with duckdb.connect(str(self.gold_db_path)) as con:
            self._criar_tabela(con)
            elegiveis = self._buscar_atos_elegiveis(con)

            pendentes: list[dict[str, Any]] = []
            pulados_cache = 0

            for item in elegiveis:
                rotulo = _formatar_rotulo(item["tipo_ato"], item["numero"], item["ano"])
                hash_atual = _calcular_hash_ementa(rotulo, item["ementa"] or "")
                item["rotulo"] = rotulo
                item["hash_atual"] = hash_atual

                cache_valido = item["hash_cache"] == hash_atual
                precisa_upgrade = upgrade_llm and usar_llm and item["modelo_cache"] is None

                if cache_valido and not forcar and not precisa_upgrade:
                    pulados_cache += 1
                    continue

                pendentes.append(item)

            lote = pendentes[:limite] if limite is not None and limite >= 0 else pendentes
            logger.info(
                "Summarizer | provedor=%s (%s) | elegíveis=%d | cache_hit=%d | pendentes=%d | lote=%d",
                self.provedor_ativo,
                self.modelo_ativo or "regras",
                len(elegiveis),
                pulados_cache,
                len(pendentes),
                len(lote),
            )

            gerados_llm = 0
            gerados_det = 0
            falhas_llm = 0
            linhas_upsert: list[tuple[Any, ...]] = []
            agora = _utc_now_iso()

            with httpx.Client(timeout=self.timeout_llm) as client:
                for item in lote:
                    temas = list(item["temas_oficiais"] or [])
                    palavras_alerta = list(item["palavras_alerta"] or [])
                    contexto_vot = str(item["contexto_votacoes"] or "")[:600]

                    saida: SaidaEnriquecimentoCidadao | None = None
                    modelo_usado: str | None = None

                    if usar_llm:
                        prompt = self._montar_prompt(
                            rotulo=item["rotulo"],
                            casa=item["casa_legislativa"] or "Congresso Nacional",
                            ementa=item["ementa"] or "",
                            temas=temas,
                            contexto_votacoes=contexto_vot,
                        )
                        try:
                            saida = self._chamar_llm(client, prompt)
                            modelo_usado = f"{self.provedor_ativo}:{self.modelo_ativo}"
                            gerados_llm += 1
                        except Exception as exc:
                            falhas_llm += 1
                            logger.warning(
                                "Falha LLM em %s (%s); aplicando fallback determinístico.",
                                item["ato_id"],
                                exc,
                            )

                    if saida is None:
                        saida = gerar_enriquecimento_deterministico(
                            rotulo=item["rotulo"],
                            tipo_ato=item["tipo_ato"],
                            casa_legislativa=item["casa_legislativa"],
                            ementa=item["ementa"] or "",
                            temas_oficiais=temas,
                            palavras_alerta=palavras_alerta,
                        )
                        modelo_usado = None
                        gerados_det += 1

                    # Aplica glossário determinístico sobre rótulo + ementa + ritos de votação
                    texto_glossario = " | ".join(
                        p for p in (item["rotulo"], contexto_vot, item["ementa"] or "") if p
                    )
                    notas = detectar_termos_glossario(
                        texto=texto_glossario,
                        glossario_path=self.glossario_path,
                        limite=8,
                    )
                    notas_json = json.dumps([n.model_dump() for n in notas], ensure_ascii=False)

                    linhas_upsert.append(
                        (
                            item["ato_id"],
                            item["hash_atual"],
                            saida.titulo_amigavel,
                            saida.resumo_cidadao,
                            saida.palavras_chave,
                            notas_json,
                            modelo_usado,
                            agora,
                        )
                    )

            if linhas_upsert and not dry_run:
                con.executemany(
                    """
                    INSERT OR REPLACE INTO fato_ato_enriquecimento (
                        ato_id,
                        hash_ementa,
                        titulo_amigavel,
                        resumo_cidadao,
                        palavras_chave,
                        notas_glossario,
                        modelo_llm,
                        gerado_em
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    linhas_upsert,
                )

            if not dry_run:
                parquet_path = self.silver_dir / "fato_ato_enriquecimento.parquet"
                con.execute(
                    f"COPY fato_ato_enriquecimento TO '{parquet_path.as_posix()}' (FORMAT PARQUET)"
                )

            total_banco = int(
                con.execute("SELECT COUNT(*) FROM fato_ato_enriquecimento").fetchone()[0]
            )

        resumo = ResumoExecucaoSummarizer(
            elegiveis_encontrados=len(elegiveis),
            pulados_cache=pulados_cache,
            processados_lote=len(lote),
            gerados_via_llm=gerados_llm,
            gerados_deterministico=gerados_det,
            falhas_llm_fallback=falhas_llm,
            total_enriquecidos_banco=total_banco,
            provedor_ativo=self.provedor_ativo,
        )
        logger.info("Summarizer concluído | %s", resumo.model_dump())
        return resumo


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Enriquecimento cidadão de proposições (Linguagem Simples + Cache DuckDB)"
    )
    parser.add_argument("--settings", type=str, default="config/settings.yaml")
    parser.add_argument("--limite", type=int, default=50, help="Máximo de atos processados por execução")
    parser.add_argument("--todos", action="store_true", help="Processa todos os atos pendentes sem limite")
    parser.add_argument("--sem-llm", action="store_true", help="Força modo determinístico (zero chamadas de API)")
    parser.add_argument(
        "--provedor",
        choices=["auto", "gemini", "openai", "none"],
        default="auto",
        help="Provedor LLM (auto usa GEMINI_API_KEY ou OPENAI_API_KEY se presentes)",
    )
    parser.add_argument("--modelo", type=str, default=None, help="Override do nome do modelo LLM")
    parser.add_argument("--forcar", action="store_true", help="Reprocessa mesmo com hash_ementa igual no cache")
    parser.add_argument(
        "--upgrade-llm",
        action="store_true",
        help="Reprocessa com LLM registros que ainda estão apenas no modo determinístico",
    )
    parser.add_argument("--dry-run", action="store_true", help="Simula sem gravar no DuckDB/Silver")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    provedor: ProvedorLLM = "none" if args.sem_llm else args.provedor
    summarizer = LegislativeSummarizer(
        settings_path=args.settings,
        provedor=provedor,
        modelo=args.modelo,
    )
    res = summarizer.executar(
        limite=-1 if args.todos else args.limite,
        forcar=args.forcar,
        upgrade_llm=args.upgrade_llm,
        dry_run=args.dry_run,
    )
    print(json.dumps(res.model_dump(), ensure_ascii=False, indent=2))