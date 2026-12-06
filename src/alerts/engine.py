"""Motor de alertas legislativos (Camada Gold -> Notificações).

Avalia atos legislativos (fato_ato_legislativo) e votações contextualizadas
com suas proposições vinculadas (fato_votacao + fato_votacao_proposicao +
fato_ato_legislativo) contra as regras temáticas de config/keywords.yaml.

Persiste alertas de forma idempotente em fato_alerta, registra categorias
detectadas em fato_ato_tema (origem='KEYWORD_ENGINE'), sincroniza os Parquets
na Silver e dispara notificações para alertas pendentes acima da severidade mínima.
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
from typing import Any

import duckdb
import httpx
import yaml
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("alerts.engine")

ORDEM_SEVERIDADE: dict[str, int] = {
    "BAIXA": 1,
    "MEDIA": 2,
    "ALTA": 3,
    "CRITICA": 4,
}

CATEGORIA_NOMES_PADRAO: dict[str, str] = {
    "constitucional_urgencia": "Constitucional e Urgência",
    "orcamento_tributos": "Orçamento e Tributos",
    "saude_educacao": "Saúde e Educação",
    "seguranca_justica": "Segurança e Justiça",
    "tecnologia_economia": "Tecnologia e Economia",
    "meio_ambiente_infraestrutura": "Meio Ambiente e Infraestrutura",
    "foco_regional_mg": "Foco Regional (MG)",
}

_RE_SLUG_INVALIDO = re.compile(r"[^a-z0-9]+")


class RegraKeyword(BaseModel):
    """Regra compilada para busca de um termo dentro de uma categoria."""

    categoria: str
    categoria_nome: str
    categoria_slug: str
    severidade: str
    termo_original: str
    termo_normalizado: str


class AlertaGerado(BaseModel):
    """Registro canônico correspondente à tabela fato_alerta."""

    alerta_id: str
    ato_id: str | None = None
    votacao_id: str | None = None
    codigo_ibge: str = "BR"
    palavra_chave: str
    categoria: str
    severidade: str
    trecho: str
    criado_em: str
    enviado: bool = False


class ResumoExecucaoAlertas(BaseModel):
    """Resumo estruturado da execução do motor de alertas."""

    regras_carregadas: int = Field(..., ge=0)
    atos_avaliados: int = Field(..., ge=0)
    votacoes_avaliadas: int = Field(..., ge=0)
    votacoes_com_contexto_ato: int = Field(0, ge=0)
    novos_alertas_inseridos: int = Field(..., ge=0)
    temas_keyword_registrados: int = Field(0, ge=0)
    alertas_notificados: int = Field(..., ge=0)
    total_alertas_banco: int = Field(..., ge=0)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _limpar_espacos(texto: str | None) -> str:
    return " ".join((texto or "").split())


def _normalizar_texto(texto: str) -> str:
    """Remove acentos e converte para minúsculas preservando alinhamento por caractere."""
    nfd = unicodedata.normalize("NFD", texto)
    sem_acentos = "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn")
    return sem_acentos.lower()


def _slugify(texto: str) -> str:
    normalizado = unicodedata.normalize("NFKD", (texto or "").strip().lower())
    sem_acentos = normalizado.encode("ascii", "ignore").decode("ascii")
    return _RE_SLUG_INVALIDO.sub("-", sem_acentos).strip("-")


def _formatar_rotulo_ato(tipo_ato: str | None, numero: str | None, ano: int | None) -> str:
    tipo = (tipo_ato or "").strip()
    num = str(numero).strip() if numero is not None and str(numero).strip() else ""
    ano_str = str(ano).strip() if ano is not None else ""
    if tipo and num and ano_str:
        return f"{tipo} {num}/{ano_str}"
    if tipo and num:
        return f"{tipo} {num}"
    return tipo


def _extrair_trecho(texto_limpo: str, match_start: int, match_end: int, janela: int = 120) -> str:
    """Extrai um recorte legível ao redor do termo encontrado."""
    if len(texto_limpo) <= janela * 2:
        return texto_limpo
    inicio = max(0, match_start - janela)
    fim = min(len(texto_limpo), match_end + janela)
    prefixo = "..." if inicio > 0 else ""
    sufixo = "..." if fim < len(texto_limpo) else ""
    return f"{prefixo}{texto_limpo[inicio:fim].strip()}{sufixo}"


def _truncar(texto: str, max_chars: int = 220) -> str:
    if len(texto) <= max_chars:
        return texto
    return texto[: max_chars - 3].rstrip() + "..."


def _gerar_alerta_id(origem_chave: str, categoria: str, termo: str) -> str:
    base = f"{origem_chave}|{categoria}|{termo.lower()}".encode("utf-8")
    return f"ALT-{hashlib.sha256(base).hexdigest()[:16].upper()}"


class AlertEngine:
    """Motor de detecção, persistência e envio de alertas legislativos."""

    def __init__(
        self,
        settings_path: Path | str = Path("config/settings.yaml"),
        keywords_path: Path | str | None = None,
        gold_db_path: Path | str | None = None,
        silver_dir: Path | str | None = None,
    ) -> None:
        self.settings = self._carregar_yaml(Path(settings_path))
        paths_cfg = self.settings.get("paths") or {}
        alertas_cfg = self.settings.get("alertas") or {}

        self.keywords_path = Path(keywords_path or paths_cfg.get("keywords_path", "config/keywords.yaml"))
        self.gold_db_path = Path(gold_db_path or paths_cfg.get("duckdb_path", "data/gold/monitor.duckdb"))
        self.silver_dir = Path(silver_dir or paths_cfg.get("silver_dir", "data/silver"))
        self.silver_dir.mkdir(parents=True, exist_ok=True)

        self.habilitado: bool = bool(alertas_cfg.get("habilitado", True))
        self.severidade_minima: str = str(alertas_cfg.get("severidade_minima_notificacao", "MEDIA")).upper()
        canais = alertas_cfg.get("canais") or {}
        self.canal_console: bool = bool(canais.get("console", True))
        self.webhook_env_var: str = str(canais.get("webhook_env_var", "MONITOR_WEBHOOK_URL"))

        self.regras: list[tuple[RegraKeyword, re.Pattern[str]]] = self._carregar_regras()

    @staticmethod
    def _carregar_yaml(path: Path) -> dict[str, Any]:
        if not path.exists():
            logger.warning("Arquivo YAML não encontrado (%s); usando padrões.", path)
            return {}
        return yaml.safe_load(path.read_text(encoding="utf-8")) or {}

    def _carregar_regras(self) -> list[tuple[RegraKeyword, re.Pattern[str]]]:
        raw = self._carregar_yaml(self.keywords_path)
        regras: list[tuple[RegraKeyword, re.Pattern[str]]] = []

        for categoria, bloco in raw.items():
            if not isinstance(bloco, dict):
                continue
            cat_str = str(categoria).strip()
            cat_nome = str(
                bloco.get("nome_exibicao")
                or CATEGORIA_NOMES_PADRAO.get(cat_str)
                or cat_str.replace("_", " ").title()
            ).strip()
            cat_slug = _slugify(cat_nome) or _slugify(cat_str)

            severidade = str(bloco.get("severidade", "MEDIA")).upper()
            if severidade not in ORDEM_SEVERIDADE:
                severidade = "MEDIA"

            termos = bloco.get("termos") or []
            for termo in termos:
                termo_str = str(termo).strip()
                if not termo_str:
                    continue
                termo_norm = _normalizar_texto(termo_str)
                padrao = re.compile(rf"(?<!\w){re.escape(termo_norm)}(?!\w)")
                regras.append(
                    (
                        RegraKeyword(
                            categoria=cat_str,
                            categoria_nome=cat_nome,
                            categoria_slug=cat_slug,
                            severidade=severidade,
                            termo_original=termo_str,
                            termo_normalizado=termo_norm,
                        ),
                        padrao,
                    )
                )
        return regras

    @staticmethod
    def _registrar_tema_keyword(
        temas_acc: dict[tuple[str, str, str], dict[str, Any]],
        ato_ids: list[str],
        regra: RegraKeyword,
    ) -> None:
        peso = ORDEM_SEVERIDADE.get(regra.severidade, 2)
        for ato_id in ato_ids:
            if not ato_id:
                continue
            chave = (ato_id, regra.categoria_slug, "KEYWORD_ENGINE")
            atual = temas_acc.get(chave)
            if atual is None or peso > (atual.get("relevancia") or 0):
                temas_acc[chave] = {
                    "ato_id": ato_id,
                    "tema_codigo": regra.categoria,
                    "tema_nome": regra.categoria_nome,
                    "tema_slug": regra.categoria_slug,
                    "origem": "KEYWORD_ENGINE",
                    "relevancia": peso,
                }

    def _avaliar_ato(
        self,
        ato_id: str,
        codigo_ibge: str,
        rotulo_ato: str,
        ementa: str,
        temas_acc: dict[tuple[str, str, str], dict[str, Any]],
    ) -> list[AlertaGerado]:
        ementa_limpa = _limpar_espacos(ementa)
        if not ementa_limpa:
            return []

        texto_norm = _normalizar_texto(ementa_limpa)
        agora = _utc_now_iso()
        origem_chave = f"ATO:{ato_id}"
        encontrados: list[AlertaGerado] = []

        for regra, padrao in self.regras:
            match = padrao.search(texto_norm)
            if not match:
                continue
            trecho_base = _extrair_trecho(ementa_limpa, match.start(), match.end())
            trecho = f"[{rotulo_ato}] {trecho_base}" if rotulo_ato else trecho_base
            encontrados.append(
                AlertaGerado(
                    alerta_id=_gerar_alerta_id(origem_chave, regra.categoria, regra.termo_original),
                    ato_id=ato_id,
                    votacao_id=None,
                    codigo_ibge=codigo_ibge or "BR",
                    palavra_chave=regra.termo_original,
                    categoria=regra.categoria,
                    severidade=regra.severidade,
                    trecho=trecho,
                    criado_em=agora,
                    enviado=False,
                )
            )
            self._registrar_tema_keyword(temas_acc, [ato_id], regra)

        return encontrados

    def _avaliar_votacao_contextualizada(
        self,
        votacao_id: str,
        codigo_ibge: str,
        descricao: str,
        atos_vinculados: list[dict[str, str]],
        temas_acc: dict[tuple[str, str, str], dict[str, Any]],
    ) -> list[AlertaGerado]:
        """Avalia votação combinando descrição do rito + ementas das proposições vinculadas."""
        desc_limpa = _limpar_espacos(descricao)
        atos_com_ementa = [a for a in atos_vinculados if a.get("ementa")]

        # Seleciona proposição principal (prioriza a primeira que tem ementa)
        ato_principal = atos_com_ementa[0] if atos_com_ementa else (atos_vinculados[0] if atos_vinculados else None)
        ato_id_principal = ato_principal["ato_id"] if ato_principal else None
        rotulo_principal = ato_principal.get("rotulo", "") if ato_principal else ""
        ementa_principal = ato_principal.get("ementa", "") if ato_principal else ""

        partes_contexto: list[str] = []
        if desc_limpa:
            partes_contexto.append(desc_limpa)
        for ato in atos_com_ementa[:3]:
            efeito = ato.get("descricao_efeito", "")
            bloco = " - ".join(p for p in (ato.get("rotulo", ""), efeito, ato.get("ementa", "")) if p)
            if bloco:
                partes_contexto.append(bloco)

        if not partes_contexto:
            return []

        desc_norm = _normalizar_texto(desc_limpa) if desc_limpa else ""
        ementas_concat = " | ".join(a["ementa"] for a in atos_com_ementa[:3])
        ementas_norm = _normalizar_texto(ementas_concat) if ementas_concat else ""

        agora = _utc_now_iso()
        origem_chave = f"VOT:{votacao_id}"
        todos_ato_ids = list(dict.fromkeys(a["ato_id"] for a in atos_vinculados if a.get("ato_id")))
        encontrados: list[AlertaGerado] = []

        for regra, padrao in self.regras:
            match_desc = padrao.search(desc_norm) if desc_norm else None
            match_ementa = padrao.search(ementas_norm) if (not match_desc and ementas_norm) else None
            if not match_desc and not match_ementa:
                continue

            prefixo = f"[{rotulo_principal}] " if rotulo_principal else ""
            if match_desc:
                trecho_voto = _extrair_trecho(desc_limpa, match_desc.start(), match_desc.end(), janela=100)
                if ementa_principal:
                    trecho = f"{prefixo}{trecho_voto} | Projeto: {_truncar(ementa_principal, 220)}"
                else:
                    trecho = f"{prefixo}{trecho_voto}"
            else:
                assert match_ementa is not None
                trecho_ementa = _extrair_trecho(ementas_concat, match_ementa.start(), match_ementa.end(), janela=110)
                if desc_limpa:
                    trecho = f"{prefixo}{_truncar(desc_limpa, 130)} | Projeto: {trecho_ementa}"
                else:
                    trecho = f"{prefixo}{trecho_ementa}"

            encontrados.append(
                AlertaGerado(
                    alerta_id=_gerar_alerta_id(origem_chave, regra.categoria, regra.termo_original),
                    ato_id=ato_id_principal,
                    votacao_id=votacao_id,
                    codigo_ibge=codigo_ibge or "BR",
                    palavra_chave=regra.termo_original,
                    categoria=regra.categoria,
                    severidade=regra.severidade,
                    trecho=trecho,
                    criado_em=agora,
                    enviado=False,
                )
            )
            self._registrar_tema_keyword(temas_acc, todos_ato_ids, regra)

        return encontrados

    @staticmethod
    def _garantir_tabelas_auxiliares(con: duckdb.DuckDBPyConnection) -> None:
        con.execute(
            """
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
            """
        )

    @staticmethod
    def _inserir_ignore_lote(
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
            con.register("_tmp_alerts_batch", arrow_tbl)
            try:
                con.execute(
                    f"INSERT OR IGNORE INTO {tabela} ({cols_sql}) SELECT {cols_sql} FROM _tmp_alerts_batch"
                )
            finally:
                con.unregister("_tmp_alerts_batch")
        except Exception as exc:
            logger.debug("Fallback para executemany em %s (%s)", tabela, exc)
            placeholders = ", ".join(["?"] * len(colunas))
            linhas = [tuple(r.get(c) for c in colunas) for r in registros]
            con.executemany(
                f"INSERT OR IGNORE INTO {tabela} ({cols_sql}) VALUES ({placeholders})",
                linhas,
            )

    def _despachar_notificacoes(
        self,
        pendentes: list[dict[str, Any]],
        dry_run: bool = False,
        limite_console: int = 10,
    ) -> list[str]:
        """Notifica alertas pendentes acima da severidade mínima e retorna os IDs enviados."""
        nivel_min = ORDEM_SEVERIDADE.get(self.severidade_minima, 2)
        elegiveis = [
            al for al in pendentes if ORDEM_SEVERIDADE.get(al["severidade"], 1) >= nivel_min
        ]
        if not elegiveis:
            return []

        if self.canal_console:
            logger.info(
                "Exibindo %d de %d alertas elegíveis (severidade >= %s):",
                min(len(elegiveis), limite_console),
                len(elegiveis),
                self.severidade_minima,
            )
            for al in elegiveis[:limite_console]:
                ref = al["votacao_id"] or al["ato_id"]
                print(
                    f"[{al['severidade']}] ({al['categoria']} | termo='{al['palavra_chave']}' | "
                    f"IBGE={al['codigo_ibge']} | ref={ref})\n  -> {al['trecho']}"
                )

        webhook_url = os.getenv(self.webhook_env_var, "").strip()
        if webhook_url and not dry_run:
            self._enviar_webhook(webhook_url, elegiveis)

        return [al["alerta_id"] for al in elegiveis]

    def _enviar_webhook(self, url: str, alertas: list[dict[str, Any]]) -> None:
        """Envia lote resumido para webhook externo (Slack/Discord/Teams compatível)."""
        linhas = [
            f"- [{a['severidade']}] **{a['categoria']}** (`{a['palavra_chave']}` | {a['codigo_ibge']}): "
            f"{a['trecho'][:160]}"
            for a in alertas[:15]
        ]
        if len(alertas) > 15:
            linhas.append(f"... e mais {len(alertas) - 15} alertas no banco Gold.")

        payload = {
            "text": f"Monitor Dados Públicos: {len(alertas)} novos alertas detectados\n" + "\n".join(linhas),
            "total": len(alertas),
            "alertas": alertas[:15],
        }
        try:
            resp = httpx.post(url, json=payload, timeout=15.0)
            resp.raise_for_status()
            logger.info("Webhook disparado com sucesso (%d alertas).", len(alertas))
        except Exception as exc:
            logger.error("Falha ao enviar notificação via webhook: %s", exc)

    def executar(
        self,
        dry_run: bool = False,
        reprocessar: bool = False,
        limite_console: int = 10,
    ) -> ResumoExecucaoAlertas:
        """Executa detecção completa, persiste na Gold/Silver e dispara notificações."""
        if not self.habilitado:
            logger.info("Motor de alertas desabilitado em config/settings.yaml.")
            return ResumoExecucaoAlertas(
                regras_carregadas=len(self.regras),
                atos_avaliados=0,
                votacoes_avaliadas=0,
                votacoes_com_contexto_ato=0,
                novos_alertas_inseridos=0,
                temas_keyword_registrados=0,
                alertas_notificados=0,
                total_alertas_banco=0,
            )

        with duckdb.connect(str(self.gold_db_path)) as con:
            self._garantir_tabelas_auxiliares(con)

            if reprocessar and not dry_run:
                logger.info("Limpando fato_alerta e temas KEYWORD_ENGINE (--reprocessar).")
                con.execute("DELETE FROM fato_alerta")
                con.execute("DELETE FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'")

            # 1. Atos legislativos
            atos = con.execute(
                """
                SELECT ato_id, codigo_ibge, tipo_ato, numero, ano, ementa
                FROM fato_ato_legislativo
                """
            ).fetchall()

            # 2. Votações enriquecidas com proposições vinculadas (LEFT JOIN N:N)
            votacoes_rows = con.execute(
                """
                SELECT
                    v.votacao_id,
                    COALESCE(vp.ato_id, v.ato_id) AS ato_id_vinculado,
                    v.codigo_ibge,
                    v.descricao,
                    vp.descricao_efeito,
                    a.tipo_ato,
                    a.numero,
                    a.ano,
                    a.ementa
                FROM fato_votacao v
                LEFT JOIN fato_votacao_proposicao vp ON vp.votacao_id = v.votacao_id
                LEFT JOIN fato_ato_legislativo a ON a.ato_id = COALESCE(vp.ato_id, v.ato_id)
                """
            ).fetchall()

            votacoes_por_id: dict[str, dict[str, Any]] = {}
            for (
                vot_id,
                ato_id_vinc,
                cod_ibge,
                descricao,
                desc_efeito,
                tipo_ato,
                numero,
                ano,
                ementa,
            ) in votacoes_rows:
                entry = votacoes_por_id.setdefault(
                    vot_id,
                    {
                        "votacao_id": vot_id,
                        "codigo_ibge": cod_ibge or "BR",
                        "descricao": descricao or "",
                        "atos": [],
                        "_atos_vistos": set(),
                    },
                )
                if ato_id_vinc and ato_id_vinc not in entry["_atos_vistos"]:
                    entry["_atos_vistos"].add(ato_id_vinc)
                    entry["atos"].append(
                        {
                            "ato_id": ato_id_vinc,
                            "rotulo": _formatar_rotulo_ato(tipo_ato, numero, ano),
                            "ementa": _limpar_espacos(ementa),
                            "descricao_efeito": _limpar_espacos(desc_efeito),
                        }
                    )

            candidatos: list[AlertaGerado] = []
            temas_keyword: dict[tuple[str, str, str], dict[str, Any]] = {}

            for ato_id, cod_ibge, tipo_ato, numero, ano, ementa in atos:
                rotulo = _formatar_rotulo_ato(tipo_ato, numero, ano)
                candidatos.extend(
                    self._avaliar_ato(
                        ato_id=ato_id,
                        codigo_ibge=cod_ibge or "BR",
                        rotulo_ato=rotulo,
                        ementa=ementa or "",
                        temas_acc=temas_keyword,
                    )
                )

            votacoes_com_contexto = 0
            for vot_data in votacoes_por_id.values():
                if any(a.get("ementa") for a in vot_data["atos"]):
                    votacoes_com_contexto += 1
                candidatos.extend(
                    self._avaliar_votacao_contextualizada(
                        votacao_id=vot_data["votacao_id"],
                        codigo_ibge=vot_data["codigo_ibge"],
                        descricao=vot_data["descricao"],
                        atos_vinculados=vot_data["atos"],
                        temas_acc=temas_keyword,
                    )
                )

            # Deduplicação em memória por alerta_id
            candidatos_unicos = list({a.alerta_id: a for a in candidatos}.values())

            antes_alertas = int(con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0])

            if candidatos_unicos and not dry_run:
                self._inserir_ignore_lote(
                    con,
                    "fato_alerta",
                    [
                        "alerta_id",
                        "ato_id",
                        "votacao_id",
                        "codigo_ibge",
                        "palavra_chave",
                        "categoria",
                        "severidade",
                        "trecho",
                        "criado_em",
                        "enviado",
                    ],
                    [a.model_dump() for a in candidatos_unicos],
                )

            temas_lista = list(temas_keyword.values())
            if temas_lista and not dry_run:
                self._inserir_ignore_lote(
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
                    temas_lista,
                )

            depois_alertas = int(con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0])
            novos = max(0, depois_alertas - antes_alertas) if not dry_run else len(candidatos_unicos)
            total_temas_kw = (
                int(con.execute("SELECT COUNT(*) FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'").fetchone()[0])
                if not dry_run
                else len(temas_lista)
            )

            if dry_run:
                pendentes = [a.model_dump() for a in candidatos_unicos]
            else:
                cols = [
                    "alerta_id",
                    "ato_id",
                    "votacao_id",
                    "codigo_ibge",
                    "palavra_chave",
                    "categoria",
                    "severidade",
                    "trecho",
                    "criado_em",
                ]
                rows = con.execute(
                    f"""
                    SELECT {", ".join(cols)}
                    FROM fato_alerta
                    WHERE enviado = FALSE
                    ORDER BY
                        CASE severidade
                            WHEN 'CRITICA' THEN 1
                            WHEN 'ALTA' THEN 2
                            WHEN 'MEDIA' THEN 3
                            ELSE 4
                        END,
                        criado_em DESC
                    """
                ).fetchall()
                pendentes = [dict(zip(cols, row)) for row in rows]

            ids_notificados = self._despachar_notificacoes(
                pendentes,
                dry_run=dry_run,
                limite_console=limite_console,
            )

            if ids_notificados and not dry_run:
                con.executemany(
                    "UPDATE fato_alerta SET enviado = TRUE WHERE alerta_id = ?",
                    [(aid,) for aid in ids_notificados],
                )

            if not dry_run:
                alerta_parquet = self.silver_dir / "fato_alerta.parquet"
                temas_parquet = self.silver_dir / "fato_ato_tema.parquet"
                con.execute(f"COPY fato_alerta TO '{alerta_parquet.as_posix()}' (FORMAT PARQUET)")
                con.execute(f"COPY fato_ato_tema TO '{temas_parquet.as_posix()}' (FORMAT PARQUET)")

        resumo = ResumoExecucaoAlertas(
            regras_carregadas=len(self.regras),
            atos_avaliados=len(atos),
            votacoes_avaliadas=len(votacoes_por_id),
            votacoes_com_contexto_ato=votacoes_com_contexto,
            novos_alertas_inseridos=novos,
            temas_keyword_registrados=total_temas_kw,
            alertas_notificados=len(ids_notificados),
            total_alertas_banco=depois_alertas,
        )
        logger.info("Motor de alertas concluído | %s", resumo.model_dump())
        return resumo


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Motor de Alertas Legislativos (Gold)")
    parser.add_argument("--settings", type=str, default="config/settings.yaml")
    parser.add_argument("--dry-run", action="store_true", help="Avalia sem gravar no banco nem enviar webhook")
    parser.add_argument("--reprocessar", action="store_true", help="Limpa fato_alerta e temas KEYWORD_ENGINE antes de reavaliar")
    parser.add_argument("--limite-console", type=int, default=8, help="Máximo de alertas impressos no terminal")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    engine = AlertEngine(settings_path=args.settings)
    resumo = engine.executar(
        dry_run=args.dry_run,
        reprocessar=args.reprocessar,
        limite_console=args.limite_console,
    )
    print("\n--- RESUMO ---")
    print(json.dumps(resumo.model_dump(), ensure_ascii=False, indent=2))