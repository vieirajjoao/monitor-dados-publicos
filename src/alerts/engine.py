"""Motor de alertas legislativos (Camada Gold -> Notificações).

Avalia atos legislativos (fato_ato_legislativo) e votações (fato_votacao)
no DuckDB contra as regras temáticas de config/keywords.yaml, persiste os
alertas de forma idempotente em fato_alerta, sincroniza o Parquet na Silver
e dispara notificações para alertas pendentes acima da severidade mínima.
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


class RegraKeyword(BaseModel):
    """Regra compilada para busca de um termo dentro de uma categoria."""

    categoria: str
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
    novos_alertas_inseridos: int = Field(..., ge=0)
    alertas_notificados: int = Field(..., ge=0)
    total_alertas_banco: int = Field(..., ge=0)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def _normalizar_texto(texto: str) -> str:
    """Remove acentos e converte para minúsculas preservando alinhamento básico."""
    nfd = unicodedata.normalize("NFD", texto)
    sem_acentos = "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn")
    return sem_acentos.lower()


def _extrair_trecho(texto_original: str, match_start: int, match_end: int, janela: int = 120) -> str:
    """Extrai um recorte legível ao redor do termo encontrado."""
    limpo = " ".join(texto_original.split())
    if len(limpo) <= janela * 2:
        return limpo
    inicio = max(0, match_start - janela)
    fim = min(len(limpo), match_end + janela)
    prefixo = "..." if inicio > 0 else ""
    sufixo = "..." if fim < len(limpo) else ""
    return f"{prefixo}{limpo[inicio:fim].strip()}{sufixo}"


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
            severidade = str(bloco.get("severidade", "MEDIA")).upper()
            if severidade not in ORDEM_SEVERIDADE:
                severidade = "MEDIA"
            termos = bloco.get("termos") or []
            for termo in termos:
                termo_str = str(termo).strip()
                if not termo_str:
                    continue
                termo_norm = _normalizar_texto(termo_str)
                # Fronteira de palavra evita matches espúrios dentro de outras palavras
                padrao = re.compile(rf"(?<!\w){re.escape(termo_norm)}(?!\w)")
                regras.append(
                    (
                        RegraKeyword(
                            categoria=str(categoria),
                            severidade=severidade,
                            termo_original=termo_str,
                            termo_normalizado=termo_norm,
                        ),
                        padrao,
                    )
                )
        return regras

    def _avaliar_texto(
        self,
        texto: str,
        codigo_ibge: str,
        ato_id: str | None = None,
        votacao_id: str | None = None,
    ) -> list[AlertaGerado]:
        if not texto:
            return []

        texto_norm = _normalizar_texto(texto)
        agora = _utc_now_iso()
        origem_chave = f"VOT:{votacao_id}" if votacao_id else f"ATO:{ato_id}"
        encontrados: list[AlertaGerado] = []

        for regra, padrao in self.regras:
            match = padrao.search(texto_norm)
            if not match:
                continue
            alerta_id = _gerar_alerta_id(origem_chave, regra.categoria, regra.termo_original)
            trecho = _extrair_trecho(texto, match.start(), match.end())
            encontrados.append(
                AlertaGerado(
                    alerta_id=alerta_id,
                    ato_id=ato_id,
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
        return encontrados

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
                novos_alertas_inseridos=0,
                alertas_notificados=0,
                total_alertas_banco=0,
            )

        with duckdb.connect(str(self.gold_db_path)) as con:
            if reprocessar and not dry_run:
                logger.info("Limpando tabela fato_alerta (--reprocessar).")
                con.execute("DELETE FROM fato_alerta")

            atos = con.execute(
                "SELECT ato_id, codigo_ibge, ementa FROM fato_ato_legislativo"
            ).fetchall()
            votacoes = con.execute(
                "SELECT votacao_id, ato_id, codigo_ibge, descricao FROM fato_votacao"
            ).fetchall()

            candidatos: list[AlertaGerado] = []
            for ato_id, cod_ibge, ementa in atos:
                candidatos.extend(
                    self._avaliar_texto(
                        texto=ementa or "",
                        codigo_ibge=cod_ibge or "BR",
                        ato_id=ato_id,
                    )
                )

            for vot_id, ato_id, cod_ibge, descricao in votacoes:
                candidatos.extend(
                    self._avaliar_texto(
                        texto=descricao or "",
                        codigo_ibge=cod_ibge or "BR",
                        ato_id=ato_id,
                        votacao_id=vot_id,
                    )
                )

            antes = int(con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0])

            if candidatos and not dry_run:
                con.executemany(
                    """
                    INSERT OR IGNORE INTO fato_alerta (
                        alerta_id, ato_id, votacao_id, codigo_ibge,
                        palavra_chave, categoria, severidade, trecho, criado_em, enviado
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            a.alerta_id,
                            a.ato_id,
                            a.votacao_id,
                            a.codigo_ibge,
                            a.palavra_chave,
                            a.categoria,
                            a.severidade,
                            a.trecho,
                            a.criado_em,
                            a.enviado,
                        )
                        for a in candidatos
                    ],
                )

            depois = int(con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0])
            novos = max(0, depois - antes) if not dry_run else len(candidatos)

            # Busca alertas ainda não enviados para despacho
            if dry_run:
                pendentes = [a.model_dump() for a in candidatos]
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
                con.execute(f"COPY fato_alerta TO '{alerta_parquet.as_posix()}' (FORMAT PARQUET)")

        resumo = ResumoExecucaoAlertas(
            regras_carregadas=len(self.regras),
            atos_avaliados=len(atos),
            votacoes_avaliadas=len(votacoes),
            novos_alertas_inseridos=novos,
            alertas_notificados=len(ids_notificados),
            total_alertas_banco=depois,
        )
        logger.info("Motor de alertas concluído | %s", resumo.model_dump())
        return resumo


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Motor de Alertas Legislativos (Gold)")
    parser.add_argument("--settings", type=str, default="config/settings.yaml")
    parser.add_argument("--dry-run", action="store_true", help="Avalia sem gravar no banco nem enviar webhook")
    parser.add_argument("--reprocessar", action="store_true", help="Limpa fato_alerta antes de reavaliar")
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