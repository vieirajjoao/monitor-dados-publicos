"""Orquestrador único da pipeline Medallion com atualização atômica segura.

Lê `config/settings.yaml` e executa sequencialmente:
    Ingestão Bronze (com isolamento de falha por fonte)
    -> DataNormalizer
    -> GeoEnricher
    -> AlertEngine
    -> LegislativeSummarizer
    -> atualizar_views_gold

Para coexistir com a API FastAPI (`read_only=True`), todas as gravações no
DuckDB ocorrem em um banco temporário (`monitor.duckdb.tmp`, inicializado com
cópia do banco atual quando existente para preservar `fato_ato_enriquecimento`,
`fato_alerta` e temas `KEYWORD_ENGINE`), seguido de `CHECKPOINT`, validação
`read_only=True`, troca atômica via `os.replace` e remoção garantida de
eventual `.wal` órfão no destino.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import time
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

import duckdb
import yaml
from pydantic import BaseModel, Field

from src.alerts.engine import AlertEngine
from src.ingestion.base_estadual import StateCollectorRegistry
from src.ingestion.camara import CamaraCollector, _extrair_ids_eventos_previstos
from src.ingestion.ibge_malhas import IBGEMalhasCollector, QualidadeMalha
from src.ingestion.querido_diario import QueridoDiarioCollector
from src.ingestion.senado import SenadoCollector
from src.transform.geo_enrichment import GeoEnricher
from src.transform.gold_views import atualizar_views_gold
from src.transform.normalizer import DataNormalizer
from src.transform.summarizer import LegislativeSummarizer, ProvedorLLM

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("pipeline.orchestrator")

FONTES_DISPONIVEIS: tuple[str, ...] = (
    "ibge",
    "camara",
    "senado",
    "querido_diario",
    "estaduais",
)

StatusExecucao = Literal["ok", "erro", "pulado"]
StatusGeralPipeline = Literal["sucesso", "sucesso_parcial", "falha"]


class ResultadoFonteIngestao(BaseModel):
    """Resultado estruturado da coleta Bronze para uma fonte individual."""

    fonte: str
    status: StatusExecucao
    duracao_ms: float = Field(..., ge=0.0)
    detalhes: dict[str, Any] = Field(default_factory=dict)
    erro_tipo: str | None = None
    erro_mensagem: str | None = None


class ResultadoEtapa(BaseModel):
    """Resultado estruturado de uma etapa de transformação ou servimento Gold."""

    etapa: str
    status: StatusExecucao
    duracao_ms: float = Field(..., ge=0.0)
    metricas: dict[str, Any] = Field(default_factory=dict)
    erro_tipo: str | None = None
    erro_mensagem: str | None = None


class ResumoExecucaoPipeline(BaseModel):
    """Resumo JSON completo da execução do orquestrador único da pipeline."""

    status_geral: StatusGeralPipeline
    iniciado_em: str
    finalizado_em: str
    duracao_total_ms: float = Field(..., ge=0.0)
    settings_path: str
    gold_db_path: str
    troca_atomica_realizada: bool = False
    parametros: dict[str, Any] = Field(default_factory=dict)
    ingestao: list[ResultadoFonteIngestao] = Field(default_factory=list)
    etapas: dict[str, ResultadoEtapa] = Field(default_factory=dict)
    erros: list[dict[str, str]] = Field(default_factory=list)


def _utc_now_iso() -> str:
    return datetime.now(UTC).replace(microsecond=0).isoformat()


def _wal_path(db_path: Path) -> Path:
    """Retorna o caminho do arquivo WAL associado a um banco DuckDB."""
    return db_path.with_name(f"{db_path.name}.wal")


def _tmp_db_path(gold_db_path: Path) -> Path:
    """Retorna o caminho temporário no mesmo diretório para garantir troca atômica."""
    return gold_db_path.with_name(f"{gold_db_path.name}.tmp")


def _remover_arquivo_silencioso(
    path: Path,
    max_tentativas: int = 5,
    espera_inicial_s: float = 0.05,
) -> None:
    """Remove arquivo se existir, com pequeno retry para janelas breves no Windows."""
    if not path.exists():
        return
    for tentativa in range(1, max_tentativas + 1):
        try:
            path.unlink(missing_ok=True)
            return
        except PermissionError:
            if tentativa >= max_tentativas:
                logger.warning("Não foi possível remover arquivo residual '%s'.", path)
                return
            time.sleep(espera_inicial_s * (2 ** (tentativa - 1)))


def normalizar_lista_fontes(fontes: Sequence[str] | None) -> list[str]:
    """Valida e normaliza a lista de fontes solicitadas (aceita espaços ou vírgulas)."""
    if not fontes:
        return list(FONTES_DISPONIVEIS)

    selecionadas: list[str] = []
    for item in fontes:
        for parte in str(item).split(","):
            nome = parte.strip().lower()
            if not nome:
                continue
            if nome not in FONTES_DISPONIVEIS:
                validas = ", ".join(FONTES_DISPONIVEIS)
                raise ValueError(
                    f"Fonte desconhecida '{nome}'. Fontes suportadas: {validas}."
                )
            if nome not in selecionadas:
                selecionadas.append(nome)

    if not selecionadas:
        return list(FONTES_DISPONIVEIS)
    return selecionadas


def _carregar_settings(settings_path: Path) -> dict[str, Any]:
    """Lê config/settings.yaml retornando dicionário de configurações."""
    if not settings_path.exists():
        logger.warning(
            "Arquivo de configuração '%s' não encontrado; usando caminhos padrão.",
            settings_path,
        )
        return {}
    conteudo = yaml.safe_load(settings_path.read_text(encoding="utf-8"))
    return conteudo if isinstance(conteudo, dict) else {}


def _preparar_banco_temporario(gold_db_path: Path, tmp_db_path: Path) -> bool:
    """Prepara `monitor.duckdb.tmp` copiando o banco atual quando existir.

    Preserva tabelas persistentes (`fato_ato_enriquecimento`, `fato_alerta` e
    temas `KEYWORD_ENGINE`) sem nunca abrir conexão de escrita em `gold_db_path`.
    """
    gold_db_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_wal = _wal_path(tmp_db_path)

    _remover_arquivo_silencioso(tmp_db_path)
    _remover_arquivo_silencioso(tmp_wal)

    if gold_db_path.exists() and gold_db_path.is_file():
        shutil.copy2(gold_db_path, tmp_db_path)
        dest_wal = _wal_path(gold_db_path)
        if dest_wal.exists() and dest_wal.is_file():
            shutil.copy2(dest_wal, tmp_wal)
        logger.info(
            "Banco temporário inicializado a partir do Gold atual: %s -> %s",
            gold_db_path,
            tmp_db_path,
        )
        return True

    logger.info("Iniciando novo banco temporário Gold em: %s", tmp_db_path)
    return False


def _checkpoint_e_validar_banco(tmp_db_path: Path) -> int:
    """Executa CHECKPOINT no `.tmp` e valida abertura `read_only=True` antes da troca."""
    with duckdb.connect(str(tmp_db_path)) as con:
        con.execute("CHECKPOINT;")

    # Garante ausência de WAL residual no .tmp após o CHECKPOINT
    _remover_arquivo_silencioso(_wal_path(tmp_db_path))

    with duckdb.connect(str(tmp_db_path), read_only=True) as con_ro:
        row = con_ro.execute("SELECT COUNT(*) FROM vw_eventos_acessiveis").fetchone()
        total_eventos = int(row[0]) if row else 0

    logger.info(
        "Sanity check read_only=True aprovado em %s (vw_eventos_acessiveis=%d).",
        tmp_db_path,
        total_eventos,
    )
    return total_eventos


def _trocar_banco_atomicamente(
    tmp_db_path: Path,
    gold_db_path: Path,
    max_tentativas: int = 5,
    espera_inicial_s: float = 0.05,
) -> None:
    """Promove `monitor.duckdb.tmp` para `monitor.duckdb` via `os.replace`.

    Remove qualquer `.wal` órfão remanescente do banco de destino após a
    promoção para evitar tentativa de replay incompatível na próxima abertura.
    """
    dest_wal = _wal_path(gold_db_path)
    tmp_wal = _wal_path(tmp_db_path)

    # Remove WAL antigo no destino antes da promoção para minimizar janela de race
    _remover_arquivo_silencioso(dest_wal, max_tentativas=max_tentativas)

    ultimo_erro: PermissionError | None = None
    for tentativa in range(1, max_tentativas + 1):
        try:
            os.replace(tmp_db_path, gold_db_path)
            ultimo_erro = None
            break
        except PermissionError as exc:
            ultimo_erro = exc
            if tentativa >= max_tentativas:
                break
            espera = espera_inicial_s * (2 ** (tentativa - 1))
            logger.warning(
                "Tentativa %d/%d de troca atômica bloqueada (%s); aguardando %.2fs...",
                tentativa,
                max_tentativas,
                exc,
                espera,
            )
            time.sleep(espera)

    if ultimo_erro is not None:
        raise ultimo_erro

    # Garante remoção de eventual WAL órfão no destino e resíduos do .tmp após a promoção
    _remover_arquivo_silencioso(dest_wal, max_tentativas=max_tentativas)
    _remover_arquivo_silencioso(tmp_wal, max_tentativas=max_tentativas)

    if dest_wal.exists():
        raise RuntimeError(
            f"WAL órfão permaneceu em '{dest_wal}' após a troca atômica para '{gold_db_path}'."
        )

    logger.info("Troca atômica concluída com sucesso: %s", gold_db_path)


class PipelineOrchestrator:
    """Orquestrador único da pipeline Bronze -> Silver -> Gold com troca atômica."""

    def __init__(
        self,
        settings_path: Path | str = Path("config/settings.yaml"),
    ) -> None:
        self.settings_path = Path(settings_path)
        self.settings = _carregar_settings(self.settings_path)

        paths_cfg = self.settings.get("paths") or {}
        self.bronze_dir = Path(paths_cfg.get("bronze_dir", "data/bronze"))
        self.silver_dir = Path(paths_cfg.get("silver_dir", "data/silver"))
        self.gold_dir = Path(paths_cfg.get("gold_dir", "data/gold"))
        self.gold_db_path = Path(paths_cfg.get("duckdb_path", "data/gold/monitor.duckdb"))
        self.keywords_path = Path(paths_cfg.get("keywords_path", "config/keywords.yaml"))
        self.glossario_path = Path(paths_cfg.get("glossario_path", "config/glossary.yaml"))

    # ------------------------------------------------------------------
    # 1. Coleta Bronze por fonte (isolamento individual de falhas)
    # ------------------------------------------------------------------

    def _coletar_ibge(self) -> dict[str, Any]:
        fontes_cfg = self.settings.get("fontes") or {}
        ibge_cfg = fontes_cfg.get("ibge_malhas") or {}
        territorios_cfg = self.settings.get("territorios") or {}

        qualidade_raw = str(ibge_cfg.get("qualidade", "intermediaria"))
        qualidade: QualidadeMalha = (
            qualidade_raw
            if qualidade_raw in ("minima", "intermediaria", "maxima")
            else "intermediaria"
        )
        timeout = float(ibge_cfg.get("timeout_s", 30.0))

        ufs_coletadas = 0
        municipios_coletados = 0

        with IBGEMalhasCollector(
            bronze_dir=self.bronze_dir / "ibge",
            qualidade=qualidade,
            timeout=timeout,
        ) as collector:
            if bool(territorios_cfg.get("coletar_todas_ufs", True)):
                ufs = collector.coletar_todas_ufs()
                ufs_coletadas = len(ufs)
            else:
                for uf in territorios_cfg.get("ufs_foco") or []:
                    identificador = str(uf.get("codigo_ibge") or uf.get("sigla") or "").strip()
                    if identificador:
                        collector.coletar_estado(identificador)
                        ufs_coletadas += 1

            for mun in territorios_cfg.get("municipios_foco") or []:
                cod = str(mun.get("codigo_ibge") or "").strip()
                if cod:
                    collector.coletar_municipio(cod)
                    municipios_coletados += 1

        return {
            "ufs_coletadas": ufs_coletadas,
            "municipios_coletados": municipios_coletados,
        }

    def _coletar_camara(self) -> dict[str, Any]:
        fontes_cfg = self.settings.get("fontes") or {}
        camara_cfg = fontes_cfg.get("camara") or {}

        janela_dias = int(camara_cfg.get("janela_incremental_dias", 7))
        dias_futuros_pauta = int(camara_cfg.get("dias_futuros_pauta", 7))
        limite_pautas_raw = camara_cfg.get("limite_pautas_eventos", 25)
        limite_pautas_eventos = int(limite_pautas_raw) if limite_pautas_raw is not None else None
        siglas_tipo = [str(s) for s in (camara_cfg.get("siglas_tipo") or []) if str(s).strip()]
        delay_paginas = float(camara_cfg.get("delay_entre_paginas_s", 0.25))

        hoje = date.today()
        inicio = hoje - timedelta(days=janela_dias)

        eventos_previstos_coletados = 0
        pautas_eventos_coletadas = 0
        pauta_itens_coletados = 0

        with CamaraCollector(
            bronze_dir=self.bronze_dir / "camara",
            delay_entre_paginas=delay_paginas,
        ) as collector:
            res_temas = collector.coletar_catalogo_temas()
            res_prop = collector.coletar_proposicoes_incremental(
                data_inicio=inicio,
                data_fim=hoje,
                siglas_tipo=siglas_tipo or None,
            )
            res_vot = collector.coletar_votacoes_incremental(
                data_inicio=inicio,
                data_fim=hoje,
            )

            try:
                res_eventos = collector.coletar_eventos_previstos(
                    dias_futuros=dias_futuros_pauta,
                )
                eventos_previstos_coletados = res_eventos.registros_ou_bytes
                evento_ids = _extrair_ids_eventos_previstos(Path(res_eventos.caminho_arquivo))
                if evento_ids and (limite_pautas_eventos is None or limite_pautas_eventos > 0):
                    res_pautas = collector.coletar_pautas_eventos_lote(
                        evento_ids=evento_ids,
                        limite=limite_pautas_eventos,
                    )
                    pautas_eventos_coletadas = len(res_pautas)
                    pauta_itens_coletados = sum(r.registros_ou_bytes for r in res_pautas)
            except Exception as exc:
                logger.warning(
                    "Falha isolada na coleta de pautas futuras da Câmara (%s: %s). "
                    "Coletas de proposições e votações preservadas.",
                    type(exc).__name__,
                    exc,
                )

        return {
            "temas_referencia": res_temas.registros_ou_bytes,
            "proposicoes_coletadas": res_prop.registros_ou_bytes,
            "votacoes_coletadas": res_vot.registros_ou_bytes,
            "eventos_previstos_coletados": eventos_previstos_coletados,
            "pautas_eventos_coletadas": pautas_eventos_coletadas,
            "pauta_itens_coletados": pauta_itens_coletados,
            "janela_dias": janela_dias,
        }

    def _coletar_senado(self) -> dict[str, Any]:
        fontes_cfg = self.settings.get("fontes") or {}
        senado_cfg = fontes_cfg.get("senado") or {}

        max_rps = float(senado_cfg.get("max_rps", 5.0))
        janela_dias = int(senado_cfg.get("janela_dias", 15))
        siglas = [str(s) for s in (senado_cfg.get("siglas_processo") or []) if str(s).strip()]

        hoje = date.today()
        inicio = hoje - timedelta(days=janela_dias)

        total_processos = 0
        with SenadoCollector(
            bronze_dir=self.bronze_dir / "senado",
            max_rps=max_rps,
        ) as collector:
            res_assuntos = collector.coletar_catalogo_assuntos()
            if siglas:
                for sigla in siglas:
                    res_proc = collector.coletar_processos(
                        data_inicio=inicio,
                        data_fim=hoje,
                        sigla=sigla,
                    )
                    total_processos += res_proc.quantidade_registros
            else:
                res_proc = collector.coletar_processos(
                    data_inicio=inicio,
                    data_fim=hoje,
                    sigla=None,
                )
                total_processos += res_proc.quantidade_registros

            res_vot = collector.coletar_votacoes(data_inicio=inicio, data_fim=hoje)
            res_agenda = collector.coletar_agenda_plenario(data_ref=hoje)

        return {
            "assuntos_referencia": res_assuntos.quantidade_registros,
            "processos_coletados": total_processos,
            "votacoes_coletadas": res_vot.quantidade_registros,
            "agenda_itens": res_agenda.quantidade_registros,
            "siglas_consultadas": siglas,
        }

    def _coletar_querido_diario(self) -> tuple[StatusExecucao, dict[str, Any]]:
        fontes_cfg = self.settings.get("fontes") or {}
        qd_cfg = fontes_cfg.get("querido_diario") or {}
        territorios_cfg = self.settings.get("territorios") or {}

        municipios = territorios_cfg.get("municipios_foco") or []
        territory_ids = [
            str(m.get("codigo_ibge")).strip()
            for m in municipios
            if isinstance(m, dict) and str(m.get("codigo_ibge") or "").strip()
        ]
        if not territory_ids:
            return "pulado", {"motivo": "Nenhum município configurado em territorios.municipios_foco"}

        base_url = str(qd_cfg.get("base_url", "https://api.queridodiario.org.br"))
        delay = float(qd_cfg.get("delay_entre_requisicoes_s", 1.0))
        janela_dias = int(qd_cfg.get("janela_dias", 30))
        excerpt_size = int(qd_cfg.get("excerpt_size", 500))
        number_of_excerpts = int(qd_cfg.get("number_of_excerpts", 3))

        hoje = date.today()
        inicio = hoje - timedelta(days=janela_dias)

        with QueridoDiarioCollector(
            bronze_dir=self.bronze_dir / "querido_diario",
            base_url=base_url,
            delay_entre_requisicoes=delay,
        ) as collector:
            res = collector.coletar_diarios(
                territory_ids=territory_ids,
                data_inicio=inicio,
                data_fim=hoje,
                excerpt_size=excerpt_size,
                number_of_excerpts=number_of_excerpts,
            )

        return "ok", {
            "territorios": res.territorios,
            "total_encontrado_api": res.total_encontrado_api,
            "registros_coletados": res.registros_coletados,
            "caminho_arquivo": res.caminho_arquivo,
        }

    def _coletar_estaduais(self) -> tuple[StatusExecucao, dict[str, Any]]:
        fontes_cfg = self.settings.get("fontes") or {}
        est_cfg = fontes_cfg.get("estaduais") or {}
        ufs_ativas = [str(u).strip().upper() for u in (est_cfg.get("ufs_ativas") or []) if str(u).strip()]

        if not ufs_ativas:
            return "pulado", {"motivo": "Nenhuma UF ativa configurada em fontes.estaduais.ufs_ativas"}

        hoje = date.today()
        inicio = hoje - timedelta(days=int(est_cfg.get("janela_dias", 15)))

        coletadas: list[dict[str, Any]] = []
        puladas: list[str] = []

        for uf in ufs_ativas:
            try:
                collector_cls = StateCollectorRegistry.get(uf)
            except KeyError:
                logger.info(
                    "UF '%s' sem coletor registrado no StateCollectorRegistry; marcada como pulada.",
                    uf,
                )
                puladas.append(uf)
                continue

            with collector_cls(bronze_dir=self.bronze_dir / "estaduais") as collector:
                res = collector.executar_coleta(data_inicio=inicio, data_fim=hoje)
                coletadas.append(res.model_dump())

        status: StatusExecucao = "ok" if coletadas else "pulado"
        return status, {
            "ufs_coletadas": coletadas,
            "ufs_puladas_sem_coletor": puladas,
        }

    def _executar_fonte_isolada(self, fonte: str) -> ResultadoFonteIngestao:
        """Executa a coleta de uma única fonte com isolamento completo de exceções."""
        t0 = time.perf_counter()
        logger.info("Iniciando ingestão Bronze | fonte=%s", fonte)
        try:
            status: StatusExecucao = "ok"
            detalhes: dict[str, Any]
            if fonte == "ibge":
                detalhes = self._coletar_ibge()
            elif fonte == "camara":
                detalhes = self._coletar_camara()
            elif fonte == "senado":
                detalhes = self._coletar_senado()
            elif fonte == "querido_diario":
                status, detalhes = self._coletar_querido_diario()
            elif fonte == "estaduais":
                status, detalhes = self._coletar_estaduais()
            else:
                raise ValueError(f"Fonte não suportada: {fonte}")

            duracao_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            logger.info(
                "Ingestão Bronze concluída | fonte=%s | status=%s | duracao_ms=%.2f",
                fonte,
                status,
                duracao_ms,
            )
            return ResultadoFonteIngestao(
                fonte=fonte,
                status=status,
                duracao_ms=duracao_ms,
                detalhes=detalhes,
            )
        except Exception as exc:
            duracao_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            logger.error(
                "Falha isolada na ingestão Bronze | fonte=%s | erro=%s: %s",
                fonte,
                type(exc).__name__,
                exc,
            )
            return ResultadoFonteIngestao(
                fonte=fonte,
                status="erro",
                duracao_ms=duracao_ms,
                erro_tipo=type(exc).__name__,
                erro_mensagem=str(exc),
            )

    # ------------------------------------------------------------------
    # 2. Orquestração Completa
    # ------------------------------------------------------------------

    def executar(
        self,
        *,
        pular_ingestao: bool = False,
        fontes: Sequence[str] | None = None,
        offline: bool = False,
        sem_llm: bool = False,
        limite_resumos: int = 50,
        limite_console_alertas: int = 8,
    ) -> ResumoExecucaoPipeline:
        """Executa a pipeline completa e realiza troca atômica do DuckDB Gold."""
        iniciado_em = _utc_now_iso()
        t_inicio = time.perf_counter()

        fontes_selecionadas = [] if pular_ingestao else normalizar_lista_fontes(fontes)
        parametros: dict[str, Any] = {
            "pular_ingestao": pular_ingestao,
            "fontes": fontes_selecionadas,
            "offline": offline,
            "sem_llm": sem_llm,
            "limite_resumos": limite_resumos,
            "limite_console_alertas": limite_console_alertas,
        }

        resultados_ingestao: list[ResultadoFonteIngestao] = []
        etapas: dict[str, ResultadoEtapa] = {}
        erros: list[dict[str, str]] = []

        # Etapa 1: Ingestão Bronze (isolamento por fonte)
        if not pular_ingestao:
            for fonte in fontes_selecionadas:
                res_fonte = self._executar_fonte_isolada(fonte)
                resultados_ingestao.append(res_fonte)
                if res_fonte.status == "erro":
                    erros.append(
                        {
                            "fase": "ingestao",
                            "origem": fonte,
                            "tipo": res_fonte.erro_tipo or "Exception",
                            "mensagem": res_fonte.erro_mensagem or "",
                        }
                    )

        # Etapa 2..6: Transformação em banco temporário + troca atômica segura
        tmp_db = _tmp_db_path(self.gold_db_path)
        troca_atomica_ok = False
        etapa_atual = "preparacao_tmp"

        try:
            _preparar_banco_temporario(self.gold_db_path, tmp_db)

            # 2. DataNormalizer
            etapa_atual = "normalizer"
            t0 = time.perf_counter()
            res_norm = DataNormalizer(
                bronze_dir=self.bronze_dir,
                silver_dir=self.silver_dir,
                gold_db_path=tmp_db,
            ).executar()
            etapas["normalizer"] = ResultadoEtapa(
                etapa="normalizer",
                status="ok",
                duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                metricas=res_norm,
            )

            # 3. GeoEnricher
            etapa_atual = "geo_enrichment"
            t0 = time.perf_counter()
            res_geo = GeoEnricher(
                bronze_ibge_dir=self.bronze_dir / "ibge",
                silver_dir=self.silver_dir,
                gold_dir=self.gold_dir,
                gold_db_path=tmp_db,
            ).executar(resolver_nomes=not offline)
            etapas["geo_enrichment"] = ResultadoEtapa(
                etapa="geo_enrichment",
                status="ok",
                duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                metricas=res_geo,
            )

            # 4. AlertEngine
            etapa_atual = "alert_engine"
            t0 = time.perf_counter()
            alertas_cfg = self.settings.get("alertas") or {}
            if bool(alertas_cfg.get("habilitado", True)):
                res_alertas = AlertEngine(
                    settings_path=self.settings_path,
                    keywords_path=self.keywords_path,
                    gold_db_path=tmp_db,
                    silver_dir=self.silver_dir,
                ).executar(limite_console=limite_console_alertas)
                etapas["alert_engine"] = ResultadoEtapa(
                    etapa="alert_engine",
                    status="ok",
                    duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                    metricas=res_alertas.model_dump(),
                )
            else:
                etapas["alert_engine"] = ResultadoEtapa(
                    etapa="alert_engine",
                    status="pulado",
                    duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                    metricas={"motivo": "alertas.habilitado=false em settings.yaml"},
                )

            # 5. LegislativeSummarizer
            etapa_atual = "summarizer"
            t0 = time.perf_counter()
            provedor: ProvedorLLM = "none" if sem_llm else "auto"
            res_sum = LegislativeSummarizer(
                settings_path=self.settings_path,
                gold_db_path=tmp_db,
                silver_dir=self.silver_dir,
                glossario_path=self.glossario_path,
                provedor=provedor,
            ).executar(limite=limite_resumos)
            etapas["summarizer"] = ResultadoEtapa(
                etapa="summarizer",
                status="ok",
                duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                metricas=res_sum.model_dump(),
            )

            # 6. atualizar_views_gold
            etapa_atual = "gold_views"
            t0 = time.perf_counter()
            res_views = atualizar_views_gold(
                gold_db_path=tmp_db,
                settings_path=self.settings_path,
            )
            etapas["gold_views"] = ResultadoEtapa(
                etapa="gold_views",
                status="ok",
                duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                metricas=res_views.model_dump(),
            )

            # 7. Checkpoint + Sanity Check read_only=True + Troca Atômica
            etapa_atual = "troca_atomica"
            t0 = time.perf_counter()
            eventos_validados = _checkpoint_e_validar_banco(tmp_db)
            _trocar_banco_atomicamente(tmp_db, self.gold_db_path)
            troca_atomica_ok = True
            etapas["troca_atomica"] = ResultadoEtapa(
                etapa="troca_atomica",
                status="ok",
                duracao_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                metricas={
                    "gold_db_path": str(self.gold_db_path),
                    "eventos_validados_read_only": eventos_validados,
                },
            )

        except Exception as exc:
            logger.error(
                "Falha fatal na etapa '%s' (%s: %s). Banco Gold original preservado.",
                etapa_atual,
                type(exc).__name__,
                exc,
            )
            etapas[etapa_atual] = ResultadoEtapa(
                etapa=etapa_atual,
                status="erro",
                duracao_ms=0.0,
                erro_tipo=type(exc).__name__,
                erro_mensagem=str(exc),
            )
            erros.append(
                {
                    "fase": "transformacao",
                    "origem": etapa_atual,
                    "tipo": type(exc).__name__,
                    "mensagem": str(exc),
                }
            )
            _remover_arquivo_silencioso(tmp_db)
            _remover_arquivo_silencioso(_wal_path(tmp_db))

        houve_erro_ingestao = any(r.status == "erro" for r in resultados_ingestao)
        if not troca_atomica_ok:
            status_geral: StatusGeralPipeline = "falha"
        elif houve_erro_ingestao:
            status_geral = "sucesso_parcial"
        else:
            status_geral = "sucesso"

        finalizado_em = _utc_now_iso()
        duracao_total_ms = round((time.perf_counter() - t_inicio) * 1000.0, 2)

        resumo = ResumoExecucaoPipeline(
            status_geral=status_geral,
            iniciado_em=iniciado_em,
            finalizado_em=finalizado_em,
            duracao_total_ms=duracao_total_ms,
            settings_path=str(self.settings_path),
            gold_db_path=str(self.gold_db_path),
            troca_atomica_realizada=troca_atomica_ok,
            parametros=parametros,
            ingestao=resultados_ingestao,
            etapas=etapas,
            erros=erros,
        )
        logger.info(
            "Pipeline finalizada | status=%s | troca_atomica=%s | duracao_total_ms=%.2f",
            resumo.status_geral,
            resumo.troca_atomica_realizada,
            resumo.duracao_total_ms,
        )
        return resumo


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Orquestrador único da pipeline Medallion (Bronze -> Silver -> Gold)",
    )
    parser.add_argument(
        "--settings",
        type=str,
        default="config/settings.yaml",
        help="Caminho do arquivo YAML de configurações (padrão: config/settings.yaml)",
    )
    parser.add_argument(
        "--pular-ingestao",
        action="store_true",
        help="Pula a coleta da camada Bronze e executa apenas transformação e troca atômica",
    )
    parser.add_argument(
        "--fontes",
        nargs="+",
        default=None,
        help=(
            "Fontes específicas para ingestão Bronze (ex.: --fontes camara senado ibge). "
            f"Opções: {', '.join(FONTES_DISPONIVEIS)}"
        ),
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Executa GeoEnricher em modo offline (sem consultar API de Localidades do IBGE)",
    )
    parser.add_argument(
        "--sem-llm",
        action="store_true",
        help="Força modo determinístico no LegislativeSummarizer (zero chamadas de LLM)",
    )
    parser.add_argument(
        "--limite-resumos",
        type=int,
        default=50,
        help="Limite de atos enriquecidos por execução no LegislativeSummarizer (-1 para todos)",
    )
    parser.add_argument(
        "--limite-console-alertas",
        type=int,
        default=8,
        help="Máximo de alertas impressos no terminal pelo AlertEngine",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Ponto de entrada da CLI com resumo estruturado em JSON no stdout."""
    parser = _build_parser()
    args = parser.parse_args(argv)

    # Validação antecipada das fontes solicitadas para feedback imediato na CLI
    if not args.pular_ingestao and args.fontes:
        try:
            normalizar_lista_fontes(args.fontes)
        except ValueError as exc:
            parser.error(str(exc))

    orchestrator = PipelineOrchestrator(settings_path=args.settings)
    resumo = orchestrator.executar(
        pular_ingestao=args.pular_ingestao,
        fontes=args.fontes,
        offline=args.offline,
        sem_llm=args.sem_llm,
        limite_resumos=args.limite_resumos,
        limite_console_alertas=args.limite_console_alertas,
    )
    print(json.dumps(resumo.model_dump(), ensure_ascii=False, indent=2))
    return 0 if resumo.status_geral in {"sucesso", "sucesso_parcial"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
