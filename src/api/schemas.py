"""Contratos Pydantic v2 da API REST read-only sobre a camada Gold.

Define os modelos tipados de configuração (`AppSettings`), diagnóstico (`/health`),
paginação (`limit`/`offset`), eventos legislativos acessíveis (`vw_eventos_acessiveis`),
tópicos e mapa regionalizado (`vw_resumo_regional` e `mapa_regionalizado.geojson`).
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

SeveridadeAlerta = Literal["CRITICA", "ALTA", "MEDIA", "BAIXA"]
TipoEvento = Literal["VOTACAO", "ATO"]
StatusSaude = Literal["ok", "degraded"]


# ---------------------------------------------------------------------------
# Configurações da aplicação (config/settings.yaml)
# ---------------------------------------------------------------------------


class ProjetoSettings(BaseModel):
    """Metadados gerais do projeto carregados de config/settings.yaml."""

    nome: str = "monitor-dados-publicos"
    ambiente: str = "dev"
    timezone: str = "America/Sao_Paulo"


class PathsSettings(BaseModel):
    """Caminhos da arquitetura Medallion utilizados pela API."""

    model_config = ConfigDict(extra="allow")

    bronze_dir: str = "data/bronze"
    silver_dir: str = "data/silver"
    gold_dir: str = "data/gold"
    duckdb_path: str = "data/gold/monitor.duckdb"
    mapa_geojson_path: str = "data/gold/mapa_regionalizado.geojson"
    keywords_path: str = "config/keywords.yaml"


class ApiSettings(BaseModel):
    """Parâmetros da camada FastAPI (bloco `api:` em config/settings.yaml)."""

    titulo: str = "Monitor de Dados Públicos Brasileiros — API"
    versao: str = "0.2.0"
    descricao: str = (
        "API read-only sobre a camada Gold (DuckDB) para eventos legislativos "
        "acessíveis, tópicos e mapa regionalizado."
    )
    host: str = "0.0.0.0"
    port: int = Field(default=8080, ge=1, le=65535)
    cors_origins: list[str] = Field(
        default_factory=lambda: [
            "http://localhost:8080",
            "http://127.0.0.1:8080",
        ]
    )


class AppSettings(BaseModel):
    """Configuração consolidada da API mantendo compatibilidade com settings.yaml."""

    model_config = ConfigDict(extra="allow")

    projeto: ProjetoSettings = Field(default_factory=ProjetoSettings)
    paths: PathsSettings = Field(default_factory=PathsSettings)
    api: ApiSettings = Field(default_factory=ApiSettings)


# ---------------------------------------------------------------------------
# Diagnóstico operacional (/health)
# ---------------------------------------------------------------------------


class ContagensGold(BaseModel):
    """Contagens básicas das tabelas e view principal da camada Gold."""

    localidades: int = Field(default=0, ge=0)
    atos: int = Field(default=0, ge=0)
    votacoes: int = Field(default=0, ge=0)
    alertas: int = Field(default=0, ge=0)
    eventos_acessiveis: int = Field(default=0, ge=0)


class HealthResponse(BaseModel):
    """Resposta do endpoint GET /health."""

    status: StatusSaude
    versao: str
    ambiente: str
    duckdb_disponivel: bool
    vw_eventos_acessiveis_disponivel: bool
    geojson_carregado: bool
    geojson_feicoes: int = Field(default=0, ge=0)
    contagens: ContagensGold
    ultima_atualizacao: datetime | None = None
    timestamp_utc: datetime


# ---------------------------------------------------------------------------
# Paginação genérica por limit/offset (Issues #8 e #9)
# ---------------------------------------------------------------------------


class PaginacaoMeta(BaseModel):
    """Metadados de paginação por limit/offset."""

    limit: int = Field(..., ge=1)
    offset: int = Field(..., ge=0)
    total: int = Field(..., ge=0)
    tem_proxima: bool
    tem_anterior: bool

    @classmethod
    def construir(cls, limit: int, offset: int, total: int) -> PaginacaoMeta:
        """Constrói os metadados de paginação de forma consistente."""
        total_normalizado = max(0, total)
        offset_normalizado = max(0, offset)
        return cls(
            limit=limit,
            offset=offset_normalizado,
            total=total_normalizado,
            tem_proxima=(offset_normalizado + limit) < total_normalizado,
            tem_anterior=offset_normalizado > 0,
        )


class RespostaPaginada[T](BaseModel):
    """Envelope padrão para listagens paginadas da API."""

    itens: list[T] = Field(default_factory=list)
    paginacao: PaginacaoMeta


# ---------------------------------------------------------------------------
# Eventos legislativos acessíveis (Issue #8 — vw_eventos_acessiveis)
# ---------------------------------------------------------------------------


class NotaGlossarioSchema(BaseModel):
    """Nota de glossário compatível com `src/transform/glossary.py`."""

    model_config = ConfigDict(from_attributes=True)

    id: str
    termo: str
    categoria: str | None = None
    resumo_curto: str | None = None
    explicacao_cidada: str | None = None
    trecho_detectado: str | None = None


class PlacarVotacaoSchema(BaseModel):
    """Placar resumido de uma votação legislativa."""

    model_config = ConfigDict(from_attributes=True)

    votos_sim: int | None = None
    votos_nao: int | None = None
    votos_outros: int | None = None
    total_votos: int = Field(default=0, ge=0)
    resultado: str | None = None


class EventoResumoSchema(BaseModel):
    """Representação resumida de evento legislativo para o feed paginado."""

    model_config = ConfigDict(from_attributes=True)

    evento_id: str
    tipo_evento: TipoEvento
    ato_id: str | None = None
    votacao_id: str | None = None
    fonte: str | None = None
    esfera: str
    casa_legislativa: str | None = None
    orgao: str | None = None
    rotulo_oficial: str
    tipo_ato: str | None = None
    numero: str | None = None
    ano: int | None = None
    data_evento: date | None = None
    titulo_amigavel: str
    resumo_cidadao: str
    severidade: SeveridadeAlerta | None = None
    peso_severidade: int = Field(default=0, ge=0)
    total_alertas: int = Field(default=0, ge=0)
    topicos: list[str] = Field(default_factory=list)
    topicos_slugs: list[str] = Field(default_factory=list)
    palavras_chave: list[str] = Field(default_factory=list)
    codigo_ibge: str = "BR"
    localidade_nome: str = "Brasil"
    sigla_uf: str | None = None
    ufs_relacionadas: list[str] = Field(default_factory=list)
    relevancia_regional: int = Field(default=0, ge=0)
    repercussao_score: int = Field(default=0, ge=0)
    placar: PlacarVotacaoSchema | None = None
    url_origem: str | None = None


class EventoDetalheSchema(EventoResumoSchema):
    """Representação detalhada de evento legislativo com glossário e textos oficiais."""

    ementa_oficial: str | None = None
    descricao_votacao: str | None = None
    descricao_efeito: str | None = None
    categorias_alerta: list[str] = Field(default_factory=list)
    palavras_alerta: list[str] = Field(default_factory=list)
    trecho_alerta: str | None = None
    notas_glossario: list[NotaGlossarioSchema] = Field(default_factory=list)
    codigos_ibge_relacionados: list[str] = Field(default_factory=list)
    modelo_llm: str | None = None


# ---------------------------------------------------------------------------
# Tópicos e facetas (Issues #8 e #9)
# ---------------------------------------------------------------------------


class TopicoContagemSchema(BaseModel):
    """Contagem de eventos associados a um tópico legislativo."""

    slug: str
    nome: str
    total_eventos: int = Field(..., ge=0)
    total_alertas_criticos: int = Field(default=0, ge=0)


class TopicosRespostaSchema(BaseModel):
    """Lista agregada de tópicos disponíveis na camada Gold."""

    total_topicos: int = Field(..., ge=0)
    itens: list[TopicoContagemSchema] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Mapa regionalizado (Issue #9 — vw_resumo_regional + mapa_regionalizado.geojson)
# ---------------------------------------------------------------------------


class ResumoRegionalSchema(BaseModel):
    """Métricas agregadas por localidade IBGE (espelho de `vw_resumo_regional`)."""

    model_config = ConfigDict(from_attributes=True)

    codigo_ibge: str
    nome: str
    sigla_uf: str | None = None
    nivel_geografico: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    area_km2: float | None = None
    atos_diretos: int = Field(default=0, ge=0)
    atos_mencionados: int = Field(default=0, ge=0)
    votacoes_diretas: int = Field(default=0, ge=0)
    votacoes_mencionadas: int = Field(default=0, ge=0)
    total_alertas: int = Field(default=0, ge=0)
    total_ocorrencias: int = Field(default=0, ge=0)


class KpisRegionaisSchema(BaseModel):
    """KPIs consolidados a partir das linhas retornadas de `vw_resumo_regional`."""

    total_atos_diretos: int = Field(default=0, ge=0)
    total_atos_mencionados: int = Field(default=0, ge=0)
    total_votacoes_diretas: int = Field(default=0, ge=0)
    total_votacoes_mencionadas: int = Field(default=0, ge=0)
    total_alertas: int = Field(default=0, ge=0)
    total_ocorrencias: int = Field(default=0, ge=0)
    localidades_com_ocorrencias: int = Field(default=0, ge=0)


class MapaResumoRespostaSchema(BaseModel):
    """Resumo tabular de ocorrências legislativas por território."""

    total_localidades: int = Field(..., ge=0)
    kpis: KpisRegionaisSchema = Field(default_factory=KpisRegionaisSchema)
    regioes: list[ResumoRegionalSchema] = Field(default_factory=list)


class MapaGeoJSONRespostaSchema(BaseModel):
    """FeatureCollection GeoJSON servida a partir do cache em `app.state`."""

    type: Literal["FeatureCollection"] = "FeatureCollection"
    features: list[dict[str, object]] = Field(default_factory=list)
    total_feicoes: int = Field(default=0, ge=0)
