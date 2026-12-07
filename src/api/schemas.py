"""Contratos Pydantic v2 da API REST read-only sobre a camada Gold.

Define os modelos tipados de configuração (`AppSettings`), diagnóstico (`/health`),
paginação (`limit`/`offset`), eventos legislativos acessíveis (`vw_eventos_acessiveis`),
tópicos e mapa regionalizado (`vw_resumo_regional` e `mapa_regionalizado.geojson`).
"""

from __future__ import annotations

import re
import unicodedata
from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SeveridadeAlerta = Literal["CRITICA", "ALTA", "MEDIA", "BAIXA"]
EsferaLegislativa = Literal["FEDERAL", "ESTADUAL", "MUNICIPAL"]
EstagioEvento = Literal["PAUTADO", "VOTADO", "EM_TRAMITACAO"]
OrdenacaoEventos = Literal[
    "data_desc",
    "severidade_desc",
    "repercussao_desc",
    "relevancia_regional",
]
TipoEvento = Literal["VOTACAO", "ATO", "PAUTA"]
StatusSaude = Literal["ok", "degraded"]

UFS_VALIDAS: frozenset[str] = frozenset(
    {
        "AC",
        "AL",
        "AM",
        "AP",
        "BA",
        "CE",
        "DF",
        "ES",
        "GO",
        "MA",
        "MG",
        "MS",
        "MT",
        "PA",
        "PB",
        "PE",
        "PI",
        "PR",
        "RJ",
        "RN",
        "RO",
        "RR",
        "RS",
        "SC",
        "SE",
        "SP",
        "TO",
        "BR",
    }
)
_CODIGO_IBGE_RE = re.compile(r"^(?:BR|\d{2}|\d{7})$")
_RE_SLUG_INVALIDO = re.compile(r"[^a-z0-9]+")


def _normalizar_uf_opcional(valor: object) -> object:
    """Normaliza e valida sigla de UF brasileira (ou 'BR') para filtros da API."""
    if valor is None:
        return None
    if not isinstance(valor, str):
        raise ValueError("UF inválida. Informe uma sigla de 2 letras (ex.: MG, SP) ou BR.")
    uf_norm = valor.strip().upper()
    if uf_norm not in UFS_VALIDAS:
        raise ValueError(
            "UF inválida. Informe uma sigla brasileira válida (ex.: MG, SP) ou BR."
        )
    return uf_norm


def _normalizar_upper_se_str(valor: object) -> object:
    """Normaliza strings para maiúsculas preservando tipos inválidos para o Pydantic."""
    if isinstance(valor, str):
        return valor.strip().upper()
    return valor


def _remover_acentos_lower(texto: str) -> str:
    """Remove sinais diacríticos (NFKD) e converte o texto para minúsculas."""
    nfkd = unicodedata.normalize("NFKD", texto)
    return "".join(ch for ch in nfkd if unicodedata.category(ch) != "Mn").lower()


def normalizar_slug_ascii(texto: str) -> str | None:
    """Converte texto livre para slug ASCII minúsculo determinístico (compatível com `casa_slug`)."""
    sem_acentos = _remover_acentos_lower(texto.strip())
    slug = _RE_SLUG_INVALIDO.sub("-", sem_acentos).strip("-")
    return slug or None


def _normalizar_slug_opcional(valor: object, campo: str) -> object:
    """Normaliza parâmetro de slug opcional preservando `None` para entradas vazias."""
    if valor is None:
        return None
    if not isinstance(valor, str):
        raise ValueError(f"{campo} deve ser uma string.")
    return normalizar_slug_ascii(valor)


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
    estagio_evento: EstagioEvento | None = None
    ato_id: str | None = None
    votacao_id: str | None = None
    fonte: str | None = None
    esfera: str
    casa_legislativa: str | None = None
    casa_slug: str | None = None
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
# Filtros de consulta validados via Pydantic (Query Params — Issue #8)
# ---------------------------------------------------------------------------


class FiltrosEventosQuery(BaseModel):
    """Parâmetros de filtro, ordenação e paginação de `GET /api/v1/eventos`."""

    model_config = ConfigDict(extra="forbid")

    topico: str | None = Field(
        default=None,
        max_length=120,
        description="Slug do tópico legislativo (ex.: saude, saude-e-educacao).",
    )
    esfera: EsferaLegislativa | None = Field(
        default=None,
        description="Esfera federativa do evento (FEDERAL, ESTADUAL ou MUNICIPAL).",
    )
    uf: str | None = Field(
        default=None,
        description="Sigla da UF (ex.: MG, SP) ou BR (filtra direta ou mencionada).",
    )
    codigo_ibge: str | None = Field(
        default=None,
        description="Código IBGE ('BR', 2 dígitos de UF ou 7 dígitos de município).",
    )
    severidade: SeveridadeAlerta | None = Field(
        default=None,
        description="Severidade máxima de alerta associada (CRITICA, ALTA, MEDIA, BAIXA).",
    )
    estagio: EstagioEvento | None = Field(
        default=None,
        description="Estágio de tramitação do evento (PAUTADO, VOTADO ou EM_TRAMITACAO).",
    )
    casa: str | None = Field(
        default=None,
        max_length=120,
        description=(
            "Slug da Casa Legislativa (ex.: camara-dos-deputados, senado-federal, "
            "diario-oficial-uberlandia)."
        ),
    )
    data_inicio: date | None = Field(
        default=None,
        description="Data inicial inclusiva do evento (YYYY-MM-DD).",
    )
    data_fim: date | None = Field(
        default=None,
        description="Data final inclusiva do evento (YYYY-MM-DD).",
    )
    q: str | None = Field(
        default=None,
        max_length=200,
        description="Busca textual livre (insensível a maiúsculas e acentos).",
    )
    ordenar_por: OrdenacaoEventos = Field(
        default="data_desc",
        description=(
            "Critério de ordenação: data_desc, severidade_desc, "
            "repercussao_desc ou relevancia_regional."
        ),
    )
    limit: int = Field(
        default=20,
        ge=1,
        le=100,
        description="Quantidade máxima de itens por página (1 a 100).",
    )
    offset: int = Field(
        default=0,
        ge=0,
        description="Deslocamento inicial para paginação (>= 0).",
    )

    @field_validator("topico", mode="before")
    @classmethod
    def _validar_topico(cls, valor: object) -> object:
        if valor is None:
            return None
        if not isinstance(valor, str):
            raise ValueError("topico deve ser uma string.")
        limpo = valor.strip()
        if not limpo:
            return None
        return _remover_acentos_lower(limpo)

    @field_validator("esfera", mode="before")
    @classmethod
    def _validar_esfera(cls, valor: object) -> object:
        return _normalizar_upper_se_str(valor)

    @field_validator("uf", mode="before")
    @classmethod
    def _validar_uf(cls, valor: object) -> object:
        return _normalizar_uf_opcional(valor)

    @field_validator("codigo_ibge", mode="before")
    @classmethod
    def _validar_codigo_ibge(cls, valor: object) -> object:
        if valor is None:
            return None
        if not isinstance(valor, str):
            raise ValueError("codigo_ibge deve ser uma string.")
        cod = valor.strip().upper()
        if not _CODIGO_IBGE_RE.match(cod):
            raise ValueError(
                "codigo_ibge inválido. Use 'BR', código de UF (2 dígitos) "
                "ou município (7 dígitos)."
            )
        return cod

    @field_validator("severidade", mode="before")
    @classmethod
    def _validar_severidade(cls, valor: object) -> object:
        return _normalizar_upper_se_str(valor)

    @field_validator("estagio", mode="before")
    @classmethod
    def _validar_estagio(cls, valor: object) -> object:
        return _normalizar_upper_se_str(valor)

    @field_validator("casa", mode="before")
    @classmethod
    def _validar_casa(cls, valor: object) -> object:
        return _normalizar_slug_opcional(valor, "casa")

    @field_validator("q", mode="before")
    @classmethod
    def _validar_q(cls, valor: object) -> object:
        if valor is None:
            return None
        if not isinstance(valor, str):
            raise ValueError("q deve ser uma string.")
        limpo = valor.strip()
        if not limpo:
            return None
        return limpo

    @model_validator(mode="after")
    def _validar_intervalo_datas(self) -> FiltrosEventosQuery:
        if (
            self.data_inicio is not None
            and self.data_fim is not None
            and self.data_inicio > self.data_fim
        ):
            raise ValueError("data_inicio não pode ser posterior a data_fim.")
        return self


class FiltrosTopicosQuery(BaseModel):
    """Parâmetros opcionais de filtro para `GET /api/v1/topicos`."""

    model_config = ConfigDict(extra="forbid")

    uf: str | None = Field(
        default=None,
        description="Sigla da UF (ex.: MG, SP) ou BR para filtrar tópicos.",
    )
    esfera: EsferaLegislativa | None = Field(
        default=None,
        description="Esfera federativa (FEDERAL, ESTADUAL ou MUNICIPAL).",
    )

    @field_validator("uf", mode="before")
    @classmethod
    def _validar_uf(cls, valor: object) -> object:
        return _normalizar_uf_opcional(valor)

    @field_validator("esfera", mode="before")
    @classmethod
    def _validar_esfera(cls, valor: object) -> object:
        return _normalizar_upper_se_str(valor)


# ---------------------------------------------------------------------------
# Casas Legislativas (Issue #26 — diretório e agregados sobre vw_eventos_acessiveis)
# ---------------------------------------------------------------------------


class FiltrosCasasQuery(BaseModel):
    """Parâmetros opcionais de filtro para `GET /api/v1/casas`."""

    model_config = ConfigDict(extra="forbid")

    esfera: EsferaLegislativa | None = Field(
        default=None,
        description="Esfera federativa canônica da Casa (FEDERAL, ESTADUAL ou MUNICIPAL).",
    )
    uf: str | None = Field(
        default=None,
        description="Sigla da UF canônica da Casa (ex.: MG, SP) ou BR.",
    )

    @field_validator("esfera", mode="before")
    @classmethod
    def _validar_esfera(cls, valor: object) -> object:
        return _normalizar_upper_se_str(valor)

    @field_validator("uf", mode="before")
    @classmethod
    def _validar_uf(cls, valor: object) -> object:
        return _normalizar_uf_opcional(valor)


class CasaResumoSchema(BaseModel):
    """Resumo agregado de atividade legislativa de uma Casa."""

    model_config = ConfigDict(from_attributes=True)

    casa_slug: str
    casa_legislativa: str
    esfera: str
    sigla_uf: str | None = None
    total_eventos: int = Field(default=0, ge=0)
    total_votacoes: int = Field(default=0, ge=0)
    total_aprovados: int = Field(default=0, ge=0)
    total_rejeitados: int = Field(default=0, ge=0)
    total_em_tramitacao: int = Field(default=0, ge=0)
    total_em_pauta: int = Field(default=0, ge=0)
    total_alertas: int = Field(default=0, ge=0)
    total_alertas_criticos: int = Field(default=0, ge=0)
    ultimo_evento_em: date | None = None


class CasaDetalheSchema(CasaResumoSchema):
    """Perfil detalhado de uma Casa Legislativa incluindo seus principais tópicos."""

    top_topicos: list[TopicoContagemSchema] = Field(default_factory=list)


class CasasRespostaSchema(BaseModel):
    """Lista agregada de Casas Legislativas disponíveis na camada Gold."""

    total_casas: int = Field(..., ge=0)
    itens: list[CasaResumoSchema] = Field(default_factory=list)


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
