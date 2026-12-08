"""Roteador SSR da página inicial editorial (`GET /`) e do feed interativo (`GET /explorar`).

Regras arquiteturais garantidas:
- Rotas declaradas estritamente como `def` (síncronas) com `DbConn` (`read_only=True`),
  `response_class=HTMLResponse` e `include_in_schema=False`.
- Consumo exclusivo de `src/api/services/` e `src/web/templating.py` (zero SQL duplicado
  e zero import de bibliotecas pesadas da pipeline).
- Parsing defensivo de query params em `/explorar` com fallback seguro para defaults
  (nunca HTTP 422 ou 500 por parâmetro inválido/vazio).
- Respostas condicionais HTMX em `/explorar` sempre acompanhadas de `Vary: HX-Request`.
- Tratamento amigável de `ViewGoldIndisponivelError` com HTTP `503` reutilizando
  `partials/_empty_state.html`.
"""

from __future__ import annotations

import logging
import re
import unicodedata
from collections.abc import Mapping
from datetime import date, timedelta

import duckdb
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from src.api.dependencies import DbConn
from src.api.schemas import (
    UFS_VALIDAS,
    EsferaLegislativa,
    EstagioEvento,
    FiltrosEventosQuery,
    FiltrosTopicosQuery,
    OrdenacaoEventos,
    SeveridadeAlerta,
    normalizar_slug_ascii,
)
from src.api.services import (
    ViewGoldIndisponivelError,
    listar_casas,
    listar_eventos,
    listar_topicos,
    obter_resumo_regional,
)
from src.web.templating import (
    is_htmx_request,
    label_esfera,
    label_impacto,
    render_template,
)

logger = logging.getLogger("web.routers.home")

router = APIRouter(include_in_schema=False)

_LIMIT_DEFAULT = 20
_LIMIT_MIN = 1
_LIMIT_MAX = 100
_MAX_LEN_BUSCA = 200
_MAX_LEN_SLUG = 120
_DESTAQUES_LIMITE = 5
_DESTAQUES_MINIMO_SEMANA = 3
_PROXIMAS_VOTACOES_LIMITE = 3
_TOPICOS_HOME_LIMITE = 6
_TOPICOS_EXPLORAR_LIMITE = 12

_CODIGO_IBGE_RE = re.compile(r"^(?:BR|\d{2}|\d{7})$")

_MAP_ESFERA: dict[str, EsferaLegislativa] = {
    "FEDERAL": "FEDERAL",
    "ESTADUAL": "ESTADUAL",
    "MUNICIPAL": "MUNICIPAL",
}

_MAP_ESTAGIO: dict[str, EstagioEvento] = {
    "PAUTADO": "PAUTADO",
    "VOTADO": "VOTADO",
    "EM_TRAMITACAO": "EM_TRAMITACAO",
}

_MAP_SEVERIDADE: dict[str, SeveridadeAlerta] = {
    "CRITICA": "CRITICA",
    "ALTA": "ALTA",
    "MEDIA": "MEDIA",
    "BAIXA": "BAIXA",
}

_MAP_ORDENACAO: dict[str, OrdenacaoEventos] = {
    "data_desc": "data_desc",
    "severidade_desc": "severidade_desc",
    "repercussao_desc": "repercussao_desc",
    "relevancia_regional": "relevancia_regional",
}

_LABELS_ORDENACAO: dict[OrdenacaoEventos, str] = {
    "data_desc": "Mais recentes",
    "severidade_desc": "Maior atenção",
    "repercussao_desc": "Mais relevantes",
    "relevancia_regional": "Mais próximos da região",
}

_UFS_SELETOR: tuple[str, ...] = tuple(sorted(uf for uf in UFS_VALIDAS if uf != "BR"))


def _normalizar_topico_defensivo(valor: str | None) -> str | None:
    """Normaliza parâmetro de tópico sem acentos em minúsculas, truncando com segurança."""
    if not valor:
        return None
    limpo = valor.strip()
    if not limpo:
        return None
    nfkd = unicodedata.normalize("NFKD", limpo)
    sem_acentos = "".join(ch for ch in nfkd if unicodedata.category(ch) != "Mn").lower()
    normalizado = sem_acentos.strip()[:_MAX_LEN_SLUG]
    return normalizado or None


def _parse_data_iso_opcional(valor: str | None) -> date | None:
    """Converte string YYYY-MM-DD para `date`, retornando `None` em entradas inválidas."""
    if not valor:
        return None
    limpo = valor.strip()
    if not limpo:
        return None
    try:
        return date.fromisoformat(limpo)
    except ValueError:
        return None


def _parse_int_defensivo(
    valor: str | None,
    *,
    default: int,
    minimo: int,
    maximo: int | None = None,
) -> int:
    """Converte string para inteiro respeitando faixa segura com fallback ao default."""
    if not valor:
        return default
    try:
        numero = int(valor.strip())
    except ValueError:
        return default
    if numero < minimo:
        return default
    if maximo is not None and numero > maximo:
        return default
    return numero


def _parse_filtros_explorar(query_params: Mapping[str, str]) -> FiltrosEventosQuery:
    """Interpreta defensivamente os parâmetros da URL de `/explorar` sem lançar erros HTTP."""
    q_bruto = (query_params.get("q") or "").strip()
    q = q_bruto[:_MAX_LEN_BUSCA] if q_bruto else None

    topico = _normalizar_topico_defensivo(query_params.get("topico"))

    esfera_bruta = (query_params.get("esfera") or "").strip().upper()
    esfera = _MAP_ESFERA.get(esfera_bruta)

    uf_bruta = (query_params.get("uf") or "").strip().upper()
    uf = uf_bruta if uf_bruta in UFS_VALIDAS else None

    ibge_bruto = (query_params.get("codigo_ibge") or "").strip().upper()
    codigo_ibge = ibge_bruto if _CODIGO_IBGE_RE.match(ibge_bruto) else None

    sev_bruta = (query_params.get("severidade") or "").strip().upper()
    severidade = _MAP_SEVERIDADE.get(sev_bruta)

    estagio_bruto = (query_params.get("estagio") or "").strip().upper()
    estagio = _MAP_ESTAGIO.get(estagio_bruto)

    casa_bruta = (query_params.get("casa") or "").strip()
    casa = normalizar_slug_ascii(casa_bruta[:_MAX_LEN_SLUG]) if casa_bruta else None

    data_inicio = _parse_data_iso_opcional(query_params.get("data_inicio"))
    data_fim = _parse_data_iso_opcional(query_params.get("data_fim"))
    if data_inicio is not None and data_fim is not None and data_inicio > data_fim:
        data_inicio = None
        data_fim = None

    ordem_bruta = (query_params.get("ordenar_por") or "").strip().lower()
    ordenar_por: OrdenacaoEventos = _MAP_ORDENACAO.get(ordem_bruta, "data_desc")

    limit = _parse_int_defensivo(
        query_params.get("limit"),
        default=_LIMIT_DEFAULT,
        minimo=_LIMIT_MIN,
        maximo=_LIMIT_MAX,
    )
    offset = _parse_int_defensivo(
        query_params.get("offset"),
        default=0,
        minimo=0,
    )

    return FiltrosEventosQuery(
        topico=topico,
        esfera=esfera,
        uf=uf,
        codigo_ibge=codigo_ibge,
        severidade=severidade,
        estagio=estagio,
        casa=casa,
        data_inicio=data_inicio,
        data_fim=data_fim,
        q=q,
        ordenar_por=ordenar_por,
        limit=limit,
        offset=offset,
    )


def _contar_filtros_gaveta(filtros: FiltrosEventosQuery) -> int:
    """Conta quantos controles da gaveta retrátil `Filtros (N)` estão ativos."""
    total = 0
    for valor in (
        filtros.esfera,
        filtros.uf,
        filtros.codigo_ibge,
        filtros.severidade,
        filtros.casa,
        filtros.data_inicio,
        filtros.data_fim,
    ):
        if valor is not None:
            total += 1
    if filtros.ordenar_por != "data_desc":
        total += 1
    return total


def _serializar_filtros_ativos(filtros: FiltrosEventosQuery) -> dict[str, object]:
    """Serializa filtros ativos em dicionário limpo para `montar_query` e campos ocultos."""
    ativos: dict[str, object] = {}
    if filtros.q is not None:
        ativos["q"] = filtros.q
    if filtros.estagio is not None:
        ativos["estagio"] = filtros.estagio
    if filtros.topico is not None:
        ativos["topico"] = filtros.topico
    if filtros.esfera is not None:
        ativos["esfera"] = filtros.esfera
    if filtros.uf is not None:
        ativos["uf"] = filtros.uf
    if filtros.codigo_ibge is not None:
        ativos["codigo_ibge"] = filtros.codigo_ibge
    if filtros.severidade is not None:
        ativos["severidade"] = filtros.severidade
    if filtros.casa is not None:
        ativos["casa"] = filtros.casa
    if filtros.data_inicio is not None:
        ativos["data_inicio"] = filtros.data_inicio.isoformat()
    if filtros.data_fim is not None:
        ativos["data_fim"] = filtros.data_fim.isoformat()
    if filtros.ordenar_por != "data_desc":
        ativos["ordenar_por"] = filtros.ordenar_por
    if filtros.limit != _LIMIT_DEFAULT:
        ativos["limit"] = filtros.limit
    return ativos


def _carregar_municipios_disponiveis(
    con: duckdb.DuckDBPyConnection,
    uf: str | None,
) -> list[dict[str, str]]:
    """Carrega lista de municípios monitorados via `mapa_service` com fallback seguro."""
    uf_filtro = uf if uf and uf != "BR" else None
    try:
        resumo = obter_resumo_regional(
            con,
            uf=uf_filtro,
            nivel_geografico="Município",
        )
    except ViewGoldIndisponivelError:
        return []

    municipios = [
        {
            "codigo_ibge": regiao.codigo_ibge,
            "nome": regiao.nome,
            "sigla_uf": regiao.sigla_uf or "",
        }
        for regiao in resumo.regioes
        if regiao.codigo_ibge
    ]
    municipios.sort(key=lambda item: (item["nome"].casefold(), item["sigla_uf"]))
    return municipios


def _carregar_contagens_estagios(
    con: duckdb.DuckDBPyConnection,
    filtros: FiltrosEventosQuery,
    total_atual: int,
) -> dict[str, int]:
    """Calcula contagens por aba de estágio reutilizando `listar_eventos` sem SQL extra."""
    estagio_atual = filtros.estagio or ""
    contagens: dict[str, int] = {estagio_atual: total_atual}

    recortes: tuple[tuple[str, EstagioEvento | None], ...] = (
        ("PAUTADO", "PAUTADO"),
        ("VOTADO", "VOTADO"),
        ("EM_TRAMITACAO", "EM_TRAMITACAO"),
        ("", None),
    )

    for chave, estagio_alvo in recortes:
        if chave == estagio_atual:
            continue
        consulta = filtros.model_copy(
            update={
                "estagio": estagio_alvo,
                "limit": 1,
                "offset": 0,
            }
        )
        contagens[chave] = listar_eventos(con, consulta).paginacao.total

    return contagens


def _construir_pills_filtros_ativos(
    filtros: FiltrosEventosQuery,
    *,
    nomes_topicos: Mapping[str, str],
    nomes_municipios: Mapping[str, str],
) -> list[dict[str, object]]:
    """Monta lista de badges removíveis em linguagem cidadã para os filtros ativos."""
    pills: list[dict[str, object]] = []

    if filtros.q is not None:
        pills.append(
            {
                "campo": "q",
                "rotulo": f'Busca: "{filtros.q}"',
                "limpa_busca": True,
            }
        )
    if filtros.topico is not None:
        nome_topico = nomes_topicos.get(filtros.topico, filtros.topico)
        pills.append(
            {
                "campo": "topico",
                "rotulo": f"Tema: {nome_topico}",
                "limpa_busca": False,
            }
        )
    if filtros.esfera is not None:
        pills.append(
            {
                "campo": "esfera",
                "rotulo": f"Esfera: {label_esfera(filtros.esfera)}",
                "limpa_busca": False,
            }
        )
    if filtros.uf is not None:
        rotulo_uf = "Território: Brasil" if filtros.uf == "BR" else f"Estado: {filtros.uf}"
        pills.append(
            {
                "campo": "uf",
                "rotulo": rotulo_uf,
                "limpa_busca": False,
            }
        )
    if filtros.codigo_ibge is not None:
        nome_mun = nomes_municipios.get(filtros.codigo_ibge, filtros.codigo_ibge)
        pills.append(
            {
                "campo": "codigo_ibge",
                "rotulo": f"Município: {nome_mun}",
                "limpa_busca": False,
            }
        )
    if filtros.severidade is not None:
        pills.append(
            {
                "campo": "severidade",
                "rotulo": f"Atenção: {label_impacto(filtros.severidade)}",
                "limpa_busca": False,
            }
        )
    if filtros.casa is not None:
        pills.append(
            {
                "campo": "casa",
                "rotulo": f"Casa: {filtros.casa}",
                "limpa_busca": False,
            }
        )
    if filtros.ordenar_por != "data_desc":
        pills.append(
            {
                "campo": "ordenar_por",
                "rotulo": f"Ordem: {_LABELS_ORDENACAO[filtros.ordenar_por]}",
                "limpa_busca": False,
            }
        )

    return pills


def _renderizar_indisponivel(
    request: Request,
    *,
    template_pagina: str,
    pagina_ativa: str,
    vary_htmx: bool = False,
    htmx_parcial: bool = False,
) -> HTMLResponse:
    """Retorna HTTP 503 amigável reutilizando `partials/_empty_state.html`."""
    contexto_erro: dict[str, object] = {
        "pagina_ativa": pagina_ativa,
        "indisponivel": True,
        "empty_titulo": "Dados em atualização no momento",
        "empty_descricao": (
            "A base analítica de decisões legislativas ainda não está pronta para consulta. "
            "Tente novamente em alguns instantes."
        ),
        "empty_acao_url": "/" if pagina_ativa == "inicio" else "/explorar",
        "empty_acao_label": "Tentar novamente",
    }

    if htmx_parcial:
        return render_template(
            request,
            "partials/_empty_state.html",
            contexto_erro,
            status_code=503,
            vary_htmx=vary_htmx,
        )

    return render_template(
        request,
        template_pagina,
        contexto_erro,
        status_code=503,
        vary_htmx=vary_htmx,
    )


@router.get("/", response_class=HTMLResponse, include_in_schema=False)
def pagina_inicial(
    request: Request,
    con: DbConn,
) -> HTMLResponse:
    """Renderiza a página inicial editorial com busca, destaques, pautas e Casas."""
    try:
        inicio_semana = date.today() - timedelta(days=7)
        destaques_resp = listar_eventos(
            con,
            FiltrosEventosQuery(
                data_inicio=inicio_semana,
                ordenar_por="severidade_desc",
                limit=_DESTAQUES_LIMITE,
                offset=0,
            ),
        )
        destaques_janela_semanal = True
        if len(destaques_resp.itens) < _DESTAQUES_MINIMO_SEMANA:
            destaques_resp = listar_eventos(
                con,
                FiltrosEventosQuery(
                    ordenar_por="severidade_desc",
                    limit=_DESTAQUES_LIMITE,
                    offset=0,
                ),
            )
            destaques_janela_semanal = False

        proximas_resp = listar_eventos(
            con,
            FiltrosEventosQuery(
                estagio="PAUTADO",
                ordenar_por="data_desc",
                limit=_PROXIMAS_VOTACOES_LIMITE,
                offset=0,
            ),
        )
        casas_resp = listar_casas(con)
        topicos_resp = listar_topicos(con, limite=_TOPICOS_HOME_LIMITE)
    except ViewGoldIndisponivelError as exc:
        logger.warning("View Gold indisponível na página inicial: %s", exc)
        return _renderizar_indisponivel(
            request,
            template_pagina="pages/home.html",
            pagina_ativa="inicio",
        )

    return render_template(
        request,
        "pages/home.html",
        {
            "pagina_ativa": "inicio",
            "indisponivel": False,
            "destaques": destaques_resp.itens,
            "destaques_total": destaques_resp.paginacao.total,
            "destaques_janela_semanal": destaques_janela_semanal,
            "proximas_votacoes": proximas_resp.itens,
            "proximas_votacoes_total": proximas_resp.paginacao.total,
            "casas": casas_resp.itens,
            "total_casas": casas_resp.total_casas,
            "topicos_destaque": topicos_resp.itens,
        },
    )


@router.get("/explorar", response_class=HTMLResponse, include_in_schema=False)
def explorar_eventos(
    request: Request,
    con: DbConn,
) -> HTMLResponse:
    """Renderiza o feed interativo de eventos (página completa ou fragmento HTMX)."""
    eh_htmx = is_htmx_request(request)
    filtros = _parse_filtros_explorar(request.query_params)

    try:
        resultado = listar_eventos(con, filtros)
        estagio_contagens = _carregar_contagens_estagios(
            con,
            filtros,
            resultado.paginacao.total,
        )
        topicos_resp = listar_topicos(
            con,
            FiltrosTopicosQuery(uf=filtros.uf, esfera=filtros.esfera),
            limite=_TOPICOS_EXPLORAR_LIMITE,
        )
        municipios_disponiveis = _carregar_municipios_disponiveis(con, filtros.uf)
    except ViewGoldIndisponivelError as exc:
        logger.warning("View Gold indisponível em /explorar: %s", exc)
        return _renderizar_indisponivel(
            request,
            template_pagina="pages/explorar.html",
            pagina_ativa="explorar",
            vary_htmx=True,
            htmx_parcial=eh_htmx,
        )

    filtros_ativos = _serializar_filtros_ativos(filtros)
    total_filtros_gaveta = _contar_filtros_gaveta(filtros)

    nomes_topicos = {item.slug: item.nome for item in topicos_resp.itens}
    nomes_municipios = {
        item["codigo_ibge"]: (
            f"{item['nome']} ({item['sigla_uf']})" if item["sigla_uf"] else item["nome"]
        )
        for item in municipios_disponiveis
    }

    pills_filtros_ativos = _construir_pills_filtros_ativos(
        filtros,
        nomes_topicos=nomes_topicos,
        nomes_municipios=nomes_municipios,
    )

    contexto: dict[str, object] = {
        "pagina_ativa": "explorar",
        "indisponivel": False,
        "eventos": resultado.itens,
        "paginacao": resultado.paginacao,
        "filtros": filtros,
        "filtros_ativos": filtros_ativos,
        "estagio_atual": filtros.estagio or "",
        "estagio_contagens": estagio_contagens,
        "topicos_disponiveis": topicos_resp.itens,
        "municipios_disponiveis": municipios_disponiveis,
        "ufs_disponiveis": _UFS_SELETOR,
        "total_filtros_gaveta": total_filtros_gaveta,
        "pills_filtros_ativos": pills_filtros_ativos,
        "tem_busca_ativa": filtros.q is not None,
        "hx_target": "#explorar-resultados",
    }

    template_alvo = (
        "partials/_explorar_resultados.html" if eh_htmx else "pages/explorar.html"
    )
    return render_template(
        request,
        template_alvo,
        contexto,
        vary_htmx=True,
    )
