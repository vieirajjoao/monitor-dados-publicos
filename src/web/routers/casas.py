"""Roteador SSR (Jinja2 + HTMX) para o diretório e perfis de Casas Legislativas (Issue #29).

Camada fina sobre `src/api/services/casas_service.py` e `src/api/services/eventos_service.py`:
- `GET /casas`: diretório agrupado por esfera (`Federal`, `Estadual`, `Municipal`) com
  resumo de atividade e transparência para Casas sem coletor direto.
- `GET /casas/{casa_slug}`: perfil institucional, termômetro humano (Aprovados, Rejeitados,
  Em pauta, Em tramitação), temas mais debatidos e feed com abas HTMX filtrado
  exclusivamente para aquela Casa (`Vary: HX-Request`).
"""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from src.api.dependencies import DbConn
from src.api.schemas import (
    CasaDetalheSchema,
    CasaResumoSchema,
    EstagioEvento,
    FiltrosEventosQuery,
    OrdenacaoEventos,
    normalizar_slug_ascii,
)
from src.api.services import ViewGoldIndisponivelError, casas_service, eventos_service
from src.web.templating import is_htmx_request, render_template

router = APIRouter(prefix="/casas")

_ESTAGIOS_VALIDOS: frozenset[str] = frozenset({"PAUTADO", "VOTADO", "EM_TRAMITACAO"})
_ORDENACOES_VALIDAS: frozenset[str] = frozenset(
    {"data_desc", "severidade_desc", "repercussao_desc", "relevancia_regional"}
)
_LIMIT_PADRAO = 20
_LIMIT_MAXIMO = 100

_METADADOS_ESFERAS: tuple[dict[str, str], ...] = (
    {
        "codigo": "FEDERAL",
        "nome": "Federal",
        "subtitulo": "Congresso Nacional",
        "nota_cobertura": (
            "Coleta direta de proposições, pautas e votações da Câmara dos Deputados "
            "e do Senado Federal."
        ),
        "aviso_sem_coletor": (
            "Nenhum registro federal carregado nesta atualização. Assim que o banco "
            "analítico for atualizado, Câmara dos Deputados e Senado Federal aparecerão aqui."
        ),
    },
    {
        "codigo": "ESTADUAL",
        "nome": "Estadual",
        "subtitulo": "Assembleias Legislativas",
        "nota_cobertura": (
            "As Assembleias Legislativas estaduais estão em expansão progressiva de coleta "
            "direta. Para estados ainda sem coletor dedicado, projetos federais que citam o "
            "estado continuam acessíveis pelo Mapa e pela busca territorial."
        ),
        "aviso_sem_coletor": (
            "Nenhuma Assembleia Legislativa estadual possui coletor direto ativo neste "
            "momento. A cobertura estadual está em expansão; enquanto isso, você pode "
            "acompanhar projetos federais que citam seu estado pelo Mapa."
        ),
    },
    {
        "codigo": "MUNICIPAL",
        "nome": "Municipal",
        "subtitulo": "Diários Oficiais e Câmaras Municipais",
        "nota_cobertura": (
            "Atos municipais são coletados a partir de Diários Oficiais integrados "
            "(Querido Diário) nos municípios monitorados. Câmaras Municipais e cidades "
            "sem coletor direto ainda estão em expansão."
        ),
        "aviso_sem_coletor": (
            "Nenhum município com coleta direta foi carregado nesta base. A cobertura "
            "municipal depende da integração com Diários Oficiais monitorados e está "
            "em expansão contínua."
        ),
    },
)


def _parse_int_defensivo(
    valor: str | None,
    default: int,
    *,
    minimo: int,
    maximo: int | None = None,
) -> int:
    """Converte parâmetro inteiro da querystring com fallback seguro sem levantar erro."""
    if valor is None:
        return default
    limpo = valor.strip()
    if not limpo:
        return default
    try:
        numero = int(limpo)
    except ValueError:
        return default
    if numero < minimo:
        return default
    if maximo is not None and numero > maximo:
        return default
    return numero


def _parse_estagio_defensivo(valor: str | None) -> EstagioEvento | None:
    """Normaliza e valida estágio contra whitelist, retornando `None` se inválido."""
    if valor is None:
        return None
    normalizado = valor.strip().upper()
    if normalizado in _ESTAGIOS_VALIDOS:
        return normalizado  # type: ignore[return-value]
    return None


def _parse_ordenacao_defensivo(valor: str | None) -> OrdenacaoEventos:
    """Normaliza critério de ordenação com fallback seguro para `data_desc`."""
    if valor is None:
        return "data_desc"
    normalizado = valor.strip().lower()
    if normalizado in _ORDENACOES_VALIDAS:
        return normalizado  # type: ignore[return-value]
    return "data_desc"


def _parse_topico_defensivo(valor: str | None) -> str | None:
    """Normaliza slug opcional de tópico respeitando limite de tamanho seguro."""
    if valor is None:
        return None
    slug = normalizar_slug_ascii(valor)
    if slug is None or len(slug) > 120:
        return None
    return slug


def _agrupar_casas_por_esfera(casas: list[CasaResumoSchema]) -> list[dict[str, object]]:
    """Agrupa Casas na ordem editorial fixa `Federal`, `Estadual` e `Municipal`."""
    por_esfera: dict[str, list[CasaResumoSchema]] = {
        "FEDERAL": [],
        "ESTADUAL": [],
        "MUNICIPAL": [],
    }
    for casa in casas:
        esfera_chave = casa.esfera.strip().upper()
        if esfera_chave in por_esfera:
            por_esfera[esfera_chave].append(casa)

    grupos: list[dict[str, object]] = []
    for meta in _METADADOS_ESFERAS:
        codigo = meta["codigo"]
        itens = por_esfera[codigo]
        grupos.append(
            {
                "codigo": codigo,
                "nome": meta["nome"],
                "subtitulo": meta["subtitulo"],
                "nota_cobertura": meta["nota_cobertura"],
                "aviso_sem_coletor": meta["aviso_sem_coletor"],
                "casas": itens,
                "total_casas": len(itens),
                "total_eventos": sum(item.total_eventos for item in itens),
                "tem_cobertura_direta": len(itens) > 0,
            }
        )
    return grupos


def _construir_termometro(casa: CasaDetalheSchema) -> dict[str, object]:
    """Monta indicadores humanos e proporções da barra do termômetro da Casa."""
    total_referencia = (
        casa.total_aprovados
        + casa.total_rejeitados
        + casa.total_em_pauta
        + casa.total_em_tramitacao
    )

    def _pct(valor: int) -> float:
        if total_referencia <= 0 or valor <= 0:
            return 0.0
        return round((valor * 100.0) / total_referencia, 1)

    return {
        "aprovados": casa.total_aprovados,
        "rejeitados": casa.total_rejeitados,
        "em_pauta": casa.total_em_pauta,
        "em_tramitacao": casa.total_em_tramitacao,
        "total_referencia": total_referencia,
        "pct_aprovados": _pct(casa.total_aprovados),
        "pct_rejeitados": _pct(casa.total_rejeitados),
        "pct_em_pauta": _pct(casa.total_em_pauta),
        "pct_em_tramitacao": _pct(casa.total_em_tramitacao),
    }


def _renderizar_erro_indisponivel(request: Request, *, vary_htmx: bool = False) -> HTMLResponse:
    """Renderiza página amigável HTTP 503 quando a camada Gold estiver indisponível."""
    return render_template(
        request,
        "pages/erro.html",
        {
            "pagina_ativa": "casas",
            "erro_codigo": 503,
            "erro_titulo": "Dados temporariamente indisponíveis",
            "erro_descricao": (
                "A base consolidada de eventos legislativos ainda não está disponível "
                "para consulta. Tente novamente em alguns instantes."
            ),
            "erro_acao_primaria_url": "/",
            "erro_acao_primaria_label": "Voltar ao início",
            "erro_acao_secundaria_url": "/casas",
            "erro_acao_secundaria_label": "Tentar novamente",
        },
        status_code=503,
        vary_htmx=vary_htmx,
    )


@router.get("", response_class=HTMLResponse, include_in_schema=False)
def pagina_casas(request: Request, con: DbConn) -> HTMLResponse:
    """Renderiza o diretório de Casas Legislativas agrupado por esfera federativa.

    Rota declarada como `def` (síncrona) para execução segura no threadpool
    com DuckDB em modo `read_only=True`.
    """
    try:
        resposta = casas_service.listar_casas(con)
    except ViewGoldIndisponivelError:
        return _renderizar_erro_indisponivel(request)

    grupos_esfera = _agrupar_casas_por_esfera(resposta.itens)
    total_eventos_geral = sum(item.total_eventos for item in resposta.itens)

    return render_template(
        request,
        "pages/casas.html",
        {
            "pagina_ativa": "casas",
            "grupos_esfera": grupos_esfera,
            "total_casas": resposta.total_casas,
            "total_eventos_geral": total_eventos_geral,
        },
    )


@router.get("/{casa_slug}", response_class=HTMLResponse, include_in_schema=False)
def pagina_casa_detalhe(
    casa_slug: str,
    request: Request,
    con: DbConn,
    estagio: str | None = None,
    topico: str | None = None,
    ordenar_por: str | None = None,
    limit: str | None = None,
    offset: str | None = None,
) -> HTMLResponse:
    """Renderiza o perfil individual de uma Casa Legislativa ou fragmento HTMX do feed.

    Rota declarada como `def` (síncrona) para consulta read-only ao DuckDB no threadpool.
    Retorna sempre `Vary: HX-Request` para proteger o cache de navegação do navegador.
    """
    try:
        casa = casas_service.obter_casa(con, casa_slug)
    except ViewGoldIndisponivelError:
        return _renderizar_erro_indisponivel(request, vary_htmx=True)

    if casa is None:
        return render_template(
            request,
            "pages/erro.html",
            {
                "pagina_ativa": "casas",
                "erro_codigo": 404,
                "erro_titulo": "Casa Legislativa não encontrada",
                "erro_descricao": (
                    "Não encontramos nenhuma Casa Legislativa com esse endereço na base "
                    "monitorada. Confira o diretório de Casas disponíveis ou volte à página inicial."
                ),
                "erro_acao_primaria_url": "/casas",
                "erro_acao_primaria_label": "Ver todas as Casas Legislativas",
                "erro_acao_secundaria_url": "/",
                "erro_acao_secundaria_label": "Voltar ao início",
            },
            status_code=404,
            vary_htmx=True,
        )

    estagio_val = _parse_estagio_defensivo(estagio)
    topico_val = _parse_topico_defensivo(topico)
    ordenar_val = _parse_ordenacao_defensivo(ordenar_por)
    limit_val = _parse_int_defensivo(limit, _LIMIT_PADRAO, minimo=1, maximo=_LIMIT_MAXIMO)
    offset_val = _parse_int_defensivo(offset, 0, minimo=0)

    filtros_query = FiltrosEventosQuery(
        casa=casa.casa_slug,
        estagio=estagio_val,
        topico=topico_val,
        ordenar_por=ordenar_val,
        limit=limit_val,
        offset=offset_val,
    )

    try:
        eventos_resp = eventos_service.listar_eventos(con, filtros_query)
    except ViewGoldIndisponivelError:
        return _renderizar_erro_indisponivel(request, vary_htmx=True)

    filtros_ativos: dict[str, object] = {}
    if estagio_val is not None:
        filtros_ativos["estagio"] = estagio_val
    if topico_val is not None:
        filtros_ativos["topico"] = topico_val
    if ordenar_val != "data_desc":
        filtros_ativos["ordenar_por"] = ordenar_val
    if limit_val != _LIMIT_PADRAO:
        filtros_ativos["limit"] = limit_val

    topico_ativo_nome: str | None = None
    if topico_val is not None:
        for item_topico in casa.top_topicos:
            if item_topico.slug == topico_val:
                topico_ativo_nome = item_topico.nome
                break
        if topico_ativo_nome is None:
            topico_ativo_nome = topico_val

    base_casa_url = f"/casas/{casa.casa_slug}"
    estagio_contagens: dict[str, int] = {
        "": casa.total_eventos,
        "PAUTADO": casa.total_em_pauta,
        "VOTADO": casa.total_votacoes,
        "EM_TRAMITACAO": casa.total_em_tramitacao,
    }

    contexto: dict[str, object] = {
        "pagina_ativa": "casas",
        "casa": casa,
        "termometro": _construir_termometro(casa),
        "eventos": eventos_resp.itens,
        "paginacao": eventos_resp.paginacao,
        "estagio_atual": estagio_val or "",
        "estagio_contagens": estagio_contagens,
        "topico_ativo": topico_val,
        "topico_ativo_nome": topico_ativo_nome,
        "filtros_ativos": filtros_ativos,
        "base_casa_url": base_casa_url,
        "hx_target": "#casa-feed",
        "url_canonica": str(request.url),
    }

    if is_htmx_request(request):
        return render_template(
            request,
            "partials/_casa_feed.html",
            contexto,
            vary_htmx=True,
        )

    return render_template(
        request,
        "pages/casa_detalhe.html",
        contexto,
        vary_htmx=True,
    )
