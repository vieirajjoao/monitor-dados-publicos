"""Roteador SSR (Jinja2) para a página dedicada de detalhe de evento legislativo (Issue #29).

Camada fina sobre `src/api/services/eventos_service.py`:
- `GET /eventos/{evento_id:path}`: página completa SSR com meta tags SEO/OpenGraph e
  Twitter Card sob autoescape, mini linha do tempo de tramitação, placar visual,
  glossário interativo `<glossario-popover>`, `<details>` com texto técnico oficial e
  link externo sanitizado via `safe_url`.
"""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from src.api.dependencies import DbConn
from src.api.services import ViewGoldIndisponivelError, eventos_service
from src.web.templating import render_template

router = APIRouter(prefix="/eventos")

_PASSOS_TRAMITACAO: tuple[tuple[str, str, str], ...] = (
    (
        "EM_TRAMITACAO",
        "Em tramitação",
        "Proposta registrada e em análise no órgão responsável.",
    ),
    (
        "PAUTADO",
        "Em pauta",
        "Matéria incluída na pauta ou pronta para deliberação.",
    ),
    (
        "VOTADO",
        "Já votado",
        "Decisão deliberada em votação com registro oficial.",
    ),
)

_INDICE_ESTAGIO: dict[str, int] = {
    "EM_TRAMITACAO": 0,
    "PAUTADO": 1,
    "VOTADO": 2,
}


def _resumir_meta_description(texto: str | None, fallback: str, *, limite: int = 160) -> str:
    """Compacta texto para `<meta name="description">` / `og:description` sem cortar palavras."""
    candidato = " ".join((texto or "").split())
    if not candidato:
        candidato = " ".join(fallback.split())
    if len(candidato) <= limite:
        return candidato
    cortado = candidato[: limite - 1].rsplit(" ", 1)[0].rstrip(" ,;:-")
    if not cortado:
        cortado = candidato[: limite - 1]
    return f"{cortado}…"


def _construir_linha_tempo(estagio_evento: str | None) -> list[dict[str, object]]:
    """Constrói os 3 passos da mini linha do tempo marcando o estágio atual."""
    chave = (estagio_evento or "").strip().upper()
    indice_atual = _INDICE_ESTAGIO.get(chave, 0)

    passos: list[dict[str, object]] = []
    for idx, (codigo, rotulo, descricao) in enumerate(_PASSOS_TRAMITACAO):
        if idx < indice_atual:
            estado = "concluido"
        elif idx == indice_atual:
            estado = "atual"
        else:
            estado = "futuro"
        passos.append(
            {
                "codigo": codigo,
                "rotulo": rotulo,
                "descricao": descricao,
                "estado": estado,
                "atual": idx == indice_atual,
            }
        )
    return passos


@router.get("/{evento_id:path}", response_class=HTMLResponse, include_in_schema=False)
def pagina_evento_detalhe(
    evento_id: str,
    request: Request,
    con: DbConn,
) -> HTMLResponse:
    """Renderiza a página dedicada SSR de um evento legislativo com SEO/OpenGraph.

    Usa `:path` para aceitar IDs compostos com múltiplos `:` (literais ou `%3A`) e
    eventuais barras `/`. Declarada como `def` síncrona para consulta DuckDB no threadpool.
    """
    evento_id_limpo = evento_id.strip()
    if not evento_id_limpo:
        return render_template(
            request,
            "pages/erro.html",
            {
                "pagina_ativa": "",
                "erro_codigo": 404,
                "erro_titulo": "Evento legislativo não encontrado",
                "erro_descricao": (
                    "O identificador informado não corresponde a nenhum evento registrado "
                    "na plataforma."
                ),
                "erro_acao_primaria_url": "/casas",
                "erro_acao_primaria_label": "Explorar Casas Legislativas",
                "erro_acao_secundaria_url": "/",
                "erro_acao_secundaria_label": "Voltar ao início",
            },
            status_code=404,
        )

    try:
        evento = eventos_service.obter_evento(con, evento_id_limpo)
    except ViewGoldIndisponivelError:
        return render_template(
            request,
            "pages/erro.html",
            {
                "pagina_ativa": "",
                "erro_codigo": 503,
                "erro_titulo": "Dados temporariamente indisponíveis",
                "erro_descricao": (
                    "A base consolidada de eventos legislativos não está disponível no momento. "
                    "Tente novamente em alguns instantes."
                ),
                "erro_acao_primaria_url": "/",
                "erro_acao_primaria_label": "Voltar ao início",
                "erro_acao_secundaria_url": "/casas",
                "erro_acao_secundaria_label": "Ver Casas Legislativas",
            },
            status_code=503,
        )

    if evento is None:
        return render_template(
            request,
            "pages/erro.html",
            {
                "pagina_ativa": "",
                "erro_codigo": 404,
                "erro_titulo": "Evento legislativo não encontrado",
                "erro_descricao": (
                    "Não localizamos esta votação ou proposição na base atual. Ela pode ter "
                    "sido removida ou o endereço pode estar incompleto."
                ),
                "erro_acao_primaria_url": "/casas",
                "erro_acao_primaria_label": "Explorar Casas Legislativas",
                "erro_acao_secundaria_url": "/",
                "erro_acao_secundaria_label": "Voltar ao início",
            },
            status_code=404,
        )

    fallback_desc = f"{evento.rotulo_oficial} — {evento.titulo_amigavel}"
    meta_descricao = _resumir_meta_description(evento.resumo_cidadao, fallback_desc)
    linha_tempo = _construir_linha_tempo(evento.estagio_evento)
    ufs_visiveis = [uf for uf in evento.ufs_relacionadas if uf and uf != "BR"]

    return render_template(
        request,
        "pages/evento_detalhe.html",
        {
            "pagina_ativa": "",
            "evento": evento,
            "meta_descricao": meta_descricao,
            "url_canonica": str(request.url),
            "linha_tempo": linha_tempo,
            "ufs_visiveis": ufs_visiveis,
        },
    )
