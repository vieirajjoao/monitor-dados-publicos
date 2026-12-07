"""Motor de templates Jinja2, filtros cidadãos pt-BR e helpers HTMX para a camada SSR.

Regras obrigatórias:
- Runtime web leve: sem imports de `geopandas`, `pyarrow`, `shapely`, `pyproj`,
  `pyogrio`, `httpx` ou módulos da pipeline (`src.ingestion`, `src.transform`, `src.alerts`).
- `autoescape=True` habilitado incondicionalmente no ambiente Jinja2.
- Assinatura moderna do Starlette/FastAPI:
  `templates.TemplateResponse(request=request, name=..., context=..., status_code=...)`.
- Header `Vary: HX-Request` injetado via `vary_htmx=True` sempre que a mesma URL
  puder servir página completa ou fragmento HTMX.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime
from pathlib import Path
from urllib.parse import quote, urlencode, urlparse

import jinja2
from fastapi import Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

TEMPLATES_DIR: Path = Path(__file__).resolve().parent / "templates"

_MESES_ABREV_PT_BR: dict[int, str] = {
    1: "jan.",
    2: "fev.",
    3: "mar.",
    4: "abr.",
    5: "mai.",
    6: "jun.",
    7: "jul.",
    8: "ago.",
    9: "set.",
    10: "out.",
    11: "nov.",
    12: "dez.",
}

_LABELS_IMPACTO: dict[str, str] = {
    "CRITICA": "Urgente",
    "ALTA": "Alta atenção",
    "MEDIA": "Em destaque",
    "BAIXA": "Informativo",
}

_CLASSES_IMPACTO: dict[str, str] = {
    "CRITICA": "urgente",
    "ALTA": "alta",
    "MEDIA": "destaque",
    "BAIXA": "informativo",
}

_LABELS_ESTAGIO: dict[str, str] = {
    "PAUTADO": "Em pauta",
    "VOTADO": "Já votado",
    "EM_TRAMITACAO": "Em tramitação",
}

_CLASSES_ESTAGIO: dict[str, str] = {
    "PAUTADO": "pautado",
    "VOTADO": "votado",
    "EM_TRAMITACAO": "tramitacao",
}

_LABELS_ESFERA: dict[str, str] = {
    "FEDERAL": "Federal",
    "ESTADUAL": "Estadual",
    "MUNICIPAL": "Municipal",
}

_ESQUEMAS_URL_SEGUROS: frozenset[str] = frozenset({"http", "https"})


def _converter_para_date(valor: date | datetime | str | None) -> date | None:
    """Converte `date`, `datetime` ou string ISO-8601 para `date` sem levantar exceção."""
    if valor is None:
        return None
    if isinstance(valor, datetime):
        return valor.date()
    if isinstance(valor, date):
        return valor
    if isinstance(valor, str):
        texto = valor.strip()
        if not texto:
            return None
        normalizado = f"{texto[:-1]}+00:00" if texto.endswith("Z") else texto
        try:
            return date.fromisoformat(normalizado[:10])
        except ValueError:
            try:
                return datetime.fromisoformat(normalizado).date()
            except ValueError:
                return None
    return None


def data_relativa(
    valor: date | datetime | str | None,
    *,
    referencia: date | None = None,
) -> str:
    """Formata uma data em linguagem relativa pt-BR ou data editorial curta.

    Exemplos:
    - Hoje, Ontem, Há 3 dias
    - Amanhã, Em 4 dias
    - 15 abr. 2026 (independente de locale do sistema operacional)
    - Sem data (para valores ausentes ou inválidos)
    """
    data_alvo = _converter_para_date(valor)
    if data_alvo is None:
        return "Sem data"

    hoje = referencia if referencia is not None else date.today()
    delta_dias = (hoje - data_alvo).days

    if delta_dias == 0:
        return "Hoje"
    if delta_dias == 1:
        return "Ontem"
    if 2 <= delta_dias <= 6:
        return f"Há {delta_dias} dias"
    if delta_dias == -1:
        return "Amanhã"
    if -7 <= delta_dias <= -2:
        return f"Em {-delta_dias} dias"

    mes = _MESES_ABREV_PT_BR[data_alvo.month]
    return f"{data_alvo.day} {mes} {data_alvo.year}"


def label_impacto(severidade: str | None) -> str:
    """Traduz severidade interna (`CRITICA`, `ALTA`, `MEDIA`, `BAIXA`) para rótulo cidadão."""
    if not isinstance(severidade, str):
        return "Informativo"
    return _LABELS_IMPACTO.get(severidade.strip().upper(), "Informativo")


def classe_impacto(severidade: str | None) -> str:
    """Retorna modificador CSS seguro (whitelist) correspondente ao nível de atenção."""
    if not isinstance(severidade, str):
        return "informativo"
    return _CLASSES_IMPACTO.get(severidade.strip().upper(), "informativo")


def label_estagio(estagio: str | None) -> str:
    """Traduz estágio de tramitação (`PAUTADO`, `VOTADO`, `EM_TRAMITACAO`) para pt-BR."""
    if not isinstance(estagio, str):
        return "Em tramitação"
    return _LABELS_ESTAGIO.get(estagio.strip().upper(), "Em tramitação")


def classe_estagio(estagio: str | None) -> str:
    """Retorna modificador CSS seguro (whitelist) correspondente ao estágio de tramitação."""
    if not isinstance(estagio, str):
        return "tramitacao"
    return _CLASSES_ESTAGIO.get(estagio.strip().upper(), "tramitacao")


def label_esfera(esfera: str | None) -> str:
    """Traduz esfera legislativa (`FEDERAL`, `ESTADUAL`, `MUNICIPAL`) para pt-BR."""
    if not isinstance(esfera, str):
        return "Não informada"
    return _LABELS_ESFERA.get(esfera.strip().upper(), "Não informada")


def safe_url(url: str | None) -> str:
    """Valida URL externa aceitando estritamente `http://` e `https://` com host válido.

    Retorna string vazia (`""`) para URLs ausentes, malformadas ou com esquemas
    inseguros (`javascript:`, `data:`, `vbscript:` etc.), evitando qualquer risco
    de renderizar `"None"` literal caso interpolada diretamente em um template.
    """
    if not isinstance(url, str):
        return ""
    limpa = url.strip()
    if not limpa:
        return ""
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in limpa):
        return ""

    parsed = urlparse(limpa)
    if parsed.scheme.lower() not in _ESQUEMAS_URL_SEGUROS:
        return ""
    if not parsed.netloc:
        return ""
    return limpa


def urlencode_path(valor: object) -> str:
    """Codifica com segurança um segmento de path URL (incluindo IDs com `:` e `/`)."""
    if valor is None:
        return ""
    return quote(str(valor), safe="")


def montar_query(
    filtros: Mapping[str, object] | None = None,
    *,
    atualizar: Mapping[str, object] | None = None,
    remover: Iterable[str] = (),
) -> str:
    """Monta querystring URL (`?a=1&b=2` ou `""`) preservando filtros ativos sem nulos/vazios."""
    combinados: dict[str, str] = {}
    excluidos = set(remover)

    if filtros:
        for chave, valor in filtros.items():
            if chave in excluidos or valor is None:
                continue
            texto = str(valor).strip()
            if texto:
                combinados[chave] = texto

    if atualizar:
        for chave, valor in atualizar.items():
            if valor is None:
                combinados.pop(chave, None)
                continue
            texto = str(valor).strip()
            if texto:
                combinados[chave] = texto
            else:
                combinados.pop(chave, None)

    if not combinados:
        return ""
    return f"?{urlencode(combinados)}"


def _criar_ambiente_jinja(diretorio_templates: Path = TEMPLATES_DIR) -> jinja2.Environment:
    """Cria ambiente Jinja2 com autoescape obrigatório e filtros/globals pt-BR registrados."""
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(str(diretorio_templates)),
        autoescape=True,
        trim_blocks=True,
        lstrip_blocks=True,
    )
    env.filters.update(
        {
            "data_relativa": data_relativa,
            "label_impacto": label_impacto,
            "classe_impacto": classe_impacto,
            "label_estagio": label_estagio,
            "classe_estagio": classe_estagio,
            "label_esfera": label_esfera,
            "safe_url": safe_url,
            "urlencode_path": urlencode_path,
        }
    )
    env.globals["montar_query"] = montar_query
    return env


templates: Jinja2Templates = Jinja2Templates(env=_criar_ambiente_jinja())


def is_htmx_request(request: Request) -> bool:
    """Retorna `True` quando a requisição foi iniciada pelo HTMX (`HX-Request: true`)."""
    return request.headers.get("HX-Request", "").strip().lower() == "true"


def _mesclar_vary_htmx(headers: Mapping[str, str] | None) -> dict[str, str]:
    """Garante `HX-Request` no cabeçalho `Vary` preservando valores existentes."""
    resultado = dict(headers) if headers else {}
    chave_vary: str | None = None
    for chave in resultado:
        if chave.lower() == "vary":
            chave_vary = chave
            break

    if chave_vary is None:
        resultado["Vary"] = "HX-Request"
        return resultado

    partes = [parte.strip() for parte in resultado[chave_vary].split(",") if parte.strip()]
    if not any(parte.lower() == "hx-request" for parte in partes):
        partes.append("HX-Request")
    resultado[chave_vary] = ", ".join(partes)
    return resultado


def render_template(
    request: Request,
    template_name: str,
    context: Mapping[str, object] | None = None,
    status_code: int = 200,
    vary_htmx: bool = False,
    *,
    headers: Mapping[str, str] | None = None,
) -> HTMLResponse:
    """Renderiza template Jinja2 via assinatura moderna do Starlette/FastAPI.

    Quando `vary_htmx=True`, injeta `Vary: HX-Request` na resposta para impedir
    corrupção do cache de navegação (botão Voltar) quando a mesma URL serve
    página completa e fragmento parcial HTMX.
    """
    resposta_headers: dict[str, str] | None = (
        _mesclar_vary_htmx(headers)
        if vary_htmx
        else (dict(headers) if headers else None)
    )
    return templates.TemplateResponse(
        request=request,
        name=template_name,
        context=dict(context) if context is not None else {},
        status_code=status_code,
        headers=resposta_headers,
    )
