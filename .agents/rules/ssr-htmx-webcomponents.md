---
trigger: glob
globs: src/web/**, src/app/static/**, src/api/services/**
description: Padrões de SSR com Jinja2, HTMX, Web Components em Light DOM, SEO/OpenGraph e isolamento do runtime web.
---

# Regras da Camada Web SSR, HTMX e Web Components (`src/web/` e `src/app/static/`)

## 1. Isolamento de Runtime e Zero Duplicação de SQL
- **Runtime web leve:** `src/api/` e `src/web/` **NUNCA** podem importar `geopandas`, `pyarrow`, `shapely`, `pyproj`, `pyogrio`, `httpx` ou módulos de `src.ingestion`, `src.transform` e `src.alerts`.
- **Fonte única de consultas:** toda leitura no DuckDB fica em `src/api/services/` (usando sempre SQL parametrizado `?` e `DbConn` em modo `read_only=True`). Rotas JSON (`src/api/routers/`) e rotas SSR (`src/web/routers/`) chamam os mesmos serviços.
- **Rotas síncronas (`def`):** todas as rotas SSR que consultam DuckDB devem ser declaradas como `def` (nunca `async def`), com `response_class=HTMLResponse` e `include_in_schema=False` (preservando o `/openapi.json` limpo para a API REST).

## 2. Jinja2 e Segurança Anti-XSS
- Configure `Jinja2Templates` com `autoescape=True`.
- **Assinatura moderna obrigatória (Starlette/FastAPI atual):** use sempre `templates.TemplateResponse(request=request, name="...", context={...})` — nunca a forma legada `TemplateResponse("...", {"request": request})`.
- **Proibido `| safe` em dados do banco/API:** todo conteúdo vindo do DuckDB deve passar pelo autoescape do Jinja2.
- **URLs externas sanitizadas:** todo `href` vindo de `url_origem` deve passar pelo filtro `safe_url` (aceitando estritamente `http://` e `https://`) e abrir com `target="_blank" rel="noopener noreferrer"`.

## 3. Padrões HTMX e Navegação
- Sempre que uma mesma URL servir página completa (navegação normal) e fragmento parcial (quando `request.headers.get("HX-Request") == "true"`), adicione obrigatoriamente `Vary: HX-Request` no header da resposta para evitar corrupção do cache do botão Voltar do navegador.
- Use `hx-push-url="true"` nas trocas de filtros, abas de estágio e paginação para manter URLs compartilháveis.
- Trate códigos de status HTTP semanticamente (`404` com template amigável para evento ou Casa inexistente; `503` se o banco Gold estiver indisponível).

## 4. Web Components Nativos (Apenas Ilhas Interativas)
- Use Custom Elements em **Light DOM** (sem Shadow DOM) para compatibilidade plena com Leaflet e tokens CSS globais.
- Implemente `disconnectedCallback()` para destruir instâncias do Leaflet (`map.remove()`), cancelar `AbortController` e remover listeners globais.
- **Zero `innerHTML` com dados dinâmicos:** construa nós DOM no JS exclusivamente com `document.createElement` e `textContent`.

## 5. Experiência Cidadã (UX)
- Tema **claro editorial** como padrão (`data-theme="light"`), com alternância opcional para modo escuro persistida em `localStorage`.
- Nunca exponha jargão técnico de engenharia na interface (`CRITICA`, `repercussao_score`, `atos_diretos`, `MENCAO_TEXTUAL`). Use sempre os tradutores de rótulo em `src/web/templating.py` (`Urgente`, `Mais relevantes`, `Decisões locais`, `Projetos federais que citam o estado`).