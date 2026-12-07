# Regras do Repositório — Monitor de Dados Públicos Brasileiros (v0.2+)

Antes de propor ou alterar código estrutural, leia `README.md` e verifique a estrutura em `config/` e `src/`.

## 1. Stack e Padrões Obrigatórios
- **Runtime:** Python 3.12+ dentro do ambiente virtual `.venv`.
- **Ingestão e Validação:** `httpx` + `Pydantic v2` + `PyYAML`.
- **Dados e Geoprocessamento:** Arquitetura Medallion (`Bronze -> Silver Parquet -> Gold DuckDB`) com `duckdb`, `pyarrow` e `geopandas` (`EPSG:4326`).
- **Camada Web/API (Milestone 3):** `FastAPI` + `uvicorn` + `ORJSONResponse` + `StaticFiles` (respeitando `lifespan`, `APIRouter`, `Depends` e `TestClient`).
- **Configuração:** `config/settings.yaml`, `config/keywords.yaml` e `config/glossary.yaml` (nomenclatura em inglês para arquivos de código/configuração recentes: `glossary.py` e `glossary.yaml`).
- **Tipagem e Qualidade:** use *type hints* completos (`from __future__ import annotations`) em funções públicas e modelos Pydantic; evite `Any` sem necessidade real.
- **Idioma:** código de domínio, comentários técnicos, mensagens de interface/alertas e commits semânticos em **português (pt-BR)** (`feat:`, `fix:`, `chore:`, `docs:`, `refactor:`, `test:`).

## 2. Regra de Ouro de Arquitetura (Isolamento de Camadas e Concorrência)
- **Separação estrita da Medallion:**
  - `src/ingestion/`: apenas coleta externa, cache local na Bronze, *rate limiting* e resiliência HTTP. **PROIBIDO** abrir DuckDB ou importar `fastapi` aqui.
  - `src/transform/` e `src/alerts/`: transformação, normalização, geoprocessamento, glossário, sumarização e regras de alerta. **PROIBIDO** importar `fastapi` ou `starlette` nestes módulos.
  - `src/api/` e `src/app/`: camadas finas de apresentação/servimento. Apenas validam parâmetros, abrem DuckDB em modo `read_only=True` (via `Depends`), consultam views/tabelas Gold e retornam respostas serializadas.
- **DuckDB Single-Writer vs. FastAPI:**
  - A API FastAPI **NUNCA** deve abrir `data/gold/monitor.duckdb` em modo escrita (`read_only=False`).
  - Rotas FastAPI que executam queries síncronas no DuckDB **DEVEM** ser declaradas como `def` (e não `async def`) para que o FastAPI as despache no *threadpool* sem bloquear o *event loop*.
- **Integridade de Dados Persistentes:**
  - Recargas do `normalizer.py` **NUNCA** podem apagar `fato_ato_enriquecimento` (cache de linguagem simples) nem apagar registros de `fato_ato_tema` com `origem = 'KEYWORD_ENGINE'`.
- **Isolamento de Runtime (Pipeline vs. Serviço Web):** `src/api/` e `src/web/` formam o runtime web leve e **NUNCA** devem importar dependências pesadas de ingestão/geoprocessamento (`geopandas`, `pyarrow`, `shapely`, `httpx`) nem módulos de `src.ingestion`, `src.transform` ou `src.alerts`. A fronteira entre os dois runtimes são apenas os arquivos Gold (`monitor.duckdb` e `mapa_regionalizado.geojson`).
- **Camada SSR (`src/web/`):** rotas HTML com `Jinja2Templates` + HTMX devem reutilizar `src/api/services/` (zero SQL duplicado), usar `def` síncrono com `DbConn` (`read_only=True`), incluir `Vary: HX-Request` em respostas condicionais e proibir `| safe` sobre dados do banco.

## 3. Segurança, Segredos e Uso Responsável de APIs Públicas
- **Segredos:** NUNCA leia, imprima, registre em log ou commite arquivos `.env*` reais (exceto `.env.example`), chaves privadas ou tokens (`GEMINI_API_KEY`, `OPENAI_API_KEY`, `MONITOR_WEBHOOK_URL`, `GH_TOKEN`).
- **Proteção contra vazamento e injeção:**
  - Use **sempre** queries parametrizadas (`?`) no DuckDB; nunca concatene input de usuário/query string em SQL.
  - Mantenha `strict_content_type=True` (padrão do FastAPI) e configure CORS explicitamente (evitar `allow_origins=["*"]` com `allow_credentials=True`).
  - Em HTML/JS gerado ou estático, escape dados serializados (ex.: `_json_para_script`) e evite injeção insegura de conteúdo externo não sanitizado.
- **Rate Limiting e Boas Práticas em APIs Governamentais:**
  - Senado Federal: respeitar estritamente `< 10 req/s` (`StrictRateLimiter`), monitorar cabeçalhos `Deprecation`, `Sunset` e `Link`, e nunca usar rotas depreciadas (`/materia/...`).
  - Querido Diário / Câmara / IBGE: respeitar *delays*, paginação e cache local na Bronze; não aplicar *retry* em erros HTTP `4xx` permanentes (`400`, `404`).
- **Isolamento em Testes:**
  - Testes automatizados (`tests/`) **NUNCA** devem fazer chamadas de rede reais nem ler/escrever em `data/bronze/`, `data/silver/` ou `data/gold/monitor.duckdb`. Use exclusivamente `tmp_path` e mocks (`httpx.MockTransport` / `monkeypatch`).

## 4. Limites Estritos de Ação do Agente (Aprovação Obrigatória)
O agente **NUNCA** deve executar as ações abaixo sem confirmação explícita do usuário na mensagem atual:
1. **Git / GitHub destrutivo ou em branches protegidas:**
   - `git push` para `main` ou `develop`
   - `git push --force` / `--force-with-lease` em qualquer branch
   - `git reset --hard`, `git clean -fd`, deletar branches remotas ou tags
   - `gh pr merge`, `gh repo delete`, `gh release create` ou qualquer escrita via `gh api` (POST/PUT/PATCH/DELETE)
   - `git commit` ou `git push` automáticos sem apresentar resumo e validação antes
2. **Banco de dados, dados locais e infraestrutura:**
   - Apagar ou sobrescrever `data/gold/monitor.duckdb` ou `data/bronze/` fora de execução explícita solicitada pelo usuário
   - Executar SQL destrutivo (`DROP`, `TRUNCATE`, `DELETE` sem escopo) contra o banco real
   - Disparar chamadas pagas de LLM (`summarizer.py` sem `--sem-llm`) ou webhooks reais (`MONITOR_WEBHOOK_URL`) sem autorização explícita
   - Criar, alterar ou remover recursos no Google Cloud (`gcloud`)
3. **Dependências:**
   - Atualizar *major versions* ou adicionar pacotes pesados não solicitados em `requirements.txt` / `pyproject.toml` sem aprovação prévia

## 5. Fluxo de Trabalho e Validação Obrigatória
- Trabalhe **sempre** na branch de feature/teste atual (nunca diretamente em `main` ou `develop`).
- Antes de concluir qualquer alteração de código, execute e confirme passagem limpa em:
  1. Suíte de testes offline:
     ```bash
     pytest -v
     ```
  2. Validação sintática e de lint (quando `ruff` estiver instalado):
     ```bash
     python -m compileall -q src tests
     ruff check src tests
     ```
  3. Se a tarefa envolver LLM/webhook/API, valide com variáveis *dummy* em memória (sem criar `.env` real):
     ```bash
     GEMINI_API_KEY="" OPENAI_API_KEY="" MONITOR_WEBHOOK_URL="" pytest -v
     ```
- Ao finalizar uma tarefa, apresente um resumo objetivo contendo:
  - Arquivos criados/alterados;
  - Decisões técnicas e eventuais bugs encontrados;
  - Resultado completo das validações (quantidade de testes, tempo de execução e cobertura quando aplicável);
  **antes** de executar qualquer `git commit` ou `git push`.