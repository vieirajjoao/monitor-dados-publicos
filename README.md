# 🇧🇷 Monitor de Dados Públicos Brasileiros (`monitor-dados-publicos`)

> **Status do Projeto:** 🚀 **Em evolução ativa (MVP v0.4 completo de ponta a ponta)**  
> A plataforma completa — ingestão multiesfera, arquitetura Medallion, enriquecimento geoespacial, motor de alertas, linguagem simples com glossário de ritos, orquestrador com troca atômica, API REST FastAPI, dashboard Leaflet dinâmico e suíte de 96 testes offline (92% de cobertura) — já está operacional. Integrações estaduais reais, agendamento em nuvem e deploy em container estão no roadmap.

---

## 🧭 O que é este projeto? (Visão para todos os públicos)

Todos os dias, centenas de projetos de lei, medidas provisórias, votações em plenário e atos em diários oficiais são publicados em diferentes portais do governo brasileiro — quase sempre em linguagem jurídica densa e espalhada por vários sistemas.

O **`monitor-dados-publicos`** automatiza esse acompanhamento em cinco passos:

1. **Coleta automática e gratuita:** busca dados públicos oficiais diretamente da Câmara dos Deputados, do Senado Federal, de Diários Oficiais Municipais (Querido Diário) e das malhas geográficas do IBGE — sem exigir senhas nem APIs pagas.
2. **Organização em um único banco analítico:** limpa, deduplica, relaciona votações às proposições afetadas e padroniza tudo em uma base unificada.
3. **Alertas temáticos inteligentes:** analisa ementas e votações contextualizadas, classificando ocorrências por gravidade (`CRÍTICA`, `ALTA`, `MÉDIA`, `BAIXA`) em temas configuráveis (saúde, educação, orçamento, segurança, tecnologia, recortes regionais etc.).
4. **Tradução para linguagem cidadã:** gera títulos amigáveis, resumos acessíveis e notas explicativas de ritos legislativos (como *Requerimento de Urgência*, *PEC*, *MPV*, *Substitutivo*, *CCJC*) usando motor determinístico gratuito (com suporte opcional a LLM).
5. **Painel e mapa regionalizado interativo:** serve uma aplicação web via FastAPI com mapa coroplético dinâmico, filtros por tópico, esfera, UF, município, severidade, busca livre e modal detalhado de cada evento.

---

## 🏗️ Arquitetura Técnica (Medallion + API Read-Only)

O projeto adota a **Arquitetura Medallion** em **Python 3.12+**, com escrita isolada em banco temporário e troca atômica (`os.replace`) para coexistir com a API FastAPI abrindo o DuckDB estritamente em modo `read_only=True`:

```text
APIs Públicas (IBGE, Câmara, Senado, Querido Diário, ALEs)
        │  src/pipeline.py (isolamento de falha por fonte)
        ▼
┌─────────────────────────────────────────────────────────────┐
│  🥉 CAMADA BRONZE (data/bronze/)                            │
│  Dados brutos em JSON/GeoJSON com cache local e retries     │
└─────────────────────────────────────────────────────────────┘
        │  src/transform/normalizer.py
        ▼
┌─────────────────────────────────────────────────────────────┐
│  🥈 CAMADA SILVER (data/silver/)                            │
│  Tabelas limpas e deduplicadas em Parquet / GeoParquet      │
└─────────────────────────────────────────────────────────────┘
        │  geo_enrichment.py → alerts/engine.py →
        │  summarizer.py (cache persistente) → gold_views.py
        │  (escrita em monitor.duckdb.tmp + CHECKPOINT + os.replace)
        ▼
┌─────────────────────────────────────────────────────────────┐
│  🥇 CAMADA GOLD (data/gold/)                                │
│  • monitor.duckdb (tabelas canônicas + views consolidadas)  │
│  • mapa_regionalizado.geojson (malhas + métricas)           │
└─────────────────────────────────────────────────────────────┘
        │  DuckDB read_only=True (Depends) + app.state cache
        ▼
┌─────────────────────────────────────────────────────────────┐
│  🌐 API REST & FRONTEND (src/api/ + src/app/static/)        │
│  • FastAPI + Pydantic v2 + Swagger (/docs)                  │
│  • Dashboard interativo Leaflet.js + OpenStreetMap (/)      │
└─────────────────────────────────────────────────────────────┘
```

### Fontes de Dados e Regras Operacionais

| Fonte | Esfera | Estratégia Técnica |
| :--- | :--- | :--- |
| **IBGE Malhas (v3) & Localidades (v1)** | Nacional / Estadual / Municipal | Download de GeoJSON (`qualidade=intermediaria`) e extração de centroides (`lat`/`lon`) e área via `/metadados`, indexados por `codigo_ibge`. |
| **Câmara dos Deputados (API v2)** | Federal | Ingestão híbrida: arquivos estáticos anuais em *streaming* com escrita atômica (`.part`) para carga histórica (`proposicoes`, `proposicoesTemas`, `votacoes`, `votacoesProposicoes`) + API REST paginada via HATEOAS (`rel="next"`) e catálogo oficial de temas. |
| **Senado Federal (OAS 3.1)** | Federal | *Rate limiter* estrito (`< 10 req/s`, padrão `5 req/s`), *jitter* para evitar horários redondos, rotas atuais (`/processo`, `/votacao`, `/plenario`, catálogo de assuntos e detalhes) e monitoramento automático dos cabeçalhos `Deprecation`, `Sunset` e `Link`. |
| **Querido Diário (OKBR)** | Municipal | Consulta a `api.queridodiario.org.br/gazettes` filtrando por `territory_ids` (IBGE 7 dígitos) e palavras-chave com controle gentil de taxa (~60 req/min). |
| **Assembleias Estaduais** | Estadual | Interface abstrata extensível (`BaseStateCollector` + `StateCollectorRegistry`) pronta para plugar coletores reais (ALMG, ALESP, ALERJ etc.). |

### Esquema Canônico no DuckDB (`data/gold/monitor.duckdb`)

- `dim_localidade`: dimensão territorial indexada por `codigo_ibge` (nome, UF, nível geográfico, centroide e área).
- `fato_ato_legislativo`: proposições, processos e atos municipais unificados (com *backfill* automático de proposições históricas referenciadas em votações).
- `fato_votacao`: votações nominais e simbólicas com resultado normalizado e placar (`votos_sim`, `votos_nao`, `votos_outros`).
- `fato_votacao_proposicao`: relacionamento N:N entre votações e proposições afetadas (`descricao_efeito`).
- `fato_ato_tema`: taxonomia unificada combinando temas oficiais (`CAMARA_OFICIAL`, `SENADO_OFICIAL`) e categorias do motor de alertas (`KEYWORD_ENGINE`), preservadas entre recargas.
- `fato_mencao_geografica`: vínculos diretos (`DIRETO`) e menções textuais a UFs (`MENCAO_TEXTUAL`) extraídas de atos e votações federais.
- `fato_alerta`: alertas idempotentes (hash determinístico) com categoria, severidade, contexto da proposição vinculada e status de envio.
- `fato_ato_enriquecimento`: cache persistente (indexado por `ato_id` + `hash_ementa`) de títulos amigáveis, resumos cidadãos, palavras-chave e notas do glossário em JSON — preservado integralmente nas recargas do normalizador.
- `vw_resumo_regional`: *view* analítica que agrega atos, votações e alertas por `codigo_ibge`.
- `vw_eventos_acessiveis`: *view* unificada sem duplicidade N:N para consumo direto pela API (com `COALESCE` cidadão, arrays de tópicos/UFs, `texto_busca_norm` sem acentos e scores de ordenação).

### Endpoints da API REST (FastAPI)

| Método | Rota | Descrição |
| :--- | :--- | :--- |
| `GET` | `/` | Interface web interativa (dashboard Leaflet dinâmico). |
| `GET` | `/docs` | Documentação interativa OpenAPI / Swagger UI. |
| `GET` | `/health` | Diagnóstico da API, disponibilidade do DuckDB Gold, GeoJSON em memória e contagens. |
| `GET` | `/api/v1/eventos` | Feed paginado (`limit`/`offset`) com filtros (`topico`, `esfera`, `uf`, `codigo_ibge`, `severidade`, `data_inicio`, `data_fim`, `q`) e ordenação controlada (`data_desc`, `severidade_desc`, `repercussao_desc`, `relevancia_regional`). |
| `GET` | `/api/v1/eventos/{evento_id}` | Detalhe completo do evento (resumo cidadão, placar, ementa oficial, notas do glossário e link de origem). |
| `GET` | `/api/v1/topicos` | Contagem de eventos e alertas críticos por tópico (filtrável por `uf` e `esfera`). |
| `GET` | `/api/v1/mapa/geojson` | Malha GeoJSON enriquecida dinamicamente (cache imutável em `app.state`, filtrável por `topico` e `severidade`). |
| `GET` | `/api/v1/regioes/resumo` | KPIs consolidados e métricas regionais a partir de `vw_resumo_regional`. |

---

## 📂 Estrutura do Repositório

```text
monitor-dados-publicos/
├── .agents/                       # Rules modulares e skills de validação para agentes
├── .github/workflows/ci.yml       # CI automatizado (compileall, Ruff e Pytest offline)
├── config/
│   ├── settings.yaml              # Caminhos, territórios, regras das fontes e bloco da API
│   ├── keywords.yaml              # Regras temáticas e severidades do motor de alertas
│   └── glossary.yaml              # Glossário determinístico de ritos legislativos (20+ termos)
├── src/
│   ├── pipeline.py                # Orquestrador único (Ingestão → Gold com troca atômica)
│   ├── ingestion/
│   │   ├── ibge_malhas.py         # Coletor IBGE Malhas v3 + Localidades
│   │   ├── camara.py              # Coletor híbrido da Câmara (estático + incremental + temas)
│   │   ├── senado.py              # Coletor do Senado com rate limit <10 req/s e jitter
│   │   ├── querido_diario.py      # Coletor municipal (Querido Diário)
│   │   └── base_estadual.py       # Contrato abstrato BaseStateCollector + Registry
│   ├── transform/
│   │   ├── normalizer.py          # Bronze → Silver (Parquet) → Gold (DuckDB via PyArrow)
│   │   ├── geo_enrichment.py      # GeoPandas, nomes oficiais, menções e vw_resumo_regional
│   │   ├── glossary.py            # Detector determinístico de termos e ritos legislativos
│   │   ├── summarizer.py          # Resumo cidadão com cache por hash_ementa e fallback gratuito
│   │   └── gold_views.py          # View unificada vw_eventos_acessiveis e benchmark read-only
│   ├── alerts/
│   │   └── engine.py              # Motor de alertas contextualizado + temas KEYWORD_ENGINE + webhook
│   ├── api/
│   │   ├── main.py                # App FastAPI (lifespan, CORS, StaticFiles, /health, /api/v1)
│   │   ├── dependencies.py        # Injeção de DuckDB read_only=True e cache GeoJSON em app.state
│   │   ├── schemas.py             # Contratos Pydantic v2 e validadores de query params
│   │   └── routers/               # Roteadores síncronos: eventos.py, topicos.py e mapa.py
│   └── app/
│       ├── static/                # Frontend dinâmico (index.html, styles.css, app.js - anti-XSS)
│       └── map_dashboard.py       # Gerador estático opcional (dashboard.html offline)
├── tests/                         # Suíte offline com 96 testes (unitários, API e E2E)
├── AGENTS.md                      # Políticas de arquitetura, segurança e fluxo de trabalho
├── .aiexclude                     # Bloqueio de leitura de segredos (.env) e dados (data/)
├── .env.example                   # Modelo seguro de variáveis de ambiente
├── pyproject.toml                 # Empacotamento, pytest, coverage e Ruff
└── requirements.txt               # Dependências Python
```

---

## 📊 Estado Atual do Sistema

### ✅ Já implementado e validado
- [x] Coletores da camada Bronze para IBGE, Câmara (estático + incremental + temas), Senado (assuntos + detalhes + rate limit), Querido Diário e interface extensível para Assembleias Estaduais.
- [x] Normalizador Medallion (Bronze → Silver Parquet → Gold DuckDB) com relacionamento N:N (`fato_votacao_proposicao`), *backfill* histórico e taxonomia unificada (`fato_ato_tema`).
- [x] Enriquecimento geoespacial com `geopandas` (`malhas_enriquecidas.parquet`, `mapa_regionalizado.geojson` e `vw_resumo_regional`).
- [x] Motor de alertas idempotente e contextualizado por proposição, com gravação de temas `KEYWORD_ENGINE` e suporte opcional a webhook (`MONITOR_WEBHOOK_URL`).
- [x] Glossário determinístico de ritos (`config/glossary.yaml`) e `summarizer.py` com cache persistente (`hash_ementa`) operando gratuitamente sem LLM (com suporte opcional a Gemini/OpenAI).
- [x] View analítica unificada `vw_eventos_acessiveis` pronta para consultas de baixa latência.
- [x] API REST em FastAPI (`read_only=True`, rotas síncronas no *threadpool*, Swagger em `/docs` e cache GeoJSON no `lifespan`).
- [x] Dashboard web dinâmico em `src/app/static/` (Leaflet + OpenStreetMap em tema escuro, filtros combináveis, chips de tópicos, paginação, modal com glossário e proteção contra XSS).
- [x] Orquestrador único (`src/pipeline.py`) com isolamento de falhas por coletor e atualização atômica segura do DuckDB (`monitor.duckdb.tmp` → `os.replace`).
- [x] Suíte de **96 testes automatizados 100% offline** (`pytest`, **92% de cobertura** em `src/`), lint com `ruff` e CI no GitHub Actions.

### 🚧 Próximos passos (Roadmap)
- [ ] **Coletores estaduais reais:** implementação concreta para ALMG (Minas Gerais) e outras Assembleias Legislativas herdando `BaseStateCollector`.
- [ ] **Agendamento em nuvem:** execução periódica automatizada com *jitter* (ex.: GitHub Actions cron ou Cloud Run Jobs).
- [ ] **Containerização e deploy:** empacotamento em `Dockerfile` e publicação da API + dashboard.
- [ ] **Migração opcional para IBGE Malhas v4:** acompanhar as revisões cartográficas pós-2023 do IBGE.

---

## 🚀 Como Executar Localmente

> **Custo zero garantido:** todas as APIs públicas consumidas são gratuitas e sem autenticação. Mantendo `GEMINI_API_KEY` e `OPENAI_API_KEY` vazias no `.env` (ou usando `--sem-llm`), nenhuma chamada paga de LLM é feita.

### 1. Clone o repositório e configure o ambiente (Python 3.12+)

**Windows (PowerShell):**
```powershell
git clone [https://github.com/vieirajjoao/monitor-dados-publicos.git](https://github.com/vieirajjoao/monitor-dados-publicos.git)
cd monitor-dados-publicos
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

**Linux / macOS / Google Cloud Shell:**
```bash
git clone [https://github.com/vieirajjoao/monitor-dados-publicos.git](https://github.com/vieirajjoao/monitor-dados-publicos.git)
cd monitor-dados-publicos
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env
```

### 2. Execute a pipeline de dados (Orquestrador único)

```bash
# Pipeline completa gratuita (Ingestão → Silver → Gold + troca atômica, sem LLM)
python -m src.pipeline --sem-llm

# Exemplos úteis:
# Coletar apenas fontes específicas
python -m src.pipeline --fontes ibge camara senado --sem-llm

# Reprocessar apenas Silver/Gold a partir do cache Bronze já baixado (100% offline)
python -m src.pipeline --pular-ingestao --offline --sem-llm
```

*(Opcional: para receber alertas no Slack/Discord/Teams, preencha `MONITOR_WEBHOOK_URL` no `.env`. Para testar sumarização por LLM no futuro, preencha `GEMINI_API_KEY` ou `OPENAI_API_KEY` no `.env` e rode sem `--sem-llm`.)*

### 3. Inicie a API FastAPI e o Dashboard interativo

```bash
python -m uvicorn "src.api.main:app" --reload --port 8080
```

- **Dashboard interativo:** `http://127.0.0.1:8080/`
- **Documentação da API (Swagger):** `http://127.0.0.1:8080/docs`
- **Healthcheck:** `http://127.0.0.1:8080/health`

*(Alternativa legada: caso queira apenas gerar um arquivo HTML estático independente, `python -m src.app.map_dashboard --serve --port 8080` continua disponível.)*

---

## 🧪 Testes e Qualidade (100% Offline)

A suíte de testes não acessa a internet e nunca lê nem grava em `data/` (todo teste roda isolado em `tmp_path` com mocks HTTP):

```bash
pip install pytest pytest-cov ruff
python -m compileall -q src tests
ruff check src tests
pytest -v --cov=src --cov-report=term-missing
```

---

## 🛠️ Stack Principal

- **Linguagem:** Python 3.12+
- **Ingestão HTTP & Validação:** `httpx`, `pydantic` v2, `pyyaml`
- **Armazenamento & Analytics:** `duckdb`, `pyarrow` (Parquet / GeoParquet)
- **Geoprocessamento:** `geopandas` (`EPSG:4326`)
- **API Web & Frontend:** `fastapi`, `uvicorn`, `orjson`, Leaflet.js + OpenStreetMap (HTML/CSS/JS vanilla)
- **Qualidade & CI:** `pytest`, `pytest-cov`, `ruff`, GitHub Actions

---

## 📄 Licença

Este projeto é distribuído sob a licença MIT (sinta-se à vontade para usar, estudar e contribuir). Os dados consumidos pertencem às respectivas fontes públicas brasileiras em regime de dados abertos.