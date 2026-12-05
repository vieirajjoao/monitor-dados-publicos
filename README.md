# 🇧🇷 Monitor de Dados Públicos Brasileiros (`monitor-dados-publicos`)

> **Status do Projeto:** 🚧 **Em desenvolvimento ativo (MVP funcional de ponta a ponta)**  
> A pipeline completa — coleta, padronização, enriquecimento geoespacial, motor de alertas e mapa interativo — já está operacional em ambiente local/Cloud Shell. Novas integrações estaduais, orquestração agendada e testes automatizados estão no roadmap.

---

## 🧭 O que é este projeto? (Visão para todos os públicos)

Todos os dias, centenas de projetos de lei, medidas provisórias, votações em plenário e atos em diários oficiais são publicados em diferentes portais do governo brasileiro. Acompanhar o que muda — e entender **quais decisões afetam um estado ou município específico** — exige cruzar informações espalhadas em vários sistemas.

O **`monitor-dados-publicos`** automatiza esse acompanhamento em quatro passos simples:

1. **Coleta automática:** busca dados públicos oficiais diretamente da Câmara dos Deputados, do Senado Federal, de Diários Oficiais Municipais (Querido Diário) e dos mapas oficiais do IBGE — tudo sem necessidade de senhas ou chaves pagas.
2. **Organização em um único banco:** limpa, remove duplicidades e padroniza documentos de formatos diferentes em uma mesma base analítica.
3. **Alertas inteligentes:** lê automaticamente as ementas e descrições de votações e dispara alertas classificados por gravidade (`CRÍTICA`, `ALTA`, `MÉDIA`, `BAIXA`) quando detecta temas de interesse (como saúde, orçamento, segurança, inteligência artificial ou menções a Minas Gerais).
4. **Mapa regionalizado interativo:** exibe os resultados em um painel visual com mapa, placares de votações e filtros de busca.

---

## 🏗️ Arquitetura Técnica (Medallion)

O projeto adota a **Arquitetura Medallion** em Python 3.10+, priorizando baixo consumo de memória, rastreabilidade dos dados brutos e consultas analíticas rápidas em disco:

```text
APIs Públicas (IBGE, Câmara, Senado, Querido Diário, ALEs)
        │
        ▼
┌──────────────────────────────────────────────────────────┐
│  🥉 CAMADA BRONZE (data/bronze/)                         │
│  Dados brutos em JSON/GeoJSON com cache local e retries  │
└──────────────────────────────────────────────────────────┘
        │  src/transform/normalizer.py
        ▼
┌──────────────────────────────────────────────────────────┐
│  🥈 CAMADA SILVER (data/silver/)                         │
│  Tabelas limpas e deduplicadas em Parquet / GeoParquet   │
└──────────────────────────────────────────────────────────┘
        │  src/transform/geo_enrichment.py + src/alerts/engine.py
        ▼
┌──────────────────────────────────────────────────────────┐
│  🥇 CAMADA GOLD (data/gold/)                             │
│  • monitor.duckdb (esquema analítico canônico + views)   │
│  • mapa_regionalizado.geojson (malhas + métricas)        │
│  • dashboard.html (painel interativo Leaflet.js)         │
└──────────────────────────────────────────────────────────┘
```

### Fontes de Dados e Regras Operacionais

| Fonte | Esfera | Estratégia Técnica |
| :--- | :--- | :--- |
| **IBGE Malhas (v3) & Localidades (v1)** | Nacional / Estadual / Municipal | Download de GeoJSON (`qualidade=intermediaria`) e extração de centroides (`lat`/`lon`) e área via `/metadados`, usando o código IBGE como chave única. |
| **Câmara dos Deputados (API v2)** | Federal | Ingestão híbrida: arquivos estáticos anuais em *streaming* para carga histórica e API REST com paginação HATEOAS (`rel="next"`) para atualizações incrementais. |
| **Senado Federal (OAS 3.1)** | Federal | *Rate limiter* estrito (< 10 req/s, padrão 5 req/s), *jitter* para evitar horários redondos, uso de rotas atuais (`/processo`, `/votacao`, `/plenario`) e log automático dos cabeçalhos `Deprecation` e `Sunset`. |
| **Querido Diário (OKBR)** | Municipal | Consulta ao domínio atual `api.queridodiario.org.br/gazettes` filtrando por `territory_ids` (IBGE 7 dígitos) e palavras-chave com limite gentil (~60 req/min). |
| **Assembleias Estaduais** | Estadual | Interface abstrata extensível (`BaseStateCollector` + `StateCollectorRegistry`) pronta para plugar integrações reais (ALMG, ALESP, ALERJ, etc.). |

### Esquema Canônico no DuckDB (`data/gold/monitor.duckdb`)

* `dim_localidade`: dimensão territorial indexada por `codigo_ibge` (nome, UF, nível geográfico, centroide e área).
* `fato_ato_legislativo`: proposições, processos e publicações em diários oficiais unificados.
* `fato_votacao`: votações nominais e simbólicas com resultado normalizado e placar (`votos_sim`, `votos_nao`, `votos_outros`).
* `fato_mencao_geografica`: vínculos diretos e menções textuais a UFs extraídas de atos e votações federais.
* `fato_alerta`: alertas gerados de forma idempotente (hash determinístico) com categoria, severidade, trecho destacado e status de envio.
* `vw_resumo_regional`: *view* analítica que agrega atos, votações e alertas por `codigo_ibge` para o mapa.

---

## 📂 Estrutura do Repositório

```text
monitor-dados-publicos/
├── config/
│   ├── settings.yaml              # Parâmetros de caminhos, territórios, APIs e dashboard
│   └── keywords.yaml              # Regras temáticas e severidades do motor de alertas
├── src/
│   ├── ingestion/
│   │   ├── ibge_malhas.py         # Coletor IBGE Malhas v3 + Localidades
│   │   ├── camara.py              # Coletor híbrido da Câmara dos Deputados
│   │   ├── senado.py              # Coletor do Senado com rate limit e jitter
│   │   ├── querido_diario.py      # Coletor municipal (Querido Diário)
│   │   └── base_estadual.py       # Contrato abstrato BaseStateCollector + Registry
│   ├── transform/
│   │   ├── normalizer.py          # Bronze -> Silver (Parquet) -> Gold (DuckDB)
│   │   └── geo_enrichment.py      # GeoPandas, nomes oficiais e menções regionais
│   ├── alerts/
│   │   └── engine.py              # Motor de alertas por palavras-chave + webhook
│   └── app/
│       └── map_dashboard.py       # Gerador de dashboard Leaflet.js + servidor HTTP
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 📊 Estado Atual do Sistema

### ✅ Já implementado e validado
* [x] Coletores da camada Bronze para IBGE, Câmara (estático + incremental), Senado e Querido Diário.
* [x] Arquitetura de plugins para Assembleias Estaduais (`BaseStateCollector`) validada com coletor *stub* da ALMG.
* [x] Normalizador completo gerando arquivos Parquet na Silver e tabelas canônicas no DuckDB Gold.
* [x] Enriquecimento geoespacial com `geopandas` (`malhas_enriquecidas.parquet` e `mapa_regionalizado.geojson`).
* [x] Motor de alertas idempotente (testado com >9.800 votações e >900 alertas classificados) com suporte opcional a webhook (`MONITOR_WEBHOOK_URL`).
* [x] Dashboard web interativo com mapa coroplético, marcadores por centroide, filtros de severidade/busca e abas de alertas, votações e categorias.

### 🚧 Em andamento / Próximos passos (Roadmap)
* [ ] **Orquestrador único (`run_pipeline.py`):** comando central para rodar toda a pipeline lendo diretamente de `config/settings.yaml`.
* [ ] **Coletores estaduais reais:** implementação concreta para ALMG (Minas Gerais) e outras Assembleias Legislativas.
* [ ] **Testes automatizados (`pytest`):** cobertura unitária e de contrato para os coletores, normalizador e motor de alertas.
* [ ] **Agendamento em nuvem:** execução periódica com *jitter* (ex.: GitHub Actions ou Cloud Run Jobs).
* [ ] **Migração opcional para IBGE Malhas v4:** acompanhar a evolução das revisões cartográficas pós-2023 do IBGE.

---

## 🚀 Como Executar Localmente (ou no Google Cloud Shell)

### 1. Clone o repositório e crie o ambiente virtual

```bash
git clone [https://github.com/vieirajjoao/monitor-dados-publicos.git](https://github.com/vieirajjoao/monitor-dados-publicos.git)
cd monitor-dados-publicos
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Execute a ingestão (Camada Bronze)

```bash
# Malhas e metadados IBGE (exemplo: MG e Uberlândia)
python -m src.ingestion.ibge_malhas --uf MG
python -m src.ingestion.ibge_malhas --municipio 3170206

# Câmara dos Deputados (incremental últimos 7 dias + histórico do ano)
python -m src.ingestion.camara incremental --dias 7 --max-paginas 2
python -m src.ingestion.camara historico --ano 2026 --dataset votacoes --formato json

# Senado Federal (últimos 15 dias)
python -m src.ingestion.senado --dias 15 --sigla PL

# Querido Diário (exemplo: Belo Horizonte - IBGE 3106200)
python -m src.ingestion.querido_diario --ibge 3106200 --query "orçamento" --dias 30 --max-paginas 1

# Validação da interface estadual (stub ALMG)
python -m src.ingestion.base_estadual --self-test
```

### 3. Transformação, enriquecimento geoespacial e alertas (Silver → Gold)

```bash
python -m src.transform.normalizer
python -m src.transform.geo_enrichment
python -m src.alerts.engine --limite-console 5
```

*(Opcional: para receber alertas no Slack/Discord/Teams, exporte `export MONITOR_WEBHOOK_URL="https://..."` antes de rodar `src.alerts.engine`.)*

### 4. Abra o mapa regionalizado interativo

```bash
python -m src.app.map_dashboard --serve --port 8080
```

* **Localmente:** acesse `http://localhost:8080/dashboard.html`.
* **Google Cloud Shell:** clique em **Visualização da Web (Web Preview) → Visualizar na porta 8080** e adicione `/dashboard.html` ao final da URL.

---

## 🛠️ Stack Principal

* **Linguagem:** Python 3.10+
* **Ingestão HTTP & Validação:** `httpx`, `pydantic`, `pyyaml`
* **Armazenamento & Analytics:** `duckdb`, `pyarrow` (Parquet)
* **Geoprocessamento & Visualização:** `geopandas`, Leaflet.js (HTML/CSS/JS)

---

## 📄 Licença

Este projeto é distribuído sob a licença MIT (sinta-se à vontade para usar, estudar e contribuir). Os dados consumidos pertencem às respectivas fontes públicas brasileiras em regime de dados abertos.