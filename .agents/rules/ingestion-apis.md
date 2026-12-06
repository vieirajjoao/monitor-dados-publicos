---
trigger: glob
globs: src/ingestion/**
description: Boas práticas de rate limiting, cache Bronze e tratamento de erros HTTP em APIs governamentais.
---

# Regras da Camada de Ingestão (`src/ingestion/`)

- **Isolamento:** nunca importe `duckdb`, `fastapi` ou `starlette` dentro de `src/ingestion/`.
- **Senado Federal:** mantenha `StrictRateLimiter` estritamente abaixo de `10 req/s`, monitore headers `Deprecation`, `Sunset` e `Link`, e nunca utilize rotas depreciadas (`/materia/...`).
- **Resiliência HTTP:** aplique *retry* com *backoff* exponencial apenas para falhas de rede e status transitórios (`429`, `500`, `502`, `503`, `504`). Falhe rápido (sem retry) em `400`/`404`, verificando `raise_for_status()` antes de checar corpo vazio.
- **Cache local:** persista arquivos brutos em `data/bronze/` com escrita atômica em downloads grandes e suporte a `force_refresh=False`.