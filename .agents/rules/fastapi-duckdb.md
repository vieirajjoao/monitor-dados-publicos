---
trigger: glob
globs: src/api/**, src/app/**
description: Regras de concorrência, contratos Pydantic v2 e leitura read-only do DuckDB na camada FastAPI.
---

# Regras da Camada Web e API (`src/api/` e `src/app/`)

- **DuckDB estritamente `read_only=True`:** todas as conexões abertas pela API devem ser injetadas via `Depends(get_db)` usando `duckdb.connect(..., read_only=True)` com fechamento garantido em bloco `try/finally` ou `with`.
- **Rotas síncronas (`def`) para DuckDB:** declare endpoints que consultam o DuckDB como `def` (nunca `async def`), permitindo que o FastAPI despache as queries no *threadpool* sem bloquear o *event loop*.
- **SQL parametrizado:** nunca interpole parâmetros de query/path em strings SQL; use sempre placeholders `?` e lista explícita de colunas permitidas para `ORDER BY` (whitelist).
- **Performance e ciclo de vida:** use `lifespan` no `FastAPI(...)` para carregar `config/settings.yaml` e pré-carregar `mapa_regionalizado.geojson` em `app.state`; utilize `ORJSONResponse` como resposta padrão.
- **Testes de API:** teste todas as rotas com `fastapi.testclient.TestClient` e `app.dependency_overrides[get_db]` apontando para um DuckDB temporário em `tmp_path`.