---
name: evoluir-gold
description: Checklist seguro para criar ou alterar tabelas e views no DuckDB Gold preservando o cache permanente de linguagem simples e temas do motor de alertas.
---

# Checklist de Evolução da Camada Gold (DuckDB)

Sempre que modificar `src/transform/normalizer.py`, `src/transform/gold_views.py`, `src/transform/summarizer.py` ou `src/alerts/engine.py`:

1. **Invariantes de persistência:**
   - Recargas do normalizador **não podem** apagar `fato_ato_enriquecimento`.
   - Recargas de temas oficiais **não podem** remover linhas de `fato_ato_tema` com `origem = 'KEYWORD_ENGINE'`.
2. **Idempotência e Silver:**
   - Toda nova tabela Gold deve exportar seu espelho Parquet em `data/silver/`.
   - Views devem usar `CREATE OR REPLACE VIEW` e garantir tabelas base com `CREATE TABLE IF NOT EXISTS` para funcionar mesmo em bancos vazios.
3. **Concorrência read-only:**
   - Valide em teste que o banco gerado pode ser aberto simultaneamente com `duckdb.connect(..., read_only=True)`.
4. **Performance:**
   - Prefira inserções em lote via `pyarrow.Table` em vez de `executemany` para volumes acima de algumas centenas de linhas.