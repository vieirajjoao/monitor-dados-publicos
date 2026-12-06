---
name: validar-pr
description: Executa o portão completo de validação offline (compileall, ruff, pytest com cobertura) antes de qualquer commit ou PR no monitor-dados-publicos.
---

# Validação Obrigatória de Pull Request

Execute exatamente nesta ordem usando o ambiente virtual `.venv` do projeto, sem acessar a internet nem modificar `data/`:

1. Verifique arquivos alterados e confirme que `.env`, `data/` e `.coverage` não estão presentes:
   - `git status --short`
2. Valide sintaxe de todos os módulos:
   - `python -m compileall -q src tests`
3. Rode o linter estático (se `ruff` estiver instalado no `.venv`):
   - `ruff check src tests`
4. Execute a suíte completa de testes offline com variáveis sensíveis vazias em memória:
   - `pytest -v --cov=src --cov-report=term-missing` (garantindo `GEMINI_API_KEY`, `OPENAI_API_KEY` e `MONITOR_WEBHOOK_URL` vazias)
5. Apresente ao usuário:
   - Lista de arquivos criados/alterados;
   - Resultado de `compileall`, `ruff` e `pytest` (total de testes, tempo e cobertura);
   - Pare e aguarde aprovação explícita antes de qualquer `git commit` ou `git push`.