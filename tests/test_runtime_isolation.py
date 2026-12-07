"""Testes arquiteturais de isolamento entre runtime web leve e pipeline batch (Issue #26).

Garante via análise estática AST que nenhum módulo em `src/api/` (e `src/web/`
quando existir) importa dependências pesadas de ingestão/geoprocessamento ou
módulos internos da pipeline (`src.ingestion`, `src.transform`, `src.alerts`),
e valida a separação declarada em `requirements-web.txt` e `pyproject.toml`.
"""

from __future__ import annotations

import ast
import re
import tomllib
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
RUNTIME_WEB_DIRS: tuple[Path, ...] = (
    REPO_ROOT / "src" / "api",
    REPO_ROOT / "src" / "web",
)

PACOTES_PROIBIDOS: frozenset[str] = frozenset(
    {
        "geopandas",
        "pyarrow",
        "shapely",
        "pyproj",
        "pyogrio",
        "httpx",
    }
)

PREFIXOS_INTERNOS_PROIBIDOS: tuple[str, ...] = (
    "src.ingestion",
    "src.transform",
    "src.alerts",
)

_RE_NOME_PACOTE_REQ = re.compile(r"^\s*([A-Za-z0-9_.-]+)")


def _eh_import_proibido(alvo: str) -> bool:
    """Verifica se um caminho de módulo importado viola a fronteira do runtime web."""
    raiz = alvo.split(".", 1)[0]
    if raiz in PACOTES_PROIBIDOS:
        return True
    return any(
        alvo == prefixo or alvo.startswith(f"{prefixo}.")
        for prefixo in PREFIXOS_INTERNOS_PROIBIDOS
    )


def coletar_violacoes_ast(codigo_fonte: str, origem: str = "<string>") -> list[str]:
    """Inspeciona AST Python e retorna lista de violações de isolamento do runtime web.

    Cobre `import x`, `from x import y` e padrões como
    `from src import ingestion, transform, alerts` via combinação
    `f"{node.module}.{alias.name}"`.
    """
    arvore = ast.parse(codigo_fonte, filename=origem)
    violacoes: list[str] = []

    for node in ast.walk(arvore):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if _eh_import_proibido(alias.name):
                    violacoes.append(
                        f"{origem}:{node.lineno}: import proibido '{alias.name}'"
                    )
        elif isinstance(node, ast.ImportFrom):
            modulo = node.module or ""
            if modulo and _eh_import_proibido(modulo):
                violacoes.append(
                    f"{origem}:{node.lineno}: from-import proibido '{modulo}'"
                )
                continue

            for alias in node.names:
                if alias.name == "*":
                    continue
                candidato = f"{modulo}.{alias.name}" if modulo else alias.name
                if _eh_import_proibido(candidato):
                    violacoes.append(
                        f"{origem}:{node.lineno}: from-import proibido '{candidato}'"
                    )

    return violacoes


def _extrair_pacotes_requirements(caminho: Path) -> set[str]:
    """Extrai nomes normalizados de pacotes listados em um arquivo `requirements*.txt`."""
    pacotes: set[str] = set()
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        limpa = linha.split("#", 1)[0].strip()
        if not limpa or limpa.startswith("-"):
            continue
        match = _RE_NOME_PACOTE_REQ.match(limpa)
        if match:
            pacotes.add(match.group(1).lower())
    return pacotes


@pytest.mark.unit
def test_runtime_web_sem_imports_proibidos_via_ast() -> None:
    arquivos_inspecionados: list[Path] = []
    violacoes: list[str] = []

    for diretorio in RUNTIME_WEB_DIRS:
        if not diretorio.exists():
            continue
        for arquivo in sorted(diretorio.rglob("*.py")):
            arquivos_inspecionados.append(arquivo)
            relativo = str(arquivo.relative_to(REPO_ROOT))
            codigo = arquivo.read_text(encoding="utf-8")
            violacoes.extend(coletar_violacoes_ast(codigo, origem=relativo))

    assert arquivos_inspecionados, "Esperado ao menos um módulo Python em src/api/."
    assert violacoes == [], (
        "Encontrados imports proibidos no runtime web leve:\n" + "\n".join(violacoes)
    )


@pytest.mark.unit
def test_verificador_ast_detecta_todos_padroes_de_violacao() -> None:
    codigo_violador = """
import geopandas as gpd
from pyarrow import Table
import shapely.geometry
import pyproj
from pyogrio import read_dataframe
import httpx
from src.ingestion.camara import CamaraCollector
from src.transform.gold_views import criar_view_eventos_acessiveis
from src.alerts.engine import AlertEngine
from src import ingestion, transform, alerts
from src.api.schemas import CasaResumoSchema
"""
    violacoes = coletar_violacoes_ast(codigo_violador, origem="sintetico.py")

    esperados = [
        "geopandas",
        "pyarrow",
        "shapely.geometry",
        "pyproj",
        "pyogrio",
        "httpx",
        "src.ingestion.camara",
        "src.transform.gold_views",
        "src.alerts.engine",
        "src.ingestion",
        "src.transform",
        "src.alerts",
    ]
    assert len(violacoes) == len(esperados)
    for item in esperados:
        assert any(f"'{item}'" in msg for msg in violacoes), (
            f"Violação esperada '{item}' não detectada em: {violacoes}"
        )


@pytest.mark.unit
def test_requirements_e_pyproject_isolam_runtime_web_e_pipeline() -> None:
    req_web = _extrair_pacotes_requirements(REPO_ROOT / "requirements-web.txt")
    req_pipeline = _extrair_pacotes_requirements(REPO_ROOT / "requirements-pipeline.txt")
    req_completo = _extrair_pacotes_requirements(REPO_ROOT / "requirements.txt")

    esperados_web = {
        "fastapi",
        "uvicorn",
        "orjson",
        "duckdb",
        "pydantic",
        "pyyaml",
        "jinja2",
    }
    assert req_web == esperados_web
    assert req_web.isdisjoint(PACOTES_PROIBIDOS)

    assert {"httpx", "geopandas", "pyarrow", "duckdb", "pydantic", "pyyaml"}.issubset(
        req_pipeline
    )
    assert (req_web | req_pipeline).issubset(req_completo)

    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    project = pyproject["project"]
    core_deps = {
        _RE_NOME_PACOTE_REQ.match(dep).group(1).lower()  # type: ignore[union-attr]
        for dep in project["dependencies"]
    }
    assert core_deps.isdisjoint(PACOTES_PROIBIDOS)

    extras = project["optional-dependencies"]
    assert {"web", "pipeline", "dev"}.issubset(extras.keys())

    web_extra = {
        _RE_NOME_PACOTE_REQ.match(dep).group(1).lower()  # type: ignore[union-attr]
        for dep in extras["web"]
    }
    pipeline_extra = {
        _RE_NOME_PACOTE_REQ.match(dep).group(1).lower()  # type: ignore[union-attr]
        for dep in extras["pipeline"]
    }
    dev_extra = {
        _RE_NOME_PACOTE_REQ.match(dep).group(1).lower()  # type: ignore[union-attr]
        for dep in extras["dev"]
    }

    assert {"fastapi", "uvicorn", "orjson", "jinja2"}.issubset(web_extra)
    assert web_extra.isdisjoint(PACOTES_PROIBIDOS)
    assert {"httpx", "geopandas", "pyarrow"}.issubset(pipeline_extra)
    assert {"pytest", "pytest-cov", "ruff", "httpx"}.issubset(dev_extra)
