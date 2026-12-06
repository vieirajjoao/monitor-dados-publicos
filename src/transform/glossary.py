"""Detector determinístico de termos e ritos legislativos (Camada de Linguagem Simples).

Carrega as definições de config/glossary.yaml e expõe funções puras para
identificar jargões parlamentares em qualquer texto legislativo (ementas,
descrições de votações ou trechos de alertas) e anexar explicações cidadãs.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import unicodedata
from collections.abc import Sequence
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform.glossario")

DEFAULT_GLOSSARIO_PATH = Path("config/glossary.yaml")


class EntradaGlossario(BaseModel):
    """Definição declarativa de um termo ou rito parlamentar."""

    id: str
    termo: str
    categoria: str = "RITO"
    padroes: list[str] = Field(..., min_length=1)
    resumo_curto: str
    explicacao_cidada: str


class NotaGlossario(BaseModel):
    """Nota explicativa anexada a um texto legislativo após detecção."""

    id: str
    termo: str
    categoria: str
    resumo_curto: str
    explicacao_cidada: str
    trecho_detectado: str


def normalizar_para_busca(texto: str) -> str:
    """Remove acentos e converte para minúsculas preservando caracteres de regex."""
    nfd = unicodedata.normalize("NFD", texto or "")
    sem_acentos = "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn")
    return sem_acentos.lower()


def _compilar_entradas(
    entradas: Sequence[EntradaGlossario],
) -> tuple[tuple[EntradaGlossario, tuple[re.Pattern[str], ...]], ...]:
    compiladas: list[tuple[EntradaGlossario, tuple[re.Pattern[str], ...]]] = []
    for entrada in entradas:
        regexes = tuple(
            re.compile(normalizar_para_busca(padrao), re.IGNORECASE)
            for padrao in entrada.padroes
            if padrao.strip()
        )
        if regexes:
            compiladas.append((entrada, regexes))
    return tuple(compiladas)


@lru_cache(maxsize=8)
def _carregar_compilado_cached(
    caminho_resolvido: str,
) -> tuple[tuple[EntradaGlossario, tuple[re.Pattern[str], ...]], ...]:
    path = Path(caminho_resolvido)
    if not path.exists():
        logger.warning("Arquivo de glossário não encontrado em %s.", path)
        return ()

    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    itens = raw.get("termos") if isinstance(raw, dict) else raw
    if not isinstance(itens, list):
        raise ValueError(f"Estrutura inválida em {path}: esperado bloco 'termos' como lista.")

    entradas = [EntradaGlossario.model_validate(item) for item in itens]
    return _compilar_entradas(entradas)


def carregar_glossario(
    glossario_path: Path | str = DEFAULT_GLOSSARIO_PATH,
) -> list[EntradaGlossario]:
    """Carrega e valida todas as entradas de config/glossary.yaml."""
    compilado = _carregar_compilado_cached(str(Path(glossario_path).resolve()))
    return [entrada for entrada, _ in compilado]


def detectar_termos_glossario(
    texto: str,
    entradas: Sequence[EntradaGlossario] | None = None,
    glossario_path: Path | str = DEFAULT_GLOSSARIO_PATH,
    limite: int | None = None,
) -> list[NotaGlossario]:
    """Função pura que detecta ritos/termos legislativos e retorna notas cidadãs.

    Preserva a ordem de aparição dos termos no texto e evita duplicatas por ID.
    """
    if not texto or not texto.strip():
        return []

    texto_limpo = " ".join(texto.split())
    texto_norm = normalizar_para_busca(texto_limpo)

    if entradas is not None:
        compilado = _compilar_entradas(entradas)
    else:
        compilado = _carregar_compilado_cached(str(Path(glossario_path).resolve()))

    encontrados: list[tuple[int, NotaGlossario]] = []
    vistos: set[str] = set()

    for entrada, regexes in compilado:
        if entrada.id in vistos:
            continue
        melhor_match: re.Match[str] | None = None
        for regex in regexes:
            match = regex.search(texto_norm)
            if match and (melhor_match is None or match.start() < melhor_match.start()):
                melhor_match = match

        if melhor_match is not None:
            vistos.add(entrada.id)
            trecho_orig = texto_limpo[melhor_match.start() : melhor_match.end()]
            encontrados.append(
                (
                    melhor_match.start(),
                    NotaGlossario(
                        id=entrada.id,
                        termo=entrada.termo,
                        categoria=entrada.categoria,
                        resumo_curto=entrada.resumo_curto,
                        explicacao_cidada=entrada.explicacao_cidada,
                        trecho_detectado=trecho_orig,
                    ),
                )
            )

    encontrados.sort(key=lambda item: item[0])
    notas = [nota for _, nota in encontrados]
    if limite is not None and limite >= 0:
        return notas[:limite]
    return notas


def enriquecer_texto_com_glossario(
    texto: str,
    entradas: Sequence[EntradaGlossario] | None = None,
    glossario_path: Path | str = DEFAULT_GLOSSARIO_PATH,
    limite: int | None = None,
) -> dict[str, Any]:
    """Retorna estrutura pronta para serialização (DuckDB/API) com texto e notas."""
    notas = detectar_termos_glossario(
        texto=texto,
        entradas=entradas,
        glossario_path=glossario_path,
        limite=limite,
    )
    return {
        "texto_original": texto,
        "total_notas": len(notas),
        "notas_glossario": [n.model_dump() for n in notas],
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Detector determinístico do Glossário Legislativo")
    parser.add_argument("--glossario", type=str, default=str(DEFAULT_GLOSSARIO_PATH))
    parser.add_argument("--texto", type=str, default=None, help="Texto legislativo avulso para testar")
    parser.add_argument(
        "--testar-duckdb",
        type=int,
        default=0,
        help="Testa em N alertas reais de data/gold/monitor.duckdb",
    )
    parser.add_argument("--gold", type=str, default="data/gold/monitor.duckdb")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    catalogo = carregar_glossario(args.glossario)
    logger.info("Glossário carregado com %d termos.", len(catalogo))

    if args.texto:
        resultado = enriquecer_texto_com_glossario(args.texto, glossario_path=args.glossario)
        print(json.dumps(resultado, ensure_ascii=False, indent=2))
    elif args.testar_duckdb > 0:
        import duckdb

        with duckdb.connect(args.gold, read_only=True) as con:
            rows = con.execute(
                """
                SELECT alerta_id, severidade, trecho
                FROM fato_alerta
                ORDER BY
                    CASE severidade WHEN 'CRITICA' THEN 1 WHEN 'ALTA' THEN 2 ELSE 3 END,
                    alerta_id
                LIMIT ?
                """,
                [args.testar_duckdb],
            ).fetchall()

        amostras = []
        for alerta_id, sev, trecho in rows:
            notas = detectar_termos_glossario(trecho or "", glossario_path=args.glossario)
            amostras.append(
                {
                    "alerta_id": alerta_id,
                    "severidade": sev,
                    "trecho": trecho,
                    "termos_detectados": [
                        {
                            "termo": n.termo,
                            "trecho_detectado": n.trecho_detectado,
                            "resumo_curto": n.resumo_curto,
                        }
                        for n in notas
                    ],
                }
            )
        print(json.dumps(amostras, ensure_ascii=False, indent=2))
    else:
        print(json.dumps([{"id": e.id, "termo": e.termo, "categoria": e.categoria} for e in catalogo], ensure_ascii=False, indent=2))