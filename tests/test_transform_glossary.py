"""Testes unitários para src/transform/glossary.py."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from src.transform.glossary import (
    EntradaGlossario,
    _carregar_compilado_cached,
    carregar_glossario,
    detectar_termos_glossario,
    enriquecer_texto_com_glossario,
)


@pytest.mark.unit
def test_detectar_termos_insensivel_acentos_caixa_e_ordem() -> None:
    texto = (
        "Na CCJC, foi analisada a SUBEMENDA SUBSTITUTIVA ao PL-4012/2021 e à MPV 1343, "
        "após aprovação de REQUERIMENTO DE URGENCIA com base no Art. 155 do RICD."
    )
    notas = detectar_termos_glossario(texto)
    ids = [n.id for n in notas]

    # Ordem exata de aparição no texto, sem duplicata para requerimento_urgencia (2 padrões casam)
    assert ids == [
        "ccjc",
        "substitutivo",
        "pl",
        "medida_provisoria",
        "requerimento_urgencia",
    ]
    assert len(ids) == len(set(ids))
    assert notas[0].trecho_detectado == "CCJC"
    assert notas[2].trecho_detectado == "PL-4012"

    # Respeita limite
    limitadas = detectar_termos_glossario(texto, limite=2)
    assert [n.id for n in limitadas] == ["ccjc", "substitutivo"]


@pytest.mark.unit
def test_detectar_termos_sem_falso_positivo_fronteira_de_palavra_e_vazios() -> None:
    assert detectar_termos_glossario("") == []
    assert detectar_termos_glossario("   \n\t  ") == []

    # "pl" dentro de "aplicação" ou "suplementar" não deve disparar o termo "pl"
    notas = detectar_termos_glossario(
        "Dispõe sobre aplicação suplementar de recursos municipais em planejamento."
    )
    assert "pl" not in [n.id for n in notas]
    assert notas == []


@pytest.mark.unit
def test_enriquecer_texto_com_glossario_e_yaml_customizado(tmp_path: Path) -> None:
    res = enriquecer_texto_com_glossario(
        "Aprovado o Art. 155 do RICD para tramitação conclusiva."
    )
    assert res["total_notas"] == 2
    assert [n["id"] for n in res["notas_glossario"]] == [
        "requerimento_urgencia",
        "tramitacao_conclusiva",
    ]

    # Entradas explícitas (sem ler disco)
    entrada_custom = EntradaGlossario(
        id="teste_custom",
        termo="Termo Teste",
        categoria="RITO",
        padroes=[r"(?<!\w)rito\s+especial(?!\w)"],
        resumo_curto="Resumo curto.",
        explicacao_cidada="Explicação cidadã completa.",
    )
    notas_custom = detectar_termos_glossario("Trata de RITO ESPECIAL.", entradas=[entrada_custom])
    assert len(notas_custom) == 1
    assert notas_custom[0].id == "teste_custom"

    # Arquivo YAML customizado e limpeza de cache
    yaml_custom = tmp_path / "custom_glossary.yaml"
    yaml_custom.write_text(
        yaml.safe_dump({"termos": [entrada_custom.model_dump()]}, allow_unicode=True),
        encoding="utf-8",
    )
    _carregar_compilado_cached.cache_clear()
    carregadas = carregar_glossario(yaml_custom)
    assert [e.id for e in carregadas] == ["teste_custom"]

    # Arquivo inexistente retorna lista vazia sem exceção
    assert carregar_glossario(tmp_path / "nao_existe.yaml") == []

    # Estrutura YAML inválida levanta ValueError
    yaml_invalido = tmp_path / "invalido.yaml"
    yaml_invalido.write_text(yaml.safe_dump({"termos": "nao-eh-lista"}), encoding="utf-8")
    _carregar_compilado_cached.cache_clear()
    with pytest.raises(ValueError, match="Estrutura inválida"):
        carregar_glossario(yaml_invalido)
