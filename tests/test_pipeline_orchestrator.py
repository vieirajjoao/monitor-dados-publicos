"""Testes offline do orquestrador único da pipeline (src/pipeline.py).

Todos os testes operam exclusivamente em `tmp_path` com coletores mockados,
validando:
  - Execução completa ponta a ponta (Ingestão -> Normalizer -> Geo -> Alert -> Summarizer -> Views)
  - Isolamento de falhas por fonte na ingestão Bronze
  - Preservação de `fato_ato_enriquecimento`, histórico de `fato_alerta` e temas `KEYWORD_ENGINE`
  - Leitura simultânea via DuckDB `read_only=True` durante escrita no `.tmp` e após `os.replace`
  - Remoção de `.wal` órfão no destino e rollback seguro em erro de transformação
  - CLI com flags práticas e saída JSON estruturada
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

import src.pipeline as pipeline_mod
from src.ingestion.base_estadual import (
    AtoEstadualBruto,
    BaseStateCollector,
    StateCollectorRegistry,
    VotacaoEstadualBruta,
)
from src.ingestion.camara import ResultadoColetaCamara
from src.ingestion.ibge_malhas import LocalidadeBronze
from src.ingestion.querido_diario import ResultadoColetaQueridoDiario
from src.ingestion.senado import ResultadoColetaSenado
from src.pipeline import (
    FONTES_DISPONIVEIS,
    PipelineOrchestrator,
    _tmp_db_path,
    _trocar_banco_atomicamente,
    _wal_path,
    main,
    normalizar_lista_fontes,
)
from src.transform.normalizer import DataNormalizer

REPO_ROOT = Path(__file__).resolve().parent.parent


def _criar_settings_teste(
    tmp_path: Path,
    bronze_dir: Path,
    *,
    coletar_todas_ufs: bool = True,
    alertas_habilitado: bool = True,
    municipios_foco: list[dict[str, str]] | None = None,
) -> tuple[Path, Path, Path, Path]:
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    gold_db = gold_dir / "monitor.duckdb"
    geojson_path = gold_dir / "mapa_regionalizado.geojson"
    keywords_path = REPO_ROOT / "config" / "keywords.yaml"
    glossary_path = REPO_ROOT / "config" / "glossary.yaml"

    if municipios_foco is None:
        municipios_foco = [
            {"codigo_ibge": "3170206", "nome": "Uberlândia", "uf": "MG"},
        ]

    settings_path = tmp_path / "settings_pipeline.yaml"
    settings_path.write_text(
        yaml.safe_dump(
            {
                "projeto": {"nome": "monitor-pipeline-test", "ambiente": "test"},
                "paths": {
                    "bronze_dir": str(bronze_dir),
                    "silver_dir": str(silver_dir),
                    "gold_dir": str(gold_dir),
                    "duckdb_path": str(gold_db),
                    "mapa_geojson_path": str(geojson_path),
                    "keywords_path": str(keywords_path),
                    "glossario_path": str(glossary_path),
                },
                "territorios": {
                    "coletar_todas_ufs": coletar_todas_ufs,
                    "ufs_foco": [{"codigo_ibge": "31", "sigla": "MG", "nome": "Minas Gerais"}],
                    "municipios_foco": municipios_foco,
                },
                "fontes": {
                    "ibge_malhas": {"qualidade": "intermediaria", "timeout_s": 5.0},
                    "camara": {
                        "janela_incremental_dias": 7,
                        "siglas_tipo": ["PL", "PEC"],
                        "delay_entre_paginas_s": 0.0,
                    },
                    "senado": {
                        "max_rps": 5.0,
                        "janela_dias": 15,
                        "siglas_processo": ["PL"],
                    },
                    "querido_diario": {
                        "base_url": "https://api.queridodiario.org.br",
                        "delay_entre_requisicoes_s": 0.0,
                        "janela_dias": 30,
                        "excerpt_size": 300,
                        "number_of_excerpts": 2,
                    },
                    "estaduais": {"ufs_ativas": ["MG"]},
                },
                "alertas": {
                    "habilitado": alertas_habilitado,
                    "severidade_minima_notificacao": "MEDIA",
                    "canais": {"console": False, "webhook_env_var": "MONITOR_WEBHOOK_URL"},
                },
            },
            allow_unicode=True,
        ),
        encoding="utf-8",
    )
    return settings_path, silver_dir, gold_dir, gold_db


def _instalar_coletores_mock(
    monkeypatch: pytest.MonkeyPatch,
    *,
    falhar_fonte: str | None = None,
    falhar_pautas_camara: bool = False,
    chamadas: list[str] | None = None,
) -> list[str]:
    """Substitui todos os coletores Bronze por fakes 100% offline."""
    registro = chamadas if chamadas is not None else []

    class FakeIBGE:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def __enter__(self) -> FakeIBGE:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def coletar_todas_ufs(self) -> list[LocalidadeBronze]:
            registro.append("ibge:todas_ufs")
            if falhar_fonte == "ibge":
                raise RuntimeError("IBGE indisponível")
            return [
                LocalidadeBronze(
                    codigo_ibge="31",
                    nome="Minas Gerais",
                    sigla_uf="MG",
                    nivel_geografico="Unidade da Federação",
                    latitude=-18.45,
                    longitude=-44.67,
                )
            ]

        def coletar_estado(self, uf_id: str) -> LocalidadeBronze:
            registro.append(f"ibge:estado:{uf_id}")
            if falhar_fonte == "ibge":
                raise RuntimeError("IBGE indisponível")
            return LocalidadeBronze(
                codigo_ibge="31",
                nome="Minas Gerais",
                sigla_uf="MG",
                nivel_geografico="Unidade da Federação",
                latitude=-18.45,
                longitude=-44.67,
            )

        def coletar_municipio(self, codigo_ibge: str) -> LocalidadeBronze:
            registro.append(f"ibge:municipio:{codigo_ibge}")
            return LocalidadeBronze(
                codigo_ibge=codigo_ibge,
                nome="Uberlândia",
                sigla_uf="MG",
                nivel_geografico="Município",
                latitude=-18.91,
                longitude=-48.27,
            )

    class FakeCamara:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def __enter__(self) -> FakeCamara:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def coletar_catalogo_temas(self) -> ResultadoColetaCamara:
            registro.append("camara:temas")
            if falhar_fonte == "camara":
                raise RuntimeError("Câmara HTTP 503")
            return ResultadoColetaCamara(
                modo="referencia",
                dataset="codTema",
                registros_ou_bytes=3,
                caminho_arquivo="mock/temas.json",
                cache_hit=True,
            )

        def coletar_proposicoes_incremental(self, **kwargs: Any) -> ResultadoColetaCamara:
            registro.append("camara:proposicoes")
            return ResultadoColetaCamara(
                modo="incremental",
                dataset="proposicoes",
                registros_ou_bytes=2,
                caminho_arquivo="mock/proposicoes.json",
            )

        def coletar_votacoes_incremental(self, **kwargs: Any) -> ResultadoColetaCamara:
            registro.append("camara:votacoes")
            return ResultadoColetaCamara(
                modo="incremental",
                dataset="votacoes",
                registros_ou_bytes=1,
                caminho_arquivo="mock/votacoes.json",
            )

        def coletar_eventos_previstos(self, **kwargs: Any) -> ResultadoColetaCamara:
            registro.append("camara:eventos_previstos")
            if falhar_pautas_camara:
                raise RuntimeError("Endpoint /eventos indisponível")
            bronze_dir = Path(self.kwargs.get("bronze_dir", "mock"))
            bronze_dir.mkdir(parents=True, exist_ok=True)
            arquivo = bronze_dir / "eventos_previstos_mock.json"
            arquivo.write_text(
                json.dumps({"dados": [{"id": 75001}, {"id": 75002}]}, ensure_ascii=False),
                encoding="utf-8",
            )
            return ResultadoColetaCamara(
                modo="incremental",
                dataset="eventos_previstos",
                registros_ou_bytes=2,
                caminho_arquivo=str(arquivo),
            )

        def coletar_pautas_eventos_lote(
            self,
            evento_ids: list[int | str],
            **kwargs: Any,
        ) -> list[ResultadoColetaCamara]:
            registro.append(f"camara:pautas_lote:{len(evento_ids)}")
            return [
                ResultadoColetaCamara(
                    modo="incremental",
                    dataset=f"pauta_evento_{eid}",
                    registros_ou_bytes=2,
                    caminho_arquivo=f"mock/pauta_evento_{eid}.json",
                )
                for eid in evento_ids
            ]

    class FakeSenado:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def __enter__(self) -> FakeSenado:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def coletar_catalogo_assuntos(self) -> ResultadoColetaSenado:
            registro.append("senado:assuntos")
            if falhar_fonte == "senado":
                raise RuntimeError("Senado indisponível 503")
            return ResultadoColetaSenado(
                recurso="processo_assuntos",
                quantidade_registros=2,
                caminho_arquivo="mock/assuntos.json",
                cache_hit=True,
            )

        def coletar_processos(self, **kwargs: Any) -> ResultadoColetaSenado:
            registro.append(f"senado:processos:{kwargs.get('sigla')}")
            return ResultadoColetaSenado(
                recurso="processo",
                quantidade_registros=1,
                caminho_arquivo="mock/processos.json",
            )

        def coletar_votacoes(self, **kwargs: Any) -> ResultadoColetaSenado:
            registro.append("senado:votacoes")
            return ResultadoColetaSenado(
                recurso="votacao",
                quantidade_registros=1,
                caminho_arquivo="mock/votacoes.json",
            )

        def coletar_agenda_plenario(self, **kwargs: Any) -> ResultadoColetaSenado:
            registro.append("senado:agenda")
            return ResultadoColetaSenado(
                recurso="plenario_agenda_dia",
                quantidade_registros=1,
                caminho_arquivo="mock/agenda.json",
            )

    class FakeQueridoDiario:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs

        def __enter__(self) -> FakeQueridoDiario:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def coletar_diarios(self, **kwargs: Any) -> ResultadoColetaQueridoDiario:
            registro.append("querido_diario:diarios")
            if falhar_fonte == "querido_diario":
                raise RuntimeError("Querido Diário timeout")
            return ResultadoColetaQueridoDiario(
                territorios=list(kwargs["territory_ids"]),
                termo_busca=None,
                total_encontrado_api=1,
                registros_coletados=1,
                caminho_arquivo="mock/diarios.json",
            )

    monkeypatch.setattr(pipeline_mod, "IBGEMalhasCollector", FakeIBGE)
    monkeypatch.setattr(pipeline_mod, "CamaraCollector", FakeCamara)
    monkeypatch.setattr(pipeline_mod, "SenadoCollector", FakeSenado)
    monkeypatch.setattr(pipeline_mod, "QueridoDiarioCollector", FakeQueridoDiario)
    return registro


@pytest.mark.unit
def test_normalizar_lista_fontes() -> None:
    assert normalizar_lista_fontes(None) == list(FONTES_DISPONIVEIS)
    assert normalizar_lista_fontes([]) == list(FONTES_DISPONIVEIS)
    assert normalizar_lista_fontes(["camara", "senado", "ibge"]) == [
        "camara",
        "senado",
        "ibge",
    ]
    assert normalizar_lista_fontes(["CAMARA,senado", "camara", "ibge"]) == [
        "camara",
        "senado",
        "ibge",
    ]

    with pytest.raises(ValueError, match="Fonte desconhecida"):
        normalizar_lista_fontes(["camara", "fonte_invalida"])


@pytest.mark.integration
def test_execucao_completa_com_coletores_mockados_e_troca_atomica(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_path, silver_dir, gold_dir, gold_db = _criar_settings_teste(
        tmp_path,
        bronze_sample_dir,
    )
    chamadas = _instalar_coletores_mock(monkeypatch)

    orchestrator = PipelineOrchestrator(settings_path=settings_path)
    resumo = orchestrator.executar(
        pular_ingestao=False,
        offline=True,
        sem_llm=True,
        limite_resumos=50,
    )

    assert resumo.status_geral == "sucesso"
    assert resumo.troca_atomica_realizada is True
    assert resumo.erros == []

    # Verifica ingestão de todas as 5 fontes padrão (estaduais marcada como pulado sem coletor)
    status_por_fonte = {item.fonte: item.status for item in resumo.ingestao}
    assert status_por_fonte == {
        "ibge": "ok",
        "camara": "ok",
        "senado": "ok",
        "querido_diario": "ok",
        "estaduais": "pulado",
    }
    assert "ibge:todas_ufs" in chamadas
    assert "camara:proposicoes" in chamadas
    assert "camara:eventos_previstos" in chamadas
    assert "camara:pautas_lote:2" in chamadas
    assert "senado:votacoes" in chamadas
    assert "querido_diario:diarios" in chamadas

    detalhes_camara = next(item.detalhes for item in resumo.ingestao if item.fonte == "camara")
    assert detalhes_camara["eventos_previstos_coletados"] == 2
    assert detalhes_camara["pautas_eventos_coletadas"] == 2
    assert detalhes_camara["pauta_itens_coletados"] == 4

    # Verifica sequência completa de transformação e views Gold
    for etapa in (
        "normalizer",
        "geo_enrichment",
        "alert_engine",
        "summarizer",
        "gold_views",
        "troca_atomica",
    ):
        assert etapa in resumo.etapas
        assert resumo.etapas[etapa].status == "ok"

    # Banco promovido sem resíduos temporários nem WAL órfão
    assert gold_db.exists()
    assert not _tmp_db_path(gold_db).exists()
    assert not _wal_path(gold_db).exists()
    assert not _wal_path(_tmp_db_path(gold_db)).exists()
    assert (gold_dir / "mapa_regionalizado.geojson").exists()
    assert (silver_dir / "fato_ato_enriquecimento.parquet").exists()

    with duckdb.connect(str(gold_db), read_only=True) as con:
        total_eventos = con.execute("SELECT COUNT(*) FROM vw_eventos_acessiveis").fetchone()[0]
        total_regional = con.execute("SELECT COUNT(*) FROM vw_resumo_regional").fetchone()[0]
        assert total_eventos > 0
        assert total_regional > 0


@pytest.mark.integration
def test_execucao_com_coletor_estadual_registrado_e_uf_foco(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_path, _, _, gold_db = _criar_settings_teste(
        tmp_path,
        bronze_sample_dir,
        coletar_todas_ufs=False,
        municipios_foco=[],
    )
    chamadas = _instalar_coletores_mock(monkeypatch)

    @StateCollectorRegistry.register
    class FakeALMGCollector(BaseStateCollector):
        uf = "MG"
        codigo_ibge_uf = "31"
        casa_legislativa = "ALMG"

        def coletar_proposicoes(self, data_inicio: date, data_fim: date) -> list[AtoEstadualBruto]:
            chamadas.append("estaduais:MG:proposicoes")
            return []

        def coletar_votacoes(self, data_inicio: date, data_fim: date) -> list[VotacaoEstadualBruta]:
            chamadas.append("estaduais:MG:votacoes")
            return []

    resumo = PipelineOrchestrator(settings_path=settings_path).executar(
        fontes=["ibge", "querido_diario", "estaduais"],
        offline=True,
        sem_llm=True,
    )

    assert resumo.status_geral == "sucesso"
    status_por_fonte = {item.fonte: item.status for item in resumo.ingestao}
    assert status_por_fonte == {
        "ibge": "ok",
        "querido_diario": "pulado",
        "estaduais": "ok",
    }
    assert "ibge:estado:31" in chamadas
    assert "estaduais:MG:proposicoes" in chamadas
    assert gold_db.exists()


@pytest.mark.integration
def test_isolamento_de_falha_quando_um_coletor_lanca_excecao(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_path, _, _, gold_db = _criar_settings_teste(tmp_path, bronze_sample_dir)
    chamadas = _instalar_coletores_mock(monkeypatch, falhar_fonte="senado")

    orchestrator = PipelineOrchestrator(settings_path=settings_path)
    resumo = orchestrator.executar(
        fontes=["ibge", "senado", "camara"],
        offline=True,
        sem_llm=True,
        limite_resumos=20,
    )

    # A pipeline conclui com sucesso_parcial e promove o banco Gold normalmente
    assert resumo.status_geral == "sucesso_parcial"
    assert resumo.troca_atomica_realizada is True
    assert gold_db.exists()

    por_fonte = {item.fonte: item for item in resumo.ingestao}
    assert por_fonte["ibge"].status == "ok"
    assert por_fonte["senado"].status == "erro"
    assert por_fonte["senado"].erro_tipo == "RuntimeError"
    assert "Senado indisponível 503" in (por_fonte["senado"].erro_mensagem or "")
    # Confirma que o coletor posterior (`camara`) foi executado mesmo após a falha do Senado
    assert por_fonte["camara"].status == "ok"
    assert "camara:proposicoes" in chamadas

    assert len(resumo.erros) == 1
    assert resumo.erros[0]["fase"] == "ingestao"
    assert resumo.erros[0]["origem"] == "senado"
    assert resumo.erros[0]["tipo"] == "RuntimeError"


@pytest.mark.integration
def test_preservacao_enriquecimento_e_historico_alertas_na_troca_atomica(
    bronze_sample_dir: Path,
    tmp_path: Path,
) -> None:
    settings_path, _, _, gold_db = _criar_settings_teste(tmp_path, bronze_sample_dir)
    orchestrator = PipelineOrchestrator(settings_path=settings_path)

    # 1ª rodada cria o banco Gold inicial
    resumo_1 = orchestrator.executar(
        pular_ingestao=True,
        offline=True,
        sem_llm=True,
        limite_resumos=50,
    )
    assert resumo_1.status_geral == "sucesso"

    # Personaliza cache de linguagem simples (simulando resposta LLM cara) e histórico de alertas
    with duckdb.connect(str(gold_db)) as con:
        ato_id_teste = con.execute(
            "SELECT ato_id FROM fato_ato_enriquecimento ORDER BY ato_id LIMIT 1"
        ).fetchone()[0]
        con.execute(
            """
            UPDATE fato_ato_enriquecimento
            SET titulo_amigavel = 'Título Cache LLM Preservado',
                resumo_cidadao = 'Resumo cidadão previamente gerado e preservado na troca atômica.',
                modelo_llm = 'gemini:gemini-2.5-flash'
            WHERE ato_id = ?
            """,
            [ato_id_teste],
        )
        alerta_id_teste = con.execute(
            "SELECT alerta_id FROM fato_alerta ORDER BY alerta_id LIMIT 1"
        ).fetchone()[0]
        con.execute(
            "UPDATE fato_alerta SET enviado = TRUE WHERE alerta_id = ?",
            [alerta_id_teste],
        )
        qtd_enriq_antes = con.execute("SELECT COUNT(*) FROM fato_ato_enriquecimento").fetchone()[0]
        qtd_kw_antes = con.execute(
            "SELECT COUNT(*) FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'"
        ).fetchone()[0]

    # 2ª rodada executa tudo em `monitor.duckdb.tmp` e faz `os.replace`
    resumo_2 = orchestrator.executar(
        pular_ingestao=True,
        offline=True,
        sem_llm=True,
        limite_resumos=50,
    )
    assert resumo_2.status_geral == "sucesso"
    assert resumo_2.troca_atomica_realizada is True
    assert resumo_2.etapas["summarizer"].metricas["pulados_cache"] >= qtd_enriq_antes

    # Verifica preservação integral após troca atômica
    with duckdb.connect(str(gold_db), read_only=True) as con:
        row_enriq = con.execute(
            """
            SELECT titulo_amigavel, resumo_cidadao, modelo_llm
            FROM fato_ato_enriquecimento
            WHERE ato_id = ?
            """,
            [ato_id_teste],
        ).fetchone()
        assert row_enriq == (
            "Título Cache LLM Preservado",
            "Resumo cidadão previamente gerado e preservado na troca atômica.",
            "gemini:gemini-2.5-flash",
        )

        enviado = con.execute(
            "SELECT enviado FROM fato_alerta WHERE alerta_id = ?",
            [alerta_id_teste],
        ).fetchone()[0]
        assert enviado is True

        qtd_kw_depois = con.execute(
            "SELECT COUNT(*) FROM fato_ato_tema WHERE origem = 'KEYWORD_ENGINE'"
        ).fetchone()[0]
        assert qtd_kw_depois == qtd_kw_antes


@pytest.mark.integration
def test_leitura_simultanea_read_only_durante_escrita_tmp_e_apos_troca(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_path, _, _, gold_db = _criar_settings_teste(tmp_path, bronze_sample_dir)
    orchestrator = PipelineOrchestrator(settings_path=settings_path)

    # 1ª rodada popula o banco Gold servido pela API
    resumo_1 = orchestrator.executar(
        pular_ingestao=True,
        offline=True,
        sem_llm=True,
    )
    assert resumo_1.status_geral == "sucesso"

    leituras_concorrentes: list[int] = []
    executar_original = DataNormalizer.executar

    def executar_com_leitor_simultaneo(self: DataNormalizer) -> dict[str, int]:
        # Confirma que o normalizer escreve no `.tmp` e não no banco final
        assert self.gold_db_path == _tmp_db_path(gold_db)
        # Simula a API FastAPI abrindo o banco de produção em read_only=True
        # exatamente enquanto a pipeline executa escrita no banco temporário.
        with duckdb.connect(str(gold_db), read_only=True) as con_api:
            resultado = executar_original(self)
            qtd = con_api.execute("SELECT COUNT(*) FROM vw_eventos_acessiveis").fetchone()[0]
            leituras_concorrentes.append(int(qtd))
        return resultado

    monkeypatch.setattr(DataNormalizer, "executar", executar_com_leitor_simultaneo)

    resumo_2 = orchestrator.executar(
        pular_ingestao=True,
        offline=True,
        sem_llm=True,
    )
    assert resumo_2.status_geral == "sucesso"
    assert resumo_2.troca_atomica_realizada is True
    assert len(leituras_concorrentes) == 1
    assert leituras_concorrentes[0] > 0

    # Após a troca atômica, múltiplas conexões read_only=True leem simultaneamente
    with (
        duckdb.connect(str(gold_db), read_only=True) as con1,
        duckdb.connect(str(gold_db), read_only=True) as con2,
    ):
        c1 = con1.execute("SELECT COUNT(*) FROM vw_eventos_acessiveis").fetchone()[0]
        c2 = con2.execute("SELECT COUNT(*) FROM vw_resumo_regional").fetchone()[0]
        assert c1 > 0
        assert c2 > 0


@pytest.mark.unit
def test_troca_atomica_remove_wal_orfao_no_destino(tmp_path: Path) -> None:
    gold_db = tmp_path / "monitor.duckdb"
    tmp_db = _tmp_db_path(gold_db)
    dest_wal = _wal_path(gold_db)

    # Cria banco temporário válido com CHECKPOINT limpo
    with duckdb.connect(str(tmp_db)) as con:
        con.execute("CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (42); CHECKPOINT;")

    # Cria banco antigo + WAL órfão corrompido no destino
    gold_db.write_bytes(b"banco_antigo")
    dest_wal.write_bytes(b"wal_orfao_incompativel")
    assert dest_wal.exists()

    _trocar_banco_atomicamente(tmp_db, gold_db)

    assert gold_db.exists()
    assert not tmp_db.exists()
    assert not dest_wal.exists()

    # Abre sem erro de replay de WAL incompatível
    with duckdb.connect(str(gold_db), read_only=True) as con_ro:
        assert con_ro.execute("SELECT id FROM t").fetchone()[0] == 42


@pytest.mark.integration
def test_rollback_seguro_preserva_gold_original_em_falha_transformacao(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_path, _, _, gold_db = _criar_settings_teste(tmp_path, bronze_sample_dir)
    orchestrator = PipelineOrchestrator(settings_path=settings_path)

    # Cria banco Gold inicial saudável
    res_ok = orchestrator.executar(pular_ingestao=True, offline=True, sem_llm=True)
    assert res_ok.status_geral == "sucesso"

    with duckdb.connect(str(gold_db), read_only=True) as con:
        eventos_antes = con.execute("SELECT COUNT(*) FROM vw_eventos_acessiveis").fetchone()[0]

    def falhar_views(**kwargs: Any) -> Any:
        raise RuntimeError("Falha simulada nas views Gold")

    monkeypatch.setattr(pipeline_mod, "atualizar_views_gold", falhar_views)

    res_falha = orchestrator.executar(pular_ingestao=True, offline=True, sem_llm=True)
    assert res_falha.status_geral == "falha"
    assert res_falha.troca_atomica_realizada is False
    assert res_falha.etapas["gold_views"].status == "erro"
    assert any(e["origem"] == "gold_views" for e in res_falha.erros)

    # Temporário foi limpo e banco Gold original permanece íntegro e legível
    assert not _tmp_db_path(gold_db).exists()
    assert not _wal_path(_tmp_db_path(gold_db)).exists()
    with duckdb.connect(str(gold_db), read_only=True) as con:
        eventos_depois = con.execute("SELECT COUNT(*) FROM vw_eventos_acessiveis").fetchone()[0]
        assert eventos_depois == eventos_antes


@pytest.mark.integration
def test_cli_flags_e_saida_json_estruturada(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    settings_path, _, _, _ = _criar_settings_teste(tmp_path, bronze_sample_dir)

    # 1. Execução CLI com --pular-ingestao --offline --sem-llm --limite-resumos 2
    exit_code = main(
        [
            "--settings",
            str(settings_path),
            "--pular-ingestao",
            "--offline",
            "--sem-llm",
            "--limite-resumos",
            "2",
        ]
    )
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["status_geral"] == "sucesso"
    assert payload["troca_atomica_realizada"] is True
    assert payload["parametros"]["pular_ingestao"] is True
    assert payload["parametros"]["offline"] is True
    assert payload["parametros"]["sem_llm"] is True
    assert payload["parametros"]["limite_resumos"] == 2
    assert payload["etapas"]["summarizer"]["metricas"]["processados_lote"] <= 2

    # 2. Execução CLI com --fontes camara senado ibge e falha isolada no Senado -> exit code 0
    _instalar_coletores_mock(monkeypatch, falhar_fonte="senado")
    exit_code_parcial = main(
        [
            "--settings",
            str(settings_path),
            "--fontes",
            "camara",
            "senado",
            "ibge",
            "--offline",
            "--sem-llm",
            "--limite-resumos",
            "5",
        ]
    )
    assert exit_code_parcial == 0
    payload_parcial = json.loads(capsys.readouterr().out)
    assert payload_parcial["status_geral"] == "sucesso_parcial"
    assert payload_parcial["parametros"]["fontes"] == ["camara", "senado", "ibge"]
    assert len(payload_parcial["erros"]) == 1
    assert payload_parcial["erros"][0]["origem"] == "senado"

    # 3. Falha fatal na transformação -> exit code 1
    def falhar_views(**kwargs: Any) -> Any:
        raise RuntimeError("Erro fatal de view")

    monkeypatch.setattr(pipeline_mod, "atualizar_views_gold", falhar_views)
    exit_code_erro = main(
        [
            "--settings",
            str(settings_path),
            "--pular-ingestao",
            "--offline",
            "--sem-llm",
        ]
    )
    assert exit_code_erro == 1
    payload_erro = json.loads(capsys.readouterr().out)
    assert payload_erro["status_geral"] == "falha"
    assert payload_erro["troca_atomica_realizada"] is False


@pytest.mark.integration
def test_isolamento_falha_pautas_camara_e_pular_ingestao_normaliza_pautas(
    bronze_sample_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings_path, silver_dir, _, gold_db = _criar_settings_teste(tmp_path, bronze_sample_dir)

    # 1. Falha isolada na coleta de pautas da Câmara NÃO derruba a fonte `camara`
    chamadas = _instalar_coletores_mock(monkeypatch, falhar_pautas_camara=True)
    orchestrator = PipelineOrchestrator(settings_path=settings_path)
    resumo_iso = orchestrator.executar(
        fontes=["camara"],
        offline=True,
        sem_llm=True,
    )
    assert resumo_iso.status_geral == "sucesso"
    assert resumo_iso.erros == []
    assert "camara:proposicoes" in chamadas
    assert "camara:votacoes" in chamadas
    assert "camara:eventos_previstos" in chamadas
    camara_res = resumo_iso.ingestao[0]
    assert camara_res.status == "ok"
    assert camara_res.detalhes["proposicoes_coletadas"] == 2
    assert camara_res.detalhes["votacoes_coletadas"] == 1
    assert camara_res.detalhes["eventos_previstos_coletados"] == 0
    assert camara_res.detalhes["pautas_eventos_coletadas"] == 0
    assert camara_res.detalhes["pauta_itens_coletados"] == 0

    # 2. Com `--pular-ingestao`, pautas já presentes na Bronze são normalizadas normalmente
    camara_bronze = bronze_sample_dir / "camara"
    (camara_bronze / "eventos_previstos_2026-04-20_a_2026-04-27.json").write_text(
        json.dumps(
            {
                "dados": [
                    {
                        "id": 79001,
                        "dataHoraInicio": "2026-04-22T14:00:00",
                        "situacao": "Convocada",
                        "orgaos": [{"sigla": "PLEN"}],
                    }
                ]
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    (camara_bronze / "pauta_evento_79001.json").write_text(
        json.dumps(
            {
                "evento_id": "79001",
                "dados": [
                    {
                        "ordem": 1,
                        "titulo": "PL 100/2026 em pauta",
                        "proposicao_": {"id": 2600100, "siglaTipo": "PL", "numero": 100, "ano": 2026},
                    }
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    chamadas.clear()
    resumo_skip = orchestrator.executar(
        pular_ingestao=True,
        offline=True,
        sem_llm=True,
    )
    assert resumo_skip.status_geral == "sucesso"
    assert chamadas == []
    assert resumo_skip.etapas["normalizer"].metricas["fato_pauta_legislativa"] == 1
    assert resumo_skip.etapas["gold_views"].metricas["eventos_pauta"] == 1
    assert (silver_dir / "fato_pauta_legislativa.parquet").exists()

    with duckdb.connect(str(gold_db), read_only=True) as con:
        pautados = con.execute(
            "SELECT evento_id FROM vw_eventos_acessiveis WHERE estagio_evento = 'PAUTADO'"
        ).fetchall()
        assert pautados == [("PAUTA:CAMARA:79001:2600100",)]
