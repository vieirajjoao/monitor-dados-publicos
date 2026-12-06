"""Fixtures compartilhadas e isolamento de estado global para a suíte de testes."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pytest
import yaml

from src.alerts.engine import AlertEngine
from src.ingestion.base_estadual import StateCollectorRegistry
from src.transform.geo_enrichment import GeoEnricher
from src.transform.glossary import _carregar_compilado_cached
from src.transform.normalizer import DataNormalizer

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def _isolamento_estado_global(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Garante isolamento de estado global, caches e variáveis de ambiente entre testes."""
    collectors_backup = dict(StateCollectorRegistry._collectors)
    StateCollectorRegistry._collectors.clear()
    _carregar_compilado_cached.cache_clear()

    for env_var in (
        "GEMINI_API_KEY",
        "OPENAI_API_KEY",
        "OPENAI_BASE_URL",
        "MONITOR_WEBHOOK_URL",
    ):
        monkeypatch.delenv(env_var, raising=False)

    yield

    StateCollectorRegistry._collectors.clear()
    StateCollectorRegistry._collectors.update(collectors_backup)
    _carregar_compilado_cached.cache_clear()


def _write_json(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    return path


def _criar_bronze_sample(base_dir: Path) -> Path:
    """Popula uma árvore Bronze sintética, realista e completa no diretório informado."""
    bronze = base_dir / "bronze"

    # ------------------------------------------------------------------
    # 1. IBGE (catálogo, metadados e GeoJSON válidos)
    # ------------------------------------------------------------------
    ibge_dir = bronze / "ibge"
    _write_json(
        ibge_dir / "ufs_catalogo.json",
        [
            {
                "codigo_ibge": "31",
                "nome": "Minas Gerais",
                "sigla_uf": "MG",
                "nivel_geografico": "Unidade da Federação",
                "latitude": -18.4562,
                "longitude": -44.6736,
                "area_km2": 586513.983,
                "caminho_geojson": str(ibge_dir / "geojson" / "estados_31.geojson"),
            },
            {
                "codigo_ibge": "35",
                "nome": "São Paulo",
                "sigla_uf": "SP",
                "nivel_geografico": "Unidade da Federação",
                "latitude": -22.2634,
                "longitude": -48.7339,
                "area_km2": 248219.485,
                "caminho_geojson": None,
            },
        ],
    )
    _write_json(
        ibge_dir / "metadados" / "estados_31_metadados.json",
        {
            "id": "31",
            "nivel-geografico": "Unidade da Federação",
            "centroide": {"latitude": -18.4562, "longitude": -44.6736},
            "area": {"dimensao": "586513.983", "unidade": {"id": "km2"}},
        },
    )
    _write_json(
        ibge_dir / "metadados" / "municipios_3170206_metadados.json",
        {
            "id": "3170206",
            "nivel-geografico": "Município",
            "centroide": {"latitude": -18.9186, "longitude": -48.2772},
            "area": {"dimensao": "4115.206", "unidade": {"id": "km2"}},
        },
    )
    _write_json(
        ibge_dir / "geojson" / "estados_31.geojson",
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"codarea": "31"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [-46.0, -20.0],
                                [-42.0, -20.0],
                                [-42.0, -16.0],
                                [-46.0, -16.0],
                                [-46.0, -20.0],
                            ]
                        ],
                    },
                }
            ],
        },
    )
    _write_json(
        ibge_dir / "geojson" / "municipios_3170206.geojson",
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"codarea": "3170206"},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [
                            [
                                [-48.5, -19.1],
                                [-48.0, -19.1],
                                [-48.0, -18.7],
                                [-48.5, -18.7],
                                [-48.5, -19.1],
                            ]
                        ],
                    },
                }
            ],
        },
    )

    # ------------------------------------------------------------------
    # 2. Câmara dos Deputados (referências, estáticos e incrementais)
    # ------------------------------------------------------------------
    camara_dir = bronze / "camara"
    _write_json(
        camara_dir / "referencias" / "temas.json",
        {
            "fonte": "camara_api_v2",
            "endpoint": "/referencias/proposicoes/codTema",
            "dados": [
                {"cod": "56", "nome": "Saúde"},
                {"cod": "40", "nome": "Economia"},
                {"cod": "62", "nome": "Ciência, Tecnologia e Inovação"},
            ],
        },
    )
    _write_json(
        camara_dir / "estaticos" / "proposicoes" / "proposicoes-2026.json",
        {
            "dados": [
                {
                    "id": 2600100,
                    "siglaTipo": "PL",
                    "numero": 100,
                    "ano": 2026,
                    "dataApresentacao": "2026-04-02T10:00:00",
                    "ementa": (
                        "Altera a Lei nº 8.080, de 19 de setembro de 1990, para ampliar "
                        "o acesso a medicamento no Sistema Único de Saúde em Minas Gerais, "
                        "e dá outras providências."
                    ),
                    "statusProposicao": {"descricaoSituacao": "Pronta para Pauta"},
                    "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                },
                {
                    "id": 2600200,
                    "siglaTipo": "PEC",
                    "numero": 10,
                    "ano": 2026,
                    "dataApresentacao": "2026-04-03T14:30:00",
                    "ementa": (
                        "Proposta de Emenda à Constituição que altera regras do "
                        "orçamento público e tributação."
                    ),
                    "statusProposicao": {"descricaoSituacao": "Aguardando Parecer"},
                    "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600200",
                },
                {
                    "id": 2600300,
                    "siglaTipo": "PL",
                    "numero": 300,
                    "ano": 2026,
                    "dataApresentacao": "2026-04-04T09:00:00",
                    "ementa": "Denomina viaduto rodoviário em homenagem a cidadão ilustre.",
                    "statusProposicao": {"descricaoSituacao": "Em Tramitação"},
                    "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600300",
                },
            ]
        },
    )
    _write_json(
        camara_dir / "estaticos" / "proposicoesTemas" / "proposicoesTemas-2026.json",
        {
            "dados": [
                {
                    "uriProposicao": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                    "codTema": 56,
                    "relevancia": 1,
                },
                {
                    "uriProposicao": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600200",
                    "codTema": 40,
                    "tema": "Economia",
                    "relevancia": 2,
                },
            ]
        },
    )
    _write_json(
        camara_dir / "estaticos" / "votacoes" / "votacoes-2026.json",
        {
            "dados": [
                {
                    "id": "2600100-10",
                    "data": "2026-04-10",
                    "dataHoraRegistro": "2026-04-10T19:15:00",
                    "siglaOrgao": "PLEN",
                    "descricao": "Aprovado o Parecer.",
                    "aprovacao": 1,
                    "votosSim": 312,
                    "votosNao": 85,
                    "votosOutros": 4,
                    "uriProposicaoObjeto": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                    "uri": "https://dadosabertos.camara.leg.br/api/v2/votacoes/2600100-10",
                },
                {
                    "id": "2100999-5",
                    "data": "2026-04-12",
                    "dataHoraRegistro": "2026-04-12T20:00:00",
                    "siglaOrgao": "PLEN",
                    "descricao": (
                        "Aprovado o Requerimento de Urgência (Art. 155 do RICD) "
                        "apresentado pelo Dep. Exemplo (PT-MG)."
                    ),
                    "aprovacao": 1,
                    "votosSim": 350,
                    "votosNao": 40,
                    "votosOutros": 2,
                    "uriProposicaoObjeto": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2100999",
                    "uri": "https://dadosabertos.camara.leg.br/api/v2/votacoes/2100999-5",
                },
            ]
        },
    )
    _write_json(
        camara_dir / "estaticos" / "votacoesProposicoes" / "votacoesProposicoes-2026.json",
        {
            "dados": [
                {
                    "idVotacao": "2600100-10",
                    "descricao": "Aprovado o texto principal em Plenário",
                    "proposicao_": {
                        "id": 2600100,
                        "siglaTipo": "PL",
                        "numero": 100,
                        "ano": 2026,
                        "ementa": (
                            "Altera a Lei nº 8.080, de 19 de setembro de 1990, para ampliar "
                            "o acesso a medicamento no Sistema Único de Saúde em Minas Gerais, "
                            "e dá outras providências."
                        ),
                        "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                    },
                },
                {
                    "idVotacao": "2100999-5",
                    "descricao": "Regime de urgência aprovado para proposição principal",
                    "proposicao_": {
                        "id": 2100999,
                        "siglaTipo": "PL",
                        "numero": 4012,
                        "ano": 2021,
                        "ementa": (
                            "Institui programa nacional de inteligência artificial "
                            "para segurança pública e energia renovável."
                        ),
                        "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2100999",
                    },
                },
                {
                    "idVotacao": "2100999-5",
                    "descricao": "Proposição apensada afetada pela urgência",
                    "proposicao_": {
                        "id": 2600100,
                        "siglaTipo": "PL",
                        "numero": 100,
                        "ano": 2026,
                        "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                    },
                },
            ]
        },
    )
    _write_json(
        camara_dir / "incremental" / "proposicoes_2026-04-01_a_2026-04-15.json",
        [
            {
                "id": 2600400,
                "siglaTipo": "MPV",
                "numero": 1343,
                "ano": 2026,
                "dataApresentacao": "2026-04-13T11:00:00",
                "ementa": (
                    "Medida Provisória que estabelece regras para trabalho remoto "
                    "e educação básica em Uberlândia/MG."
                ),
                "statusProposicao": {"descricaoSituacao": "Em Votação"},
                "uri": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600400",
            }
        ],
    )
    _write_json(
        camara_dir / "incremental" / "votacoes_2026-04-01_a_2026-04-15.json",
        [
            {
                "id": "2600100-10",
                "data": "2026-04-10",
                "dataHoraRegistro": "2026-04-10T19:15:00",
                "siglaOrgao": "PLEN",
                "descricao": "Aprovado o Parecer.",
                "aprovacao": 1,
                "uriProposicaoObjeto": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600100",
                "uri": "https://dadosabertos.camara.leg.br/api/v2/votacoes/2600100-10",
            },
            {
                "id": "2600400-1",
                "data": "2026-04-14",
                "dataHoraRegistro": "2026-04-14T18:30:00",
                "siglaOrgao": "PLEN",
                "descricao": "Mantido o texto. Sim: 290; Não: 110; Abstenção: 5.",
                "aprovacao": None,
                "uriProposicaoObjeto": "https://dadosabertos.camara.leg.br/api/v2/proposicoes/2600400",
                "uri": "https://dadosabertos.camara.leg.br/api/v2/votacoes/2600400-1",
            },
        ],
    )
    _write_json(
        camara_dir / "incremental" / "temas" / "proposicao_temas_2600400.json",
        {
            "proposicao_id": "2600400",
            "temas": [
                {
                    "codTema": 62,
                    "tema": "Ciência, Tecnologia e Inovação",
                    "relevancia": 2,
                }
            ],
        },
    )

    # ------------------------------------------------------------------
    # 3. Senado Federal
    # ------------------------------------------------------------------
    senado_dir = bronze / "senado"
    _write_json(
        senado_dir / "referencias" / "assuntos.json",
        [
            {
                "id": 901,
                "assuntoGeral": "Meio Ambiente",
                "assuntoEspecifico": "Mudanças Climáticas",
            }
        ],
    )
    _write_json(
        senado_dir / "processos_PL_2026-04-01_a_2026-04-15.json",
        [
            {
                "id": "80001",
                "identificacao": "PL 55/2026",
                "dataApresentacao": "2026-04-05",
                "ementa": "Dispõe sobre mudanças climáticas e mineração sustentável.",
                "tramitando": "Sim",
            }
        ],
    )
    _write_json(
        senado_dir / "detalhes" / "processo_detalhe_80001.json",
        {
            "id": "80001",
            "classificacoes": [
                {"codigo": "CLF-1", "descricao": "Meio Ambiente"},
            ],
            "assuntos": [{"id": 901}],
            "documento": {
                "dataApresentacao": "2026-04-05",
                "ementa": "Dispõe sobre mudanças climáticas e mineração sustentável.",
            },
        },
    )
    _write_json(
        senado_dir / "votacoes_2026-04-01_a_2026-04-15.json",
        [
            {
                "codigoSessaoVotacao": "SV-900",
                "idProcesso": "80001",
                "siglaCasa": "SF",
                "dataSessao": "2026-04-11",
                "descricaoVotacao": "Votação nominal do substitutivo ao PL 55/2026.",
                "resultadoVotacao": "Aprovado",
                "totalVotosSim": 52,
                "totalVotosNao": 14,
                "totalVotosAbstencao": 1,
            }
        ],
    )

    # ------------------------------------------------------------------
    # 4. Querido Diário (Municipal)
    # ------------------------------------------------------------------
    qd_dir = bronze / "querido_diario"
    _write_json(
        qd_dir / "diarios_3170206_orcamento_2026-04-01_a_2026-04-15.json",
        {
            "metadados_coleta": {
                "territory_ids": ["3170206"],
                "querystring": "licitação",
                "total_gazettes": 1,
                "coletados": 1,
            },
            "gazettes": [
                {
                    "territory_id": "3170206",
                    "territory_name": "Uberlândia",
                    "date": "2026-04-08",
                    "edition": "6801",
                    "url": "https://queridodiario.ok.org.br/diario/6801",
                    "excerpts": [
                        "Abertura de licitação para compra de medicamento em Uberlândia."
                    ],
                }
            ],
        },
    )

    # ------------------------------------------------------------------
    # 5. Estadual (MG / ALMG)
    # ------------------------------------------------------------------
    est_dir = bronze / "estaduais" / "mg"
    _write_json(
        est_dir / "atos_2026-04-01_a_2026-04-15.json",
        [
            {
                "uf": "MG",
                "codigo_ibge_uf": "31",
                "casa_legislativa": "ALMG",
                "id_origem": "ALMG-1001",
                "tipo_ato": "PL",
                "numero": "1001",
                "ano": 2026,
                "data_apresentacao": "2026-04-06",
                "ementa": "Dispõe sobre ferrovia e orçamento estadual em Minas Gerais.",
                "situacao": "Em tramitação",
                "url_origem": "https://www.almg.gov.br/projetos/1001",
            }
        ],
    )
    _write_json(
        est_dir / "votacoes_2026-04-01_a_2026-04-15.json",
        [
            {
                "uf": "MG",
                "codigo_ibge_uf": "31",
                "casa_legislativa": "ALMG",
                "id_votacao_origem": "ALMG-VOT-1",
                "id_ato_origem": "ALMG-1001",
                "data_votacao": "2026-04-09",
                "descricao": "Votação em 1º turno sobre ferrovia estadual.",
                "resultado": "Aprovado",
                "votos_sim": 48,
                "votos_nao": 12,
                "abstencoes": 2,
            }
        ],
    )

    return bronze


@pytest.fixture
def bronze_sample_dir(tmp_path: Path) -> Path:
    """Cria uma árvore Bronze sintética, realista e completa em diretório temporário."""
    return _criar_bronze_sample(tmp_path)


def _escrever_settings_temp(
    settings_path: Path,
    bronze_dir: Path,
    silver_dir: Path,
    gold_dir: Path,
    gold_db: Path,
    geojson_path: Path,
    keywords_path: Path,
    glossary_path: Path,
) -> None:
    settings_data = {
        "projeto": {"nome": "monitor-dados-publicos-test", "ambiente": "test"},
        "paths": {
            "bronze_dir": str(bronze_dir),
            "silver_dir": str(silver_dir),
            "gold_dir": str(gold_dir),
            "duckdb_path": str(gold_db),
            "mapa_geojson_path": str(geojson_path),
            "keywords_path": str(keywords_path),
            "glossario_path": str(glossary_path),
        },
        "alertas": {
            "habilitado": True,
            "severidade_minima_notificacao": "MEDIA",
            "canais": {
                "console": False,
                "webhook_env_var": "MONITOR_WEBHOOK_URL",
            },
        },
        "dashboard": {
            "titulo": "Monitor Teste Regionalizado",
            "centro_inicial": {"latitude": -18.9186, "longitude": -48.2772},
            "zoom_inicial": 6,
        },
    }
    settings_path.write_text(
        yaml.safe_dump(settings_data, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )


@pytest.fixture(scope="session")
def _gold_env_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Constrói uma única vez o template Gold/Silver em diretório temporário da sessão."""
    base = tmp_path_factory.mktemp("gold_template")
    bronze_dir = _criar_bronze_sample(base)
    silver_dir = base / "silver"
    gold_dir = base / "gold"
    gold_db = gold_dir / "monitor.duckdb"
    geojson_path = gold_dir / "mapa_regionalizado.geojson"
    keywords_path = REPO_ROOT / "config" / "keywords.yaml"
    glossary_path = REPO_ROOT / "config" / "glossary.yaml"
    settings_path = base / "settings.yaml"

    _escrever_settings_temp(
        settings_path,
        bronze_dir,
        silver_dir,
        gold_dir,
        gold_db,
        geojson_path,
        keywords_path,
        glossary_path,
    )

    DataNormalizer(
        bronze_dir=bronze_dir,
        silver_dir=silver_dir,
        gold_db_path=gold_db,
    ).executar()

    GeoEnricher(
        bronze_ibge_dir=bronze_dir / "ibge",
        silver_dir=silver_dir,
        gold_dir=gold_dir,
        gold_db_path=gold_db,
    ).executar(resolver_nomes=False)

    AlertEngine(
        settings_path=settings_path,
        keywords_path=keywords_path,
        gold_db_path=gold_db,
        silver_dir=silver_dir,
    ).executar()

    return base


@pytest.fixture
def populated_gold_env(_gold_env_template: Path, tmp_path: Path) -> dict[str, Path]:
    """Fornece cópia isolada do ambiente Gold/Silver populado em tmp_path do teste."""
    bronze_dir = tmp_path / "bronze"
    silver_dir = tmp_path / "silver"
    gold_dir = tmp_path / "gold"
    shutil.copytree(_gold_env_template / "bronze", bronze_dir)
    shutil.copytree(_gold_env_template / "silver", silver_dir)
    shutil.copytree(_gold_env_template / "gold", gold_dir)

    gold_db = gold_dir / "monitor.duckdb"
    geojson_path = gold_dir / "mapa_regionalizado.geojson"
    keywords_path = REPO_ROOT / "config" / "keywords.yaml"
    glossary_path = REPO_ROOT / "config" / "glossary.yaml"
    settings_path = tmp_path / "settings.yaml"

    _escrever_settings_temp(
        settings_path,
        bronze_dir,
        silver_dir,
        gold_dir,
        gold_db,
        geojson_path,
        keywords_path,
        glossary_path,
    )

    return {
        "bronze": bronze_dir,
        "silver": silver_dir,
        "gold_dir": gold_dir,
        "gold_db": gold_db,
        "geojson": geojson_path,
        "settings_path": settings_path,
        "keywords_path": keywords_path,
        "glossary_path": glossary_path,
    }
