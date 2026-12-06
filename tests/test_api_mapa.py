"""Testes offline dos endpoints geoespaciais de mapa e resumo regional (Issue #9)."""

from __future__ import annotations

import copy
import inspect
import json
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from src.api.dependencies import get_db
from src.api.main import app, create_app
from src.api.schemas import MapaGeoJSONRespostaSchema, MapaResumoRespostaSchema
from src.transform.geo_enrichment import GeoEnricher
from src.transform.gold_views import criar_view_eventos_acessiveis


@pytest.fixture(autouse=True)
def _limpar_overrides_api(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Isola dependency_overrides e variáveis de ambiente entre testes."""
    for env_var in (
        "MONITOR_SETTINGS_PATH",
        "MONITOR_API_HOST",
        "MONITOR_API_PORT",
        "MONITOR_CORS_ORIGINS",
    ):
        monkeypatch.delenv(env_var, raising=False)

    app.dependency_overrides.clear()
    try:
        yield
    finally:
        app.dependency_overrides.clear()


def _escrever_settings_api(
    settings_path: Path,
    duckdb_path: Path,
    geojson_path: Path,
) -> Path:
    cfg = {
        "projeto": {
            "nome": "monitor-dados-publicos-test",
            "ambiente": "test",
            "timezone": "America/Sao_Paulo",
        },
        "paths": {
            "duckdb_path": str(duckdb_path),
            "mapa_geojson_path": str(geojson_path),
        },
        "api": {
            "titulo": "Monitor API Mapa Teste",
            "versao": "0.2.0-test",
            "descricao": "Instância isolada para testes da Issue #9.",
            "host": "127.0.0.1",
            "port": 8080,
            "cors_origins": ["http://localhost:5173"],
        },
    }
    settings_path.write_text(
        yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return settings_path


def _escrever_geojson_teste(geojson_path: Path) -> Path:
    """Grava GeoJSON sintético com métricas obsoletas para provar mesclagem ao vivo."""
    payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {
                    "codigo_ibge": "31",
                    "nome": "Minas Gerais",
                    "sigla_uf": "MG",
                    "atos_diretos": 777,
                    "total_alertas": 888,
                    "total_ocorrencias": 999,
                    "marcador_estatico": "original-mg",
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-46.0, -20.0], [-42.0, -20.0], [-42.0, -16.0], [-46.0, -20.0]]
                    ],
                },
            },
            {
                "type": "Feature",
                "properties": {
                    "codarea": "35",
                    "atos_diretos": 55,
                    "total_ocorrencias": 66,
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-50.0, -24.0], [-46.0, -24.0], [-46.0, -21.0], [-50.0, -24.0]]
                    ],
                },
            },
            {
                "type": "Feature",
                "properties": {
                    "codigo_ibge": "3170206",
                    "nome": "Uberlândia",
                    "sigla_uf": "MG",
                    "total_ocorrencias": 123,
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-48.5, -19.1], [-48.0, -19.1], [-48.0, -18.7], [-48.5, -19.1]]
                    ],
                },
            },
            {
                "type": "Feature",
                "properties": {
                    "codigo_ibge": "99",
                    "nome": "Território Sem Registro Gold",
                    "total_ocorrencias": 42,
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [[-55.0, -10.0], [-54.0, -10.0], [-54.0, -9.0], [-55.0, -10.0]]
                    ],
                },
            },
        ],
    }
    geojson_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return geojson_path


def _criar_duckdb_geoespacial(tmp_path: Path, nome: str = "gold_mapa.duckdb") -> Path:
    """Cria DuckDB Gold isolado com `vw_eventos_acessiveis` e `vw_resumo_regional`.

    Cenário coberto:
    - Localidades: BR, MG (31), SP (35), RJ (33 - sem ocorrências), Uberlândia (3170206).
    - ATO direto em MG (31): tema `economia`, severidade `MEDIA`.
    - ATO federal (BR) mencionando Minas Gerais (31): tema `saude`, categoria `saude_educacao`,
      severidade `CRITICA` (2 alertas).
    - VOTACAO direta em MG (31): tema `saude`, severidade `ALTA` (1 alerta).
    - VOTACAO federal (BR) mencionando São Paulo (35): tema `saude`, severidade `CRITICA` (1 alerta).
    - ATO municipal direto em Uberlândia (3170206): tema `economia`, severidade `ALTA` (1 alerta).
    """
    db_path = tmp_path / nome
    silver_dir = tmp_path / "silver_aux"
    gold_dir = tmp_path / "gold_aux"
    bronze_ibge_dir = tmp_path / "bronze_ibge_aux"

    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)

        con.executemany(
            """
            INSERT INTO dim_localidade (
                codigo_ibge, nome, sigla_uf, nivel_geografico, latitude, longitude, area_km2
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                ("BR", "Brasil", "BR", "País", -15.79, -47.88, 8510417.7),
                ("31", "Minas Gerais", "MG", "Unidade da Federação", -18.45, -44.67, 586513.9),
                ("35", "São Paulo", "SP", "Unidade da Federação", -22.26, -48.73, 248219.5),
                ("33", "Rio de Janeiro", "RJ", "Unidade da Federação", -22.90, -43.17, 43750.4),
                ("3170206", "Uberlândia", "MG", "Município", -18.91, -48.27, 4115.2),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem, atualizado_em
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TIMESTAMP '2026-12-06 12:00:00')
            """,
            [
                (
                    "ALMG:1",
                    "1",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "ALMG",
                    "PL",
                    "10",
                    2026,
                    "2026-12-01",
                    "Regras de orçamento estadual e tributos.",
                    "Em tramitação",
                    "https://almg.example/1",
                ),
                (
                    "CAMARA:2",
                    "2",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "20",
                    2026,
                    "2026-12-02",
                    "Amplia repasse ao SUS em Minas Gerais.",
                    "Pronta para pauta",
                    "https://camara.example/2",
                ),
                (
                    "ALMG:3",
                    "3",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "ALMG",
                    "PL",
                    "30",
                    2026,
                    "2026-12-03",
                    "Programa estadual de saúde básica.",
                    "Aprovado",
                    "https://almg.example/3",
                ),
                (
                    "CAMARA:4",
                    "4",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "Câmara dos Deputados",
                    "PL",
                    "40",
                    2026,
                    "2026-12-04",
                    "Financiamento hospitalar federal.",
                    "Em votação",
                    "https://camara.example/4",
                ),
                (
                    "QD:5",
                    "5",
                    "3170206",
                    "MUNICIPAL",
                    "QUERIDO_DIARIO",
                    "Diário Oficial",
                    "DIARIO",
                    "6801",
                    2026,
                    "2026-12-05",
                    "Licitação de orçamento municipal.",
                    "Publicado",
                    "https://qd.example/5",
                ),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_votacao (
                votacao_id, ato_id, codigo_ibge, esfera, fonte, orgao,
                data_votacao, descricao, aprovacao, resultado,
                votos_sim, votos_nao, votos_outros, url_origem, atualizado_em
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TIMESTAMP '2026-12-06 13:00:00')
            """,
            [
                (
                    "ALMG:VOT-3",
                    "ALMG:3",
                    "31",
                    "ESTADUAL",
                    "ALMG",
                    "PLEN",
                    "2026-12-03",
                    "Votação em 1º turno sobre saúde básica estadual.",
                    1,
                    "APROVADO",
                    52,
                    10,
                    1,
                    "https://almg.example/vot/3",
                ),
                (
                    "CAMARA:VOT-4",
                    "CAMARA:4",
                    "BR",
                    "FEDERAL",
                    "CAMARA",
                    "PLEN",
                    "2026-12-04",
                    "Aprovado parecer favorável apresentado por deputado (PT-SP) para São Paulo.",
                    1,
                    "APROVADO",
                    310,
                    45,
                    2,
                    "https://camara.example/vot/4",
                ),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_ato_tema (
                ato_id, tema_codigo, tema_nome, tema_slug, origem, relevancia
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                ("ALMG:1", "40", "Economia", "economia", "OFICIAL", 1),
                ("CAMARA:2", "56", "Saúde", "saude", "OFICIAL", 1),
                ("ALMG:3", "56", "Saúde", "saude", "OFICIAL", 1),
                ("CAMARA:4", "56", "Saúde", "saude", "OFICIAL", 1),
                ("QD:5", "40", "Economia", "economia", "KEYWORD_ENGINE", 1),
            ],
        )

        con.executemany(
            """
            INSERT INTO fato_alerta (
                alerta_id, ato_id, votacao_id, codigo_ibge,
                palavra_chave, categoria, severidade, trecho, criado_em, enviado
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, TIMESTAMP '2026-12-06 13:10:00', FALSE)
            """,
            [
                (
                    "ALT-1",
                    "ALMG:1",
                    None,
                    "31",
                    "orçamento",
                    "orcamento_fiscal",
                    "MEDIA",
                    "Regras de orçamento estadual.",
                ),
                (
                    "ALT-2A",
                    "CAMARA:2",
                    None,
                    "BR",
                    "sus",
                    "saude_educacao",
                    "CRITICA",
                    "Amplia repasse ao SUS em Minas Gerais.",
                ),
                (
                    "ALT-2B",
                    "CAMARA:2",
                    None,
                    "BR",
                    "minas gerais",
                    "regional_mg",
                    "ALTA",
                    "Repasse ao SUS em Minas Gerais.",
                ),
                (
                    "ALT-3",
                    "ALMG:3",
                    "ALMG:VOT-3",
                    "31",
                    "saúde",
                    "saude_educacao",
                    "ALTA",
                    "Votação sobre saúde básica estadual.",
                ),
                (
                    "ALT-4",
                    "CAMARA:4",
                    "CAMARA:VOT-4",
                    "BR",
                    "hospitalar",
                    "saude_educacao",
                    "CRITICA",
                    "Financiamento hospitalar federal (PT-SP).",
                ),
                (
                    "ALT-5",
                    "QD:5",
                    None,
                    "3170206",
                    "licitação",
                    "orcamento_fiscal",
                    "ALTA",
                    "Licitação de orçamento municipal.",
                ),
            ],
        )

        enricher = GeoEnricher(
            bronze_ibge_dir=bronze_ibge_dir,
            silver_dir=silver_dir,
            gold_dir=gold_dir,
            gold_db_path=db_path,
        )
        enricher.construir_mencoes_geograficas(con)

    return db_path


def _override_db_readonly(db_path: Path):
    def _dep() -> Iterator[duckdb.DuckDBPyConnection]:
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            yield con
        finally:
            con.close()

    return _dep


def _por_codigo_ibge(features: list[dict[str, object]]) -> dict[str, dict[str, object]]:
    mapa: dict[str, dict[str, object]] = {}
    for feat in features:
        props = feat["properties"]
        assert isinstance(props, dict)
        cod = str(props.get("codigo_ibge") or props.get("codarea") or "")
        mapa[cod] = props
    return mapa


@pytest.mark.unit
def test_mapa_geojson_enriquece_ao_vivo_sem_reler_disco_e_sem_mutar_app_state(
    tmp_path: Path,
) -> None:
    db_path = _criar_duckdb_geoespacial(tmp_path)
    geojson_path = _escrever_geojson_teste(tmp_path / "mapa_regionalizado.geojson")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=geojson_path,
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        assert isinstance(test_app.state.mapa_geojson, dict)
        snapshot_original = copy.deepcopy(test_app.state.mapa_geojson)

        # Remove o arquivo em disco após o lifespan para provar que não há releitura por requisição
        geojson_path.unlink()
        assert not geojson_path.exists()

        resp = client.get("/api/v1/mapa/geojson")
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("application/json")

        payload = MapaGeoJSONRespostaSchema.model_validate(resp.json())
        assert payload.type == "FeatureCollection"
        assert payload.total_feicoes == 4
        assert len(payload.features) == 4

        props_por_cod = _por_codigo_ibge(payload.features)

        # MG (31): ALMG:1 + ALMG:3 diretos (2), CAMARA:2 mencionado (1), ALMG:VOT-3 direta (1)
        mg = props_por_cod["31"]
        assert mg["nome"] == "Minas Gerais"
        assert mg["marcador_estatico"] == "original-mg"
        assert mg["atos_diretos"] == 2
        assert mg["atos_mencionados"] == 1
        assert mg["votacoes_diretas"] == 1
        assert mg["votacoes_mencionadas"] == 0
        assert mg["total_alertas"] == 2
        assert mg["total_ocorrencias"] == 4

        # SP (35): extraído via fallback `codarea` e enriquecido com nome da vw_resumo_regional
        sp = props_por_cod["35"]
        assert sp["codigo_ibge"] == "35"
        assert sp["nome"] == "São Paulo"
        assert sp["sigla_uf"] == "SP"
        assert sp["atos_diretos"] == 0
        assert sp["votacoes_mencionadas"] == 1
        assert sp["total_ocorrencias"] == 1

        # Uberlândia (3170206): QD:5 direto
        udi = props_por_cod["3170206"]
        assert udi["atos_diretos"] == 1
        assert udi["total_alertas"] == 1
        assert udi["total_ocorrencias"] == 1

        # Feição sem registro na Gold (99): métricas obsoletas zeradas, metadados preservados
        sem_dados = props_por_cod["99"]
        assert sem_dados["nome"] == "Território Sem Registro Gold"
        assert sem_dados["atos_diretos"] == 0
        assert sem_dados["total_ocorrencias"] == 0

        # Garantia estrita de imutabilidade do cache compartilhado em app.state
        assert test_app.state.mapa_geojson == snapshot_original


@pytest.mark.unit
def test_mapa_geojson_filtros_topico_e_severidade_diferenciam_direto_e_mencao(
    tmp_path: Path,
) -> None:
    db_path = _criar_duckdb_geoespacial(tmp_path)
    geojson_path = _escrever_geojson_teste(tmp_path / "mapa_regionalizado.geojson")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=geojson_path,
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        snapshot_original = copy.deepcopy(test_app.state.mapa_geojson)

        # 1. Filtro por tópico `saude` (com acento e maiúscula para validar normalização)
        resp_saude = client.get("/api/v1/mapa/geojson", params={"topico": "  Saúde  "})
        assert resp_saude.status_code == 200
        dados_saude = MapaGeoJSONRespostaSchema.model_validate(resp_saude.json())
        props_saude = _por_codigo_ibge(dados_saude.features)

        # MG (31): CAMARA:2 (ATO mencionado, CRITICA, 2 alertas) + ALMG:VOT-3 (VOTACAO direta, ALTA, 1 alerta)
        mg_saude = props_saude["31"]
        assert mg_saude["atos_diretos"] == 0
        assert mg_saude["atos_mencionados"] == 1
        assert mg_saude["votacoes_diretas"] == 1
        assert mg_saude["votacoes_mencionadas"] == 0
        assert mg_saude["total_ocorrencias"] == 2
        assert mg_saude["total_alertas"] == 3
        assert mg_saude["alertas_criticos"] == 1
        assert mg_saude["severidade_maxima"] == "CRITICA"

        # SP (35): CAMARA:VOT-4 (VOTACAO mencionada, CRITICA, 1 alerta)
        sp_saude = props_saude["35"]
        assert sp_saude["nome"] == "São Paulo"
        assert sp_saude["sigla_uf"] == "SP"
        assert sp_saude["atos_diretos"] == 0
        assert sp_saude["atos_mencionados"] == 0
        assert sp_saude["votacoes_diretas"] == 0
        assert sp_saude["votacoes_mencionadas"] == 1
        assert sp_saude["total_ocorrencias"] == 1
        assert sp_saude["total_alertas"] == 1
        assert sp_saude["alertas_criticos"] == 1
        assert sp_saude["severidade_maxima"] == "CRITICA"

        # Uberlândia (3170206): só tem evento de `economia`, deve zerar em `saude`
        udi_saude = props_saude["3170206"]
        assert udi_saude["atos_diretos"] == 0
        assert udi_saude["total_ocorrencias"] == 0
        assert udi_saude["total_alertas"] == 0
        assert udi_saude["severidade_maxima"] is None

        # 2. Filtro por categoria de alerta (`saude_educacao`)
        resp_cat = client.get("/api/v1/mapa/geojson", params={"topico": "saude_educacao"})
        assert resp_cat.status_code == 200
        props_cat = _por_codigo_ibge(resp_cat.json()["features"])
        assert props_cat["31"]["total_ocorrencias"] == 2
        assert props_cat["35"]["total_ocorrencias"] == 1

        # 3. Filtro apenas por severidade (`ALTA`)
        resp_alta = client.get("/api/v1/mapa/geojson", params={"severidade": "ALTA"})
        assert resp_alta.status_code == 200
        props_alta = _por_codigo_ibge(resp_alta.json()["features"])
        # MG: ALMG:VOT-3 (direta, ALTA)
        assert props_alta["31"]["votacoes_diretas"] == 1
        assert props_alta["31"]["atos_diretos"] == 0
        assert props_alta["31"]["atos_mencionados"] == 0
        assert props_alta["31"]["severidade_maxima"] == "ALTA"
        # Uberlândia: QD:5 (ATO direto, ALTA)
        assert props_alta["3170206"]["atos_diretos"] == 1
        assert props_alta["3170206"]["total_ocorrencias"] == 1
        assert props_alta["3170206"]["severidade_maxima"] == "ALTA"
        # SP: não possui evento ALTA (só CRITICA)
        assert props_alta["35"]["total_ocorrencias"] == 0
        assert props_alta["35"]["severidade_maxima"] is None

        # 4. Filtro combinado (`topico=saude&severidade=CRITICA`)
        resp_comb = client.get(
            "/api/v1/mapa/geojson",
            params={"topico": "saude", "severidade": "CRITICA"},
        )
        assert resp_comb.status_code == 200
        props_comb = _por_codigo_ibge(resp_comb.json()["features"])
        assert props_comb["31"]["atos_mencionados"] == 1
        assert props_comb["31"]["votacoes_diretas"] == 0
        assert props_comb["31"]["total_ocorrencias"] == 1
        assert props_comb["35"]["votacoes_mencionadas"] == 1
        assert props_comb["35"]["total_ocorrencias"] == 1
        assert props_comb["3170206"]["total_ocorrencias"] == 0

        # 5. Tópico inexistente -> 200 com todas as feições zeradas
        resp_vazio = client.get("/api/v1/mapa/geojson", params={"topico": "topico-inexistente"})
        assert resp_vazio.status_code == 200
        dados_vazio = MapaGeoJSONRespostaSchema.model_validate(resp_vazio.json())
        assert dados_vazio.total_feicoes == 4
        assert all(
            f["properties"]["total_ocorrencias"] == 0  # type: ignore[index]
            and f["properties"]["severidade_maxima"] is None  # type: ignore[index]
            for f in dados_vazio.features
        )

        # 6. Severidade inválida -> 422 Unprocessable Entity
        resp_422 = client.get("/api/v1/mapa/geojson", params={"severidade": "INVALIDA"})
        assert resp_422.status_code == 422

        # Cache em app.state permanece rigorosamente intacto após todas as consultas filtradas
        assert test_app.state.mapa_geojson == snapshot_original


@pytest.mark.unit
def test_mapa_geojson_fallback_sem_arquivo_retorna_feature_collection_vazia(
    tmp_path: Path,
) -> None:
    db_path = _criar_duckdb_geoespacial(tmp_path)
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=tmp_path / "arquivo_inexistente.geojson",
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        assert test_app.state.mapa_geojson is None

        resp_sem_filtro = client.get("/api/v1/mapa/geojson")
        resp_com_filtro = client.get(
            "/api/v1/mapa/geojson",
            params={"topico": "saude", "severidade": "CRITICA"},
        )

    for resp in (resp_sem_filtro, resp_com_filtro):
        assert resp.status_code == 200
        payload = MapaGeoJSONRespostaSchema.model_validate(resp.json())
        assert payload.type == "FeatureCollection"
        assert payload.features == []
        assert payload.total_feicoes == 0


@pytest.mark.unit
def test_regioes_resumo_retorna_vw_resumo_regional_kpis_e_filtros_normalizados(
    tmp_path: Path,
) -> None:
    db_path = _criar_duckdb_geoespacial(tmp_path)
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=tmp_path / "sem_mapa.geojson",
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        # 1. Consulta completa
        resp = client.get("/api/v1/regioes/resumo")
        assert resp.status_code == 200
        payload = MapaResumoRespostaSchema.model_validate(resp.json())

        assert payload.total_localidades == 5
        assert len(payload.regioes) == 5

        # Ordenação decrescente por total_ocorrencias
        ocorrencias = [r.total_ocorrencias for r in payload.regioes]
        assert ocorrencias == sorted(ocorrencias, reverse=True)
        assert payload.regioes[0].codigo_ibge == "31"  # MG (4 ocorrências)
        assert payload.regioes[-1].codigo_ibge == "33"  # RJ (0 ocorrências)

        # KPIs consolidados batem exatamente com a soma das regiões
        assert payload.kpis.total_atos_diretos == sum(r.atos_diretos for r in payload.regioes)
        assert payload.kpis.total_atos_mencionados == sum(
            r.atos_mencionados for r in payload.regioes
        )
        assert payload.kpis.total_votacoes_diretas == sum(
            r.votacoes_diretas for r in payload.regioes
        )
        assert payload.kpis.total_votacoes_mencionadas == sum(
            r.votacoes_mencionadas for r in payload.regioes
        )
        assert payload.kpis.total_alertas == sum(r.total_alertas for r in payload.regioes)
        assert payload.kpis.total_ocorrencias == sum(r.total_ocorrencias for r in payload.regioes)
        assert payload.kpis.localidades_com_ocorrencias == 4

        # 2. Normalização do filtro `uf` (.strip().upper())
        resp_uf = client.get("/api/v1/regioes/resumo", params={"uf": "  mg  "})
        assert resp_uf.status_code == 200
        payload_uf = MapaResumoRespostaSchema.model_validate(resp_uf.json())
        assert payload_uf.total_localidades == 2
        assert {r.codigo_ibge for r in payload_uf.regioes} == {"31", "3170206"}
        assert payload_uf.kpis.total_ocorrencias == 5

        # 3. `uf` composto apenas de espaços é tratado como None (sem filtrar)
        resp_uf_vazio = client.get(
            "/api/v1/regioes/resumo",
            params={"uf": "   ", "nivel_geografico": "  "},
        )
        assert resp_uf_vazio.status_code == 200
        payload_uf_vazio = MapaResumoRespostaSchema.model_validate(resp_uf_vazio.json())
        assert payload_uf_vazio.total_localidades == 5

        # 4. Filtro por nível geográfico (case-insensitive)
        resp_mun = client.get(
            "/api/v1/regioes/resumo",
            params={"nivel_geografico": "município"},
        )
        assert resp_mun.status_code == 200
        payload_mun = MapaResumoRespostaSchema.model_validate(resp_mun.json())
        assert payload_mun.total_localidades == 1
        assert payload_mun.regioes[0].codigo_ibge == "3170206"

        # 5. Filtro `somente_com_ocorrencias=true` exclui RJ (0 ocorrências)
        resp_ativas = client.get(
            "/api/v1/regioes/resumo",
            params={"somente_com_ocorrencias": "true"},
        )
        assert resp_ativas.status_code == 200
        payload_ativas = MapaResumoRespostaSchema.model_validate(resp_ativas.json())
        assert payload_ativas.total_localidades == 4
        assert all(r.total_ocorrencias > 0 for r in payload_ativas.regioes)
        assert payload_ativas.kpis.localidades_com_ocorrencias == 4


@pytest.mark.unit
def test_endpoints_mapa_retornam_503_quando_views_gold_ausentes(tmp_path: Path) -> None:
    db_cru = tmp_path / "cru.duckdb"
    duckdb.connect(str(db_cru)).close()

    geojson_path = _escrever_geojson_teste(tmp_path / "mapa.geojson")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_cru,
        geojson_path=geojson_path,
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        resp_resumo = client.get("/api/v1/regioes/resumo")
        resp_mapa_sem_filtro = client.get("/api/v1/mapa/geojson")
        resp_mapa_com_filtro = client.get("/api/v1/mapa/geojson", params={"topico": "saude"})

    assert resp_resumo.status_code == 503
    assert resp_mapa_sem_filtro.status_code == 503
    assert resp_mapa_com_filtro.status_code == 503


def _coletar_api_routes(
    routes: list[object],
    prefix: str = "",
) -> list[tuple[str, APIRoute]]:
    """Coleta recursivamente todas as APIRoute (compatível com FastAPI clássico e _IncludedRouter)."""
    coletadas: list[tuple[str, APIRoute]] = []
    for rota in routes:
        if isinstance(rota, APIRoute):
            coletadas.append((f"{prefix}{rota.path}", rota))
        elif hasattr(rota, "original_router") and hasattr(rota, "include_context"):
            sub_prefix = str(getattr(rota.include_context, "prefix", "") or "")
            sub_routes = list(getattr(rota.original_router, "routes", []))
            coletadas.extend(_coletar_api_routes(sub_routes, prefix=f"{prefix}{sub_prefix}"))
    return coletadas


@pytest.mark.unit
def test_rotas_app_sao_sincronas_openapi_e_integracao_dependency_overrides(
    populated_gold_env: dict[str, Path],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gold_db = populated_gold_env["gold_db"]
    geojson_path = populated_gold_env["geojson"]

    # Garante vw_eventos_acessiveis na cópia isolada do ambiente Gold
    with duckdb.connect(str(gold_db)) as con:
        criar_view_eventos_acessiveis(con)

    settings_path = _escrever_settings_api(
        tmp_path / "settings_override.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=geojson_path,
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(gold_db)

    with TestClient(app) as client:
        resp_resumo = client.get("/api/v1/regioes/resumo")
        resp_mapa = client.get("/api/v1/mapa/geojson")
        resp_openapi = client.get("/openapi.json")

    assert resp_resumo.status_code == 200
    resumo = MapaResumoRespostaSchema.model_validate(resp_resumo.json())
    assert resumo.total_localidades >= 1
    assert resumo.kpis.total_ocorrencias >= 1

    assert resp_mapa.status_code == 200
    mapa = MapaGeoJSONRespostaSchema.model_validate(resp_mapa.json())
    assert mapa.type == "FeatureCollection"
    assert mapa.total_feicoes >= 1

    # Valida OpenAPI sob a tag "Mapa"
    assert resp_openapi.status_code == 200
    spec = resp_openapi.json()
    assert "/api/v1/mapa/geojson" in spec["paths"]
    assert "/api/v1/regioes/resumo" in spec["paths"]
    assert "Mapa" in spec["paths"]["/api/v1/mapa/geojson"]["get"]["tags"]
    assert "Mapa" in spec["paths"]["/api/v1/regioes/resumo"]["get"]["tags"]

    # Valida que todas as rotas da aplicação (/health e /api/*) são estritamente síncronas (`def`)
    rotas_app = [
        (full_path, rota)
        for full_path, rota in _coletar_api_routes(list(app.routes))
        if full_path == "/health" or full_path.startswith("/api/")
    ]
    caminhos = {full_path for full_path, _ in rotas_app}
    assert {"/health", "/api/v1/mapa/geojson", "/api/v1/regioes/resumo"}.issubset(caminhos)
    for full_path, rota in rotas_app:
        assert not inspect.iscoroutinefunction(rota.endpoint), (
            f"Rota '{full_path}' deve ser síncrona (def) para não bloquear o event loop no DuckDB."
        )
