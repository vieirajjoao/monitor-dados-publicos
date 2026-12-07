"""Testes offline do núcleo da aplicação FastAPI e endpoint GET /health (Issue #7)."""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterator
from pathlib import Path

import duckdb
import pytest
import yaml
from fastapi.testclient import TestClient

from src.api.dependencies import (
    carregar_app_settings,
    get_db,
)
from src.api.main import app, create_app, health
from src.api.schemas import (
    EventoDetalheSchema,
    EventoResumoSchema,
    HealthResponse,
    MapaGeoJSONRespostaSchema,
    MapaResumoRespostaSchema,
    NotaGlossarioSchema,
    PaginacaoMeta,
    PlacarVotacaoSchema,
    RespostaPaginada,
    ResumoRegionalSchema,
    TopicoContagemSchema,
    TopicosRespostaSchema,
)
from src.transform.gold_views import criar_view_eventos_acessiveis


@pytest.fixture(autouse=True)
def _limpar_estado_api(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Garante limpeza de dependency_overrides e variáveis de ambiente entre testes."""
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
    cors_origins: list[str] | None = None,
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
            "titulo": "Monitor API Teste",
            "versao": "0.2.0-test",
            "descricao": "Instância isolada de testes da API.",
            "host": "127.0.0.1",
            "port": 8080,
            "cors_origins": cors_origins or ["http://localhost:5173", "http://localhost:8080"],
        },
    }
    settings_path.write_text(
        yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return settings_path


def _criar_duckdb_populado(db_path: Path) -> Path:
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)
        con.execute(
            """
            INSERT INTO dim_localidade (
                codigo_ibge, nome, sigla_uf, nivel_geografico, latitude, longitude, area_km2
            ) VALUES ('31', 'Minas Gerais', 'MG', 'Unidade da Federação', -18.45, -44.67, 586513.0)
            """
        )
        con.execute(
            """
            INSERT INTO fato_ato_legislativo (
                ato_id, id_origem, codigo_ibge, esfera, fonte, casa_legislativa,
                tipo_ato, numero, ano, data_publicacao, ementa, situacao, url_origem, atualizado_em
            ) VALUES (
                'CAMARA:1001', '1001', 'BR', 'FEDERAL', 'CAMARA', 'Câmara dos Deputados',
                'PL', '100', 2026, '2026-11-10',
                'Amplia distribuição de medicamentos no SUS.',
                'Em tramitação', 'https://dadosabertos.camara.leg.br/api/v2/proposicoes/1001',
                TIMESTAMP '2026-12-06 14:30:00'
            )
            """
        )
        con.execute(
            """
            INSERT INTO fato_votacao (
                votacao_id, ato_id, codigo_ibge, esfera, fonte, orgao,
                data_votacao, descricao, aprovacao, resultado,
                votos_sim, votos_nao, votos_outros, url_origem, atualizado_em
            ) VALUES (
                'CAMARA:1001-1', 'CAMARA:1001', 'BR', 'FEDERAL', 'CAMARA', 'PLEN',
                '2026-12-05', 'Aprovado em plenário.', 1, 'APROVADO',
                310, 42, 3, 'https://dadosabertos.camara.leg.br/api/v2/votacoes/1001-1',
                TIMESTAMP '2026-12-06 15:45:00'
            )
            """
        )
        con.execute(
            """
            INSERT INTO fato_alerta (
                alerta_id, ato_id, votacao_id, codigo_ibge,
                palavra_chave, categoria, severidade, trecho, criado_em, enviado
            ) VALUES (
                'ALT-1', 'CAMARA:1001', 'CAMARA:1001-1', 'BR',
                'sus', 'saude_educacao', 'ALTA', 'Trecho SUS',
                TIMESTAMP '2026-12-06 15:46:00', FALSE
            )
            """
        )
    return db_path


def _criar_duckdb_vazio_com_schema(db_path: Path) -> Path:
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)
    return db_path


def _override_db_readonly(db_path: Path):
    def _dep() -> Iterator[duckdb.DuckDBPyConnection]:
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            yield con
        finally:
            con.close()

    return _dep


@pytest.mark.unit
def test_health_banco_populado_via_dependency_overrides(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = _criar_duckdb_populado(tmp_path / "populado.duckdb")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "sem_geojson.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        resp = client.get("/health")

    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("application/json")
    payload = HealthResponse.model_validate(resp.json())

    assert payload.status == "ok"
    assert payload.versao == "0.2.0-test"
    assert payload.ambiente == "test"
    assert payload.duckdb_disponivel is True
    assert payload.vw_eventos_acessiveis_disponivel is True
    assert payload.geojson_carregado is False
    assert payload.geojson_feicoes == 0
    assert payload.contagens.localidades == 1
    assert payload.contagens.atos == 1
    assert payload.contagens.votacoes == 1
    assert payload.contagens.alertas == 1
    assert payload.contagens.eventos_acessiveis == 1
    assert payload.ultima_atualizacao is not None
    assert payload.ultima_atualizacao.hour == 15
    assert payload.ultima_atualizacao.minute == 45


@pytest.mark.unit
def test_health_banco_vazio_com_schema(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = _criar_duckdb_vazio_com_schema(tmp_path / "vazio_schema.duckdb")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "inexistente.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        resp = client.get("/health")

    assert resp.status_code == 200
    payload = HealthResponse.model_validate(resp.json())
    assert payload.status == "ok"
    assert payload.duckdb_disponivel is True
    assert payload.vw_eventos_acessiveis_disponivel is True
    assert payload.contagens.localidades == 0
    assert payload.contagens.atos == 0
    assert payload.contagens.votacoes == 0
    assert payload.contagens.alertas == 0
    assert payload.contagens.eventos_acessiveis == 0
    assert payload.ultima_atualizacao is None


@pytest.mark.unit
def test_health_banco_vazio_sem_tabelas_retorna_degraded(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "vazio_cru.duckdb"
    duckdb.connect(str(db_path)).close()

    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=tmp_path / "nao_usado.duckdb",
        geojson_path=tmp_path / "inexistente.geojson",
    )
    monkeypatch.setenv("MONITOR_SETTINGS_PATH", str(settings_path))
    app.dependency_overrides[get_db] = _override_db_readonly(db_path)

    with TestClient(app) as client:
        resp = client.get("/health")

    assert resp.status_code == 200
    payload = HealthResponse.model_validate(resp.json())
    assert payload.status == "degraded"
    assert payload.duckdb_disponivel is True
    assert payload.vw_eventos_acessiveis_disponivel is False
    assert payload.contagens.eventos_acessiveis == 0
    assert payload.ultima_atualizacao is None


@pytest.mark.unit
def test_lifespan_sem_geojson_nao_quebra_startup(tmp_path: Path) -> None:
    db_path = _criar_duckdb_vazio_com_schema(tmp_path / "gold.duckdb")
    geojson_inexistente = tmp_path / "mapa_regionalizado_ausente.geojson"
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=geojson_inexistente,
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        assert test_app.state.mapa_geojson is None
        assert test_app.state.duckdb_path == db_path
        resp = client.get("/health")

    assert resp.status_code == 200
    payload = HealthResponse.model_validate(resp.json())
    assert payload.status == "ok"
    assert payload.geojson_carregado is False
    assert payload.geojson_feicoes == 0


@pytest.mark.unit
def test_lifespan_com_geojson_valido_carrega_em_app_state(tmp_path: Path) -> None:
    db_path = _criar_duckdb_vazio_com_schema(tmp_path / "gold.duckdb")
    geojson_path = tmp_path / "mapa_regionalizado.geojson"
    geojson_path.write_text(
        json.dumps(
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {"codigo_ibge": "31", "sigla_uf": "MG"},
                        "geometry": {
                            "type": "Polygon",
                            "coordinates": [
                                [[-46.0, -20.0], [-42.0, -20.0], [-42.0, -16.0], [-46.0, -20.0]]
                            ],
                        },
                    }
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=geojson_path,
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        assert isinstance(test_app.state.mapa_geojson, dict)
        assert len(test_app.state.mapa_geojson["features"]) == 1
        resp = client.get("/health")

    assert test_app.state.mapa_geojson is None
    assert resp.status_code == 200
    payload = HealthResponse.model_validate(resp.json())
    assert payload.geojson_carregado is True
    assert payload.geojson_feicoes == 1


@pytest.mark.unit
def test_lifespan_com_geojson_corrompido_nao_quebra_startup(tmp_path: Path) -> None:
    db_path = _criar_duckdb_vazio_com_schema(tmp_path / "gold.duckdb")
    geojson_path = tmp_path / "mapa_corrompido.geojson"
    geojson_path.write_text("{json invalido", encoding="utf-8")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=geojson_path,
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        assert test_app.state.mapa_geojson is None
        resp = client.get("/health")

    assert resp.status_code == 200
    payload = HealthResponse.model_validate(resp.json())
    assert payload.status == "ok"
    assert payload.geojson_carregado is False
    assert payload.geojson_feicoes == 0


@pytest.mark.unit
def test_get_db_estritamente_read_only_e_503_quando_banco_ausente(tmp_path: Path) -> None:
    # 1. Banco inexistente -> HTTP 503 sem criar arquivo em disco
    db_ausente = tmp_path / "nao_existe.duckdb"
    settings_ausente = _escrever_settings_api(
        tmp_path / "settings_ausente.yaml",
        duckdb_path=db_ausente,
        geojson_path=tmp_path / "inexistente.geojson",
    )
    app_ausente = create_app(settings_path=settings_ausente)
    with TestClient(app_ausente) as client:
        resp_503 = client.get("/health")

    assert resp_503.status_code == 503
    assert not db_ausente.exists()

    # 2. Banco existente -> conexão entregue por get_db deve bloquear escrita
    db_ok = _criar_duckdb_vazio_com_schema(tmp_path / "readonly.duckdb")
    settings_ok = _escrever_settings_api(
        tmp_path / "settings_ok.yaml",
        duckdb_path=db_ok,
        geojson_path=tmp_path / "inexistente.geojson",
    )
    app_ok = create_app(settings_path=settings_ok)

    class _FakeRequest:
        def __init__(self, target_app: object) -> None:
            self.app = target_app

    with TestClient(app_ok):
        gen = get_db(_FakeRequest(app_ok))  # type: ignore[arg-type]
        con = next(gen)
        try:
            with pytest.raises(duckdb.Error):
                con.execute("CREATE TABLE tentativa_escrita (id INTEGER)")
        finally:
            gen.close()


@pytest.mark.unit
def test_cors_openapi_e_handlers_sincronos(tmp_path: Path) -> None:
    db_path = _criar_duckdb_vazio_com_schema(tmp_path / "gold.duckdb")
    settings_path = _escrever_settings_api(
        tmp_path / "settings.yaml",
        duckdb_path=db_path,
        geojson_path=tmp_path / "inexistente.geojson",
        cors_origins=["http://localhost:5173"],
    )

    test_app = create_app(settings_path=settings_path)
    with TestClient(test_app) as client:
        resp_ok = client.get("/health", headers={"Origin": "http://localhost:5173"})
        resp_bloqueada = client.get(
            "/health",
            headers={"Origin": "https://origem-nao-autorizada.example"},
        )
        resp_openapi = client.get("/openapi.json")

    assert resp_ok.status_code == 200
    assert resp_ok.headers.get("access-control-allow-origin") == "http://localhost:5173"
    assert resp_bloqueada.status_code == 200
    assert "access-control-allow-origin" not in resp_bloqueada.headers

    assert resp_openapi.status_code == 200
    spec = resp_openapi.json()
    assert spec["info"]["title"] == "Monitor API Teste"
    assert spec["info"]["version"] == "0.2.0-test"
    tag_names = [tag["name"] for tag in spec["tags"]]
    assert tag_names == ["Saúde", "Eventos", "Tópicos", "Mapa", "Casas"]

    # Garantia de execução no threadpool (nunca async def para DuckDB)
    assert not inspect.iscoroutinefunction(health)
    assert not inspect.iscoroutinefunction(get_db)


@pytest.mark.unit
def test_schemas_paginacao_limit_offset_e_contratos_issues_8_e_9(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Paginação limit/offset
    meta_inicio = PaginacaoMeta.construir(limit=20, offset=0, total=45)
    assert meta_inicio.limit == 20
    assert meta_inicio.offset == 0
    assert meta_inicio.total == 45
    assert meta_inicio.tem_proxima is True
    assert meta_inicio.tem_anterior is False

    meta_meio = PaginacaoMeta.construir(limit=20, offset=20, total=45)
    assert meta_meio.tem_proxima is True
    assert meta_meio.tem_anterior is True

    meta_fim = PaginacaoMeta.construir(limit=20, offset=40, total=45)
    assert meta_fim.tem_proxima is False
    assert meta_fim.tem_anterior is True

    meta_vazio = PaginacaoMeta.construir(limit=20, offset=0, total=0)
    assert meta_vazio.tem_proxima is False
    assert meta_vazio.tem_anterior is False

    # Contratos de Evento + NotaGlossarioSchema (com explicacao_cidada)
    nota = NotaGlossarioSchema(
        id="requerimento_urgencia",
        termo="Requerimento de Urgência (Art. 155)",
        categoria="RITO",
        resumo_curto="Acelera a tramitação direto para o Plenário.",
        explicacao_cidada="Dispensa etapas nas comissões para votar mais rápido.",
        trecho_detectado="Requerimento de Urgência",
    )
    assert nota.explicacao_cidada is not None

    detalhe = EventoDetalheSchema(
        evento_id="VOT:CAMARA:1001-1",
        tipo_evento="VOTACAO",
        ato_id="CAMARA:1001",
        votacao_id="CAMARA:1001-1",
        esfera="FEDERAL",
        rotulo_oficial="PL 100/2026",
        titulo_amigavel="Mais medicamentos no SUS",
        resumo_cidadao="Amplia remédios distribuídos na rede pública.",
        severidade="ALTA",
        peso_severidade=3,
        total_alertas=1,
        placar=PlacarVotacaoSchema(votos_sim=310, votos_nao=42, votos_outros=3, total_votos=355),
        notas_glossario=[nota],
    )
    pagina = RespostaPaginada[EventoResumoSchema](
        itens=[EventoResumoSchema.model_validate(detalhe.model_dump())],
        paginacao=meta_inicio,
    )
    assert len(pagina.itens) == 1
    assert pagina.itens[0].placar is not None
    assert pagina.itens[0].placar.total_votos == 355

    # Tópicos e Mapa
    topicos = TopicosRespostaSchema(
        total_topicos=1,
        itens=[
            TopicoContagemSchema(
                slug="saude", nome="Saúde", total_eventos=12, total_alertas_criticos=2
            )
        ],
    )
    assert topicos.itens[0].slug == "saude"

    mapa_resumo = MapaResumoRespostaSchema(
        total_localidades=1,
        regioes=[
            ResumoRegionalSchema(
                codigo_ibge="31",
                nome="Minas Gerais",
                sigla_uf="MG",
                total_alertas=5,
                total_ocorrencias=10,
            )
        ],
    )
    assert mapa_resumo.regioes[0].codigo_ibge == "31"

    geojson_resp = MapaGeoJSONRespostaSchema(features=[], total_feicoes=0)
    assert geojson_resp.type == "FeatureCollection"

    # Overrides opcionais de ambiente em carregar_app_settings
    monkeypatch.setenv("MONITOR_API_HOST", "127.0.0.1")
    monkeypatch.setenv("MONITOR_API_PORT", "9090")
    monkeypatch.setenv("MONITOR_CORS_ORIGINS", "http://localhost:3000, http://127.0.0.1:3000")
    cfg = carregar_app_settings(tmp_path / "nao_existe.yaml")
    assert cfg.api.host == "127.0.0.1"
    assert cfg.api.port == 9090
    assert cfg.api.cors_origins == ["http://localhost:3000", "http://127.0.0.1:3000"]
