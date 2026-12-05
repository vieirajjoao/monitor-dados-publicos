"""Dashboard interativo com mapa regionalizado, alertas e votações (Camada Gold).

Lê diretamente o banco analítico DuckDB (data/gold/monitor.duckdb) e as malhas
GeoJSON (data/gold/mapa_regionalizado.geojson), gera um arquivo HTML interativo
com Leaflet.js (data/gold/dashboard.html) e opcionalmente sobe um servidor HTTP
na porta 8080 para visualização imediata via Google Cloud Shell Web Preview.
"""

from __future__ import annotations

import argparse
import functools
import json
import logging
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import duckdb
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("app.map_dashboard")


def _carregar_settings(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    return yaml.safe_load(path.read_text(encoding="utf-8")) or {}


def _json_para_script(obj: Any) -> str:
    """Serializa JSON de forma segura para embutir em tag <script>."""
    raw = json.dumps(obj, ensure_ascii=False, default=str)
    return raw.replace("</", "<\\/")


def _extrair_dados_gold(
    db_path: Path,
    geojson_path: Path,
    limite_alertas: int = 120,
    limite_votacoes: int = 80,
) -> dict[str, Any]:
    """Consulta KPIs, resumo regional, alertas e votações recentes no DuckDB."""
    with duckdb.connect(str(db_path), read_only=True) as con:
        kpis = {
            "localidades": int(con.execute("SELECT COUNT(*) FROM dim_localidade").fetchone()[0]),
            "atos": int(con.execute("SELECT COUNT(*) FROM fato_ato_legislativo").fetchone()[0]),
            "votacoes": int(con.execute("SELECT COUNT(*) FROM fato_votacao").fetchone()[0]),
            "alertas": int(con.execute("SELECT COUNT(*) FROM fato_alerta").fetchone()[0]),
            "alertas_criticos": int(
                con.execute("SELECT COUNT(*) FROM fato_alerta WHERE severidade = 'CRITICA'").fetchone()[0]
            ),
            "alertas_altos": int(
                con.execute("SELECT COUNT(*) FROM fato_alerta WHERE severidade = 'ALTA'").fetchone()[0]
            ),
        }

        reg_cols = [
            "codigo_ibge",
            "nome",
            "sigla_uf",
            "nivel_geografico",
            "latitude",
            "longitude",
            "area_km2",
            "atos_diretos",
            "atos_mencionados",
            "votacoes_diretas",
            "votacoes_mencionadas",
            "total_alertas",
            "total_ocorrencias",
        ]
        reg_rows = con.execute(
            f"SELECT {', '.join(reg_cols)} FROM vw_resumo_regional ORDER BY total_ocorrencias DESC"
        ).fetchall()
        regioes = [dict(zip(reg_cols, row)) for row in reg_rows]
        regioes_por_codigo = {str(r["codigo_ibge"]): r for r in regioes}

        cat_rows = con.execute(
            """
            SELECT categoria, severidade, COUNT(*) AS total
            FROM fato_alerta
            GROUP BY categoria, severidade
            ORDER BY total DESC
            """
        ).fetchall()
        categorias = [
            {"categoria": r[0], "severidade": r[1], "total": int(r[2])} for r in cat_rows
        ]

        alerta_cols = [
            "alerta_id",
            "ato_id",
            "votacao_id",
            "codigo_ibge",
            "palavra_chave",
            "categoria",
            "severidade",
            "trecho",
            "criado_em",
        ]
        alerta_rows = con.execute(
            f"""
            SELECT {", ".join(alerta_cols)}
            FROM fato_alerta
            ORDER BY
                CASE severidade
                    WHEN 'CRITICA' THEN 1
                    WHEN 'ALTA' THEN 2
                    WHEN 'MEDIA' THEN 3
                    ELSE 4
                END,
                criado_em DESC
            LIMIT ?
            """,
            [limite_alertas],
        ).fetchall()
        alertas = [dict(zip(alerta_cols, row)) for row in alerta_rows]

        vot_cols = [
            "votacao_id",
            "fonte",
            "orgao",
            "data_votacao",
            "resultado",
            "votos_sim",
            "votos_nao",
            "votos_outros",
            "descricao",
            "url_origem",
        ]
        vot_rows = con.execute(
            f"""
            SELECT {", ".join(vot_cols)}
            FROM fato_votacao
            ORDER BY data_votacao DESC NULLS LAST, data_hora_registro DESC NULLS LAST
            LIMIT ?
            """,
            [limite_votacoes],
        ).fetchall()
        votacoes = [dict(zip(vot_cols, row)) for row in vot_rows]

    # Atualiza as propriedades do GeoJSON com as métricas ao vivo da vw_resumo_regional
    if geojson_path.exists():
        geojson_data = json.loads(geojson_path.read_text(encoding="utf-8"))
        for feat in geojson_data.get("features", []):
            props = feat.setdefault("properties", {})
            cod = str(props.get("codigo_ibge") or props.get("codarea") or "")
            if cod in regioes_por_codigo:
                props.update(regioes_por_codigo[cod])
    else:
        logger.warning("GeoJSON não encontrado em %s; mapa exibirá apenas marcadores.", geojson_path)
        geojson_data = {"type": "FeatureCollection", "features": []}

    return {
        "kpis": kpis,
        "regioes": regioes,
        "categorias": categorias,
        "alertas": alertas,
        "votacoes": votacoes,
        "geojson": geojson_data,
    }


def _renderizar_html(titulo: str, centro: tuple[float, float], zoom: int, dados: dict[str, Any]) -> str:
    payload_js = _json_para_script(dados)
    lat, lon = centro

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{titulo}</title>
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
  <style>
    :root {{
      --bg: #0f172a;
      --panel: #1e293b;
      --border: #334155;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --accent: #38bdf8;
      --critica: #ef4444;
      --alta: #f97316;
      --media: #eab308;
      --baixa: #22c55e;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      display: flex;
      flex-direction: column;
      height: 100vh;
    }}
    header {{
      padding: 14px 20px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
    }}
    header h1 {{
      margin: 0;
      font-size: 1.15rem;
      font-weight: 600;
      letter-spacing: 0.2px;
    }}
    .kpis {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
    }}
    .kpi {{
      background: #0f172a;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px 12px;
      min-width: 110px;
    }}
    .kpi .label {{ font-size: 0.72rem; color: var(--muted); text-transform: uppercase; }}
    .kpi .value {{ font-size: 1.15rem; font-weight: 700; margin-top: 2px; }}
    .kpi.critica .value {{ color: var(--critica); }}
    .kpi.alta .value {{ color: var(--alta); }}
    main {{
      flex: 1;
      display: grid;
      grid-template-columns: 1.25fr 1fr;
      min-height: 0;
    }}
    @media (max-width: 960px) {{
      main {{ grid-template-columns: 1fr; grid-template-rows: 50vh 1fr; }}
    }}
    #map {{
      width: 100%;
      height: 100%;
      min-height: 360px;
    }}
    aside {{
      background: var(--panel);
      border-left: 1px solid var(--border);
      display: flex;
      flex-direction: column;
      min-height: 0;
    }}
    .tabs {{
      display: flex;
      border-bottom: 1px solid var(--border);
    }}
    .tab-btn {{
      flex: 1;
      background: transparent;
      color: var(--muted);
      border: none;
      padding: 12px;
      font-size: 0.9rem;
      font-weight: 600;
      cursor: pointer;
      border-bottom: 2px solid transparent;
    }}
    .tab-btn.active {{
      color: var(--accent);
      border-bottom-color: var(--accent);
      background: rgba(56, 189, 248, 0.08);
    }}
    .filters {{
      padding: 10px 14px;
      display: flex;
      gap: 8px;
      border-bottom: 1px solid var(--border);
      background: rgba(15, 23, 42, 0.45);
    }}
    .filters input, .filters select {{
      background: var(--bg);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 7px 10px;
      font-size: 0.85rem;
    }}
    .filters input {{ flex: 1; }}
    .tab-panel {{
      display: none;
      flex: 1;
      overflow-y: auto;
      padding: 12px 14px;
    }}
    .tab-panel.active {{ display: block; }}
    .card {{
      background: var(--bg);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px 12px;
      margin-bottom: 10px;
    }}
    .card-header {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
      margin-bottom: 6px;
      font-size: 0.78rem;
      color: var(--muted);
    }}
    .badge {{
      display: inline-block;
      padding: 2px 7px;
      border-radius: 999px;
      font-size: 0.7rem;
      font-weight: 700;
      color: #fff;
    }}
    .badge.CRITICA {{ background: var(--critica); }}
    .badge.ALTA {{ background: var(--alta); }}
    .badge.MEDIA {{ background: var(--media); color: #0f172a; }}
    .badge.BAIXA {{ background: var(--baixa); color: #0f172a; }}
    .badge.APROVADO {{ background: #16a34a; }}
    .badge.REJEITADO {{ background: #dc2626; }}
    .badge.OUTRO {{ background: #475569; }}
    .trecho {{ font-size: 0.86rem; line-height: 1.4; color: #e2e8f0; }}
    .meta-line {{ margin-top: 6px; font-size: 0.76rem; color: var(--muted); }}
    .cat-row {{ margin-bottom: 10px; }}
    .cat-top {{ display: flex; justify-content: space-between; font-size: 0.84rem; margin-bottom: 4px; }}
    .bar-track {{ background: #0f172a; border-radius: 6px; height: 9px; overflow: hidden; }}
    .bar-fill {{ height: 100%; background: var(--accent); border-radius: 6px; }}
    .leaflet-popup-content {{ color: #0f172a; font-size: 0.85rem; }}
  </style>
</head>
<body>
  <header>
    <h1>{titulo}</h1>
    <div class="kpis" id="kpi-container"></div>
  </header>

  <main>
    <div id="map"></div>
    <aside>
      <div class="tabs">
        <button class="tab-btn active" data-tab="alertas">Alertas</button>
        <button class="tab-btn" data-tab="votacoes">Votações</button>
        <button class="tab-btn" data-tab="categorias">Categorias</button>
      </div>

      <div class="filters" id="alertas-filters">
        <input type="text" id="busca-texto" placeholder="Filtrar por termo, categoria ou trecho..." />
        <select id="filtro-sev">
          <option value="">Todas severidades</option>
          <option value="CRITICA">CRITICA</option>
          <option value="ALTA">ALTA</option>
          <option value="MEDIA">MEDIA</option>
          <option value="BAIXA">BAIXA</option>
        </select>
      </div>

      <div class="tab-panel active" id="tab-alertas"></div>
      <div class="tab-panel" id="tab-votacoes"></div>
      <div class="tab-panel" id="tab-categorias"></div>
    </aside>
  </main>

  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script>
    const DATA = {payload_js};

    // 1. KPIs
    const kpiContainer = document.getElementById("kpi-container");
    const kpiCards = [
      {{ label: "Localidades", value: DATA.kpis.localidades, cls: "" }},
      {{ label: "Atos", value: DATA.kpis.atos.toLocaleString("pt-BR"), cls: "" }},
      {{ label: "Votações", value: DATA.kpis.votacoes.toLocaleString("pt-BR"), cls: "" }},
      {{ label: "Alertas", value: DATA.kpis.alertas.toLocaleString("pt-BR"), cls: "" }},
      {{ label: "Críticos", value: DATA.kpis.alertas_criticos.toLocaleString("pt-BR"), cls: "critica" }},
      {{ label: "Altos", value: DATA.kpis.alertas_altos.toLocaleString("pt-BR"), cls: "alta" }},
    ];
    kpiContainer.innerHTML = kpiCards.map(k => `
      <div class="kpi ${{k.cls}}">
        <div class="label">${{k.label}}</div>
        <div class="value">${{k.value}}</div>
      </div>
    `).join("");

    // 2. Mapa Leaflet
    const map = L.map("map").setView([{lat}, {lon}], {zoom});
    L.tileLayer("https://{{s}}.basemaps.cartocdn.com/dark_all/{{z}}/{{x}}/{{y}}{{r}}.png", {{
      attribution: "&copy; OpenStreetMap &copy; CARTO | Malhas IBGE v3",
      maxZoom: 18,
    }}).addTo(map);

    function corPorOcorrencias(n) {{
      if (n >= 500) return "#ef4444";
      if (n >= 50) return "#f97316";
      if (n >= 5) return "#eab308";
      if (n >= 1) return "#38bdf8";
      return "#334155";
    }}

    function montarPopup(p) {{
      return `
        <strong>${{p.nome || p.codigo_ibge}}</strong> (${{p.sigla_uf || "-"}})<br/>
        <small>IBGE: ${{p.codigo_ibge}} | ${{p.nivel_geografico || ""}}</small><hr/>
        Atos diretos: <b>${{p.atos_diretos || 0}}</b> | Menções: <b>${{p.atos_mencionados || 0}}</b><br/>
        Votações diretas: <b>${{p.votacoes_diretas || 0}}</b> | Menções: <b>${{p.votacoes_mencionadas || 0}}</b><br/>
        Alertas vinculados: <b>${{p.total_alertas || 0}}</b><br/>
        Total ocorrências: <b>${{p.total_ocorrencias || 0}}</b>
      `;
    }}

    const geoLayer = L.geoJSON(DATA.geojson, {{
      style: feature => {{
        const n = (feature.properties && feature.properties.total_ocorrencias) || 0;
        return {{
          color: "#94a3b8",
          weight: 1.5,
          fillColor: corPorOcorrencias(n),
          fillOpacity: 0.45,
        }};
      }},
      onEachFeature: (feature, layer) => {{
        const p = feature.properties || {{}};
        layer.bindTooltip(`${{p.nome || p.codigo_ibge}}: ${{p.total_ocorrencias || 0}} ocorrências`);
        layer.bindPopup(montarPopup(p));
      }},
    }}).addTo(map);

    // Marcadores nos centroides (inclui BR / Brasília para visibilidade dos totais federais)
    DATA.regioes.forEach(r => {{
      if (r.latitude == null || r.longitude == null) return;
      const raio = Math.min(24, Math.max(7, Math.log10((r.total_ocorrencias || 1) + 1) * 7));
      L.circleMarker([r.latitude, r.longitude], {{
        radius: raio,
        color: "#f8fafc",
        weight: 1.2,
        fillColor: corPorOcorrencias(r.total_ocorrencias || 0),
        fillOpacity: 0.85,
      }})
        .bindTooltip(`${{r.nome}} (${{r.sigla_uf || r.codigo_ibge}}): ${{r.total_ocorrencias}} ocorrências | ${{r.total_alertas}} alertas`)
        .bindPopup(montarPopup(r))
        .addTo(map);
    }});

    if (geoLayer.getBounds && geoLayer.getBounds().isValid()) {{
      map.fitBounds(geoLayer.getBounds().pad(0.25));
    }}

    // 3. Abas
    document.querySelectorAll(".tab-btn").forEach(btn => {{
      btn.addEventListener("click", () => {{
        document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
        document.querySelectorAll(".tab-panel").forEach(p => p.classList.remove("active"));
        btn.classList.add("active");
        const alvo = btn.dataset.tab;
        document.getElementById("tab-" + alvo).classList.add("active");
        document.getElementById("alertas-filters").style.display = alvo === "alertas" ? "flex" : "none";
      }});
    }});

    // 4. Renderização de Alertas com filtro
    function renderAlertas() {{
      const q = document.getElementById("busca-texto").value.trim().toLowerCase();
      const sev = document.getElementById("filtro-sev").value;
      const filtrados = DATA.alertas.filter(a => {{
        if (sev && a.severidade !== sev) return false;
        if (!q) return true;
        return (
          (a.palavra_chave || "").toLowerCase().includes(q) ||
          (a.categoria || "").toLowerCase().includes(q) ||
          (a.trecho || "").toLowerCase().includes(q)
        );
      }});

      const container = document.getElementById("tab-alertas");
      if (!filtrados.length) {{
        container.innerHTML = "<p style='color:#94a3b8'>Nenhum alerta encontrado para o filtro atual.</p>";
        return;
      }}
      container.innerHTML = filtrados.map(a => `
        <div class="card">
          <div class="card-header">
            <span class="badge ${{a.severidade}}">${{a.severidade}}</span>
            <span>${{a.categoria}} | termo: <b>${{a.palavra_chave}}</b></span>
          </div>
          <div class="trecho">${{a.trecho}}</div>
          <div class="meta-line">Ref: ${{a.votacao_id || a.ato_id || "-"}} | IBGE: ${{a.codigo_ibge}}</div>
        </div>
      `).join("");
    }}

    document.getElementById("busca-texto").addEventListener("input", renderAlertas);
    document.getElementById("filtro-sev").addEventListener("change", renderAlertas);
    renderAlertas();

    // 5. Renderização de Votações
    const votContainer = document.getElementById("tab-votacoes");
    votContainer.innerHTML = DATA.votacoes.map(v => {{
      const badgeCls = (v.resultado === "APROVADO" || v.resultado === "REJEITADO") ? v.resultado : "OUTRO";
      const placar = (v.votos_sim != null || v.votos_nao != null)
        ? ` | Sim: ${{v.votos_sim ?? 0}} / Não: ${{v.votos_nao ?? 0}}`
        : "";
      return `
        <div class="card">
          <div class="card-header">
            <span class="badge ${{badgeCls}}">${{v.resultado || "INDETERMINADO"}}</span>
            <span>${{v.fonte}} / ${{v.orgao || "-"}} | ${{v.data_votacao || "-"}}</span>
          </div>
          <div class="trecho">${{v.descricao || "(sem descrição)"}}</div>
          <div class="meta-line">ID: ${{v.votacao_id}}${{placar}}</div>
        </div>
      `;
    }}).join("");

    // 6. Renderização de Categorias
    const catContainer = document.getElementById("tab-categorias");
    const maxCat = Math.max(1, ...DATA.categorias.map(c => c.total));
    catContainer.innerHTML = DATA.categorias.map(c => `
      <div class="cat-row">
        <div class="cat-top">
          <span><span class="badge ${{c.severidade}}">${{c.severidade}}</span> ${{c.categoria}}</span>
          <b>${{c.total.toLocaleString("pt-BR")}}</b>
        </div>
        <div class="bar-track">
          <div class="bar-fill" style="width:${{Math.round((c.total / maxCat) * 100)}}%"></div>
        </div>
      </div>
    `).join("");
  </script>
</body>
</html>
"""


def gerar_dashboard(
    settings_path: Path | str = Path("config/settings.yaml"),
    output_path: Path | str = Path("data/gold/dashboard.html"),
) -> Path:
    """Gera o arquivo HTML interativo a partir da camada Gold."""
    settings = _carregar_settings(Path(settings_path))
    paths_cfg = settings.get("paths") or {}
    dash_cfg = settings.get("dashboard") or {}

    db_path = Path(paths_cfg.get("duckdb_path", "data/gold/monitor.duckdb"))
    geojson_path = Path(paths_cfg.get("mapa_geojson_path", "data/gold/mapa_regionalizado.geojson"))
    out_path = Path(output_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    titulo = str(dash_cfg.get("titulo", "Monitor de Dados Públicos Brasileiros"))
    centro_cfg = dash_cfg.get("centro_inicial") or {}
    centro = (
        float(centro_cfg.get("latitude", -18.9186)),
        float(centro_cfg.get("longitude", -48.2772)),
    )
    zoom = int(dash_cfg.get("zoom_inicial", 6))

    dados = _extrair_dados_gold(db_path=db_path, geojson_path=geojson_path)
    html = _renderizar_html(titulo=titulo, centro=centro, zoom=zoom, dados=dados)
    out_path.write_text(html, encoding="utf-8")

    logger.info(
        "Dashboard gerado em %s (localidades=%d, alertas=%d, votacoes=%d)",
        out_path,
        dados["kpis"]["localidades"],
        dados["kpis"]["alertas"],
        dados["kpis"]["votacoes"],
    )
    return out_path


def servir_dashboard(html_path: Path, port: int = 8080) -> None:
    """Sobe servidor HTTP local para abrir via Cloud Shell Web Preview."""
    diretorio = str(html_path.parent.resolve())
    handler = functools.partial(SimpleHTTPRequestHandler, directory=diretorio)
    server = ThreadingHTTPServer(("0.0.0.0", port), handler)
    logger.info(
        "Servidor ativo na porta %d | Abra no Cloud Shell Web Preview: /%s",
        port,
        html_path.name,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Servidor encerrado pelo usuário.")
    finally:
        server.server_close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Gerador e servidor do Mapa Regionalizado (Gold)")
    parser.add_argument("--settings", type=str, default="config/settings.yaml")
    parser.add_argument("--output", type=str, default="data/gold/dashboard.html")
    parser.add_argument("--serve", action="store_true", help="Sobe servidor HTTP após gerar o HTML")
    parser.add_argument("--port", type=int, default=8080, help="Porta do servidor (padrão Cloud Shell: 8080)")
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    html_file = gerar_dashboard(settings_path=args.settings, output_path=args.output)
    if args.serve:
        servir_dashboard(html_file, port=args.port)