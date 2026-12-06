(function () {
  "use strict";

  const API_BASE = "/api/v1";
  const DEFAULT_CENTER = [-15.79, -47.88];
  const DEFAULT_ZOOM = 4;

  const SEVERIDADES_VALIDAS = new Set(["CRITICA", "ALTA", "MEDIA", "BAIXA"]);
  const RESULTADOS_VALIDOS = new Set(["APROVADO", "REJEITADO"]);

  const state = {
    topico: "",
    esfera: "",
    uf: "",
    codigo_ibge: "",
    territorioLabel: "",
    severidade: "",
    q: "",
    ordenar_por: "data_desc",
    limit: 20,
    offset: 0,
    total: 0,
    regioes: [],
    regioesPorCodigo: new Map(),
    mapaAjustadoInicialmente: false,
  };

  const controllers = {
    resumo: null,
    geojson: null,
    topicos: null,
    eventos: null,
    detalhe: null,
  };

  let map = null;
  let geoLayer = null;
  let markersLayer = null;
  let searchDebounceTimer = null;
  let ultimoElementoFocado = null;

  // -------------------------------------------------------------------------
  // Utilitários seguros de DOM, formatação e validação
  // -------------------------------------------------------------------------

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) {
      node.className = className;
    }
    if (text !== undefined && text !== null) {
      node.textContent = String(text);
    }
    return node;
  }

  function limparNo(node) {
    if (node) {
      node.replaceChildren();
    }
  }

  function formatarNumero(valor) {
    const num = Number(valor);
    if (!Number.isFinite(num)) {
      return "0";
    }
    return num.toLocaleString("pt-BR");
  }

  function formatarData(valor) {
    if (!valor) {
      return "Data não informada";
    }
    const texto = String(valor).trim();
    const match = /^(\d{4})-(\d{2})-(\d{2})/.exec(texto);
    if (match) {
      return `${match[3]}/${match[2]}/${match[1]}`;
    }
    return texto;
  }

  function classeSeveridade(sev) {
    const norm = typeof sev === "string" ? sev.trim().toUpperCase() : "";
    return SEVERIDADES_VALIDAS.has(norm) ? norm : "SEM_ALERTA";
  }

  function rotuloSeveridade(sev) {
    const cls = classeSeveridade(sev);
    if (cls === "CRITICA") return "Crítica";
    if (cls === "ALTA") return "Alta";
    if (cls === "MEDIA") return "Média";
    if (cls === "BAIXA") return "Baixa";
    return "Informativo";
  }

  function classeResultado(res) {
    const norm = typeof res === "string" ? res.trim().toUpperCase() : "";
    return RESULTADOS_VALIDOS.has(norm) ? norm : "OUTRO";
  }

  function sanitizarUrlExterna(rawUrl) {
    if (typeof rawUrl !== "string") {
      return null;
    }
    const trimmed = rawUrl.trim();
    if (!trimmed) {
      return null;
    }
    try {
      const parsed = new URL(trimmed);
      if (parsed.protocol === "http:" || parsed.protocol === "https:") {
        return parsed.href;
      }
      return null;
    } catch {
      return null;
    }
  }

  function corPorOcorrencias(n) {
    const total = Number(n) || 0;
    if (total >= 100) return "#ef4444";
    if (total >= 20) return "#f97316";
    if (total >= 5) return "#eab308";
    if (total >= 1) return "#38bdf8";
    return "#334155";
  }

  function definirStatusApi(texto, tipo) {
    const pill = document.getElementById("api-status-pill");
    if (!pill) return;
    pill.textContent = texto;
    pill.className = "status-pill" + (tipo ? ` ${tipo}` : "");
  }

  async function fetchJson(url, chaveController) {
    if (controllers[chaveController]) {
      controllers[chaveController].abort();
    }
    const ctrl = new AbortController();
    controllers[chaveController] = ctrl;

    const resp = await fetch(url, {
      method: "GET",
      headers: { Accept: "application/json" },
      signal: ctrl.signal,
    });
    if (!resp.ok) {
      throw new Error(`HTTP ${resp.status} ao consultar ${url}`);
    }
    return resp.json();
  }

  function ehAbortError(err) {
    return err && err.name === "AbortError";
  }

  // -------------------------------------------------------------------------
  // Mapa Leaflet (camada coroplética + marcadores nos centroides)
  // -------------------------------------------------------------------------

  function inicializarMapa() {
    if (typeof L === "undefined") {
      return;
    }
    map = L.map("map", { zoomControl: true }).setView(DEFAULT_CENTER, DEFAULT_ZOOM);
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
      attribution: "&copy; OpenStreetMap contributors | Malhas IBGE",
      maxZoom: 18,
    }).addTo(map);
    markersLayer = L.layerGroup().addTo(map);
  }

  function territorioEstaSelecionado(codigoIbge, siglaUf) {
    const cod = String(codigoIbge || "").trim().toUpperCase();
    const uf = String(siglaUf || "").trim().toUpperCase();
    if (state.codigo_ibge) {
      return cod === state.codigo_ibge;
    }
    if (state.uf) {
      if (state.uf === "BR") {
        return cod === "BR" || uf === "BR";
      }
      return /^\d{2}$/.test(cod) && uf === state.uf;
    }
    return false;
  }

  function criarConteudoPopupMapa(props) {
    const root = el("div");
    const nome = props.nome || props.codigo_ibge || "Localidade";
    const uf = props.sigla_uf ? ` (${props.sigla_uf})` : "";
    root.appendChild(el("div", "popup-title", `${nome}${uf}`));

    const subPartes = [];
    if (props.codigo_ibge) subPartes.push(`IBGE: ${props.codigo_ibge}`);
    if (props.nivel_geografico) subPartes.push(String(props.nivel_geografico));
    root.appendChild(el("div", "popup-sub", subPartes.join(" · ")));

    const grid = el("div", "popup-grid");
    const linhas = [
      ["Atos diretos", formatarNumero(props.atos_diretos || 0)],
      ["Atos mencionados", formatarNumero(props.atos_mencionados || 0)],
      ["Votações diretas", formatarNumero(props.votacoes_diretas || 0)],
      ["Votações mencionadas", formatarNumero(props.votacoes_mencionadas || 0)],
      ["Alertas", formatarNumero(props.total_alertas || 0)],
      ["Total de ocorrências", formatarNumero(props.total_ocorrencias || 0)],
    ];

    if (props.severidade_maxima) {
      linhas.push(["Severidade máxima", rotuloSeveridade(props.severidade_maxima)]);
    }

    for (const [rotulo, valor] of linhas) {
      grid.appendChild(el("span", "", rotulo));
      grid.appendChild(el("span", "popup-metric-val", valor));
    }

    root.appendChild(grid);
    return root;
  }

  function criarTooltipMapa(props) {
    const nome = props.nome || props.codigo_ibge || "Localidade";
    const uf = props.sigla_uf ? ` (${props.sigla_uf})` : "";
    const ocorr = formatarNumero(props.total_ocorrencias || 0);
    const alertas = formatarNumero(props.total_alertas || 0);
    return el("span", "", `${nome}${uf}: ${ocorr} ocorrências · ${alertas} alertas`);
  }

  function garantirOpcaoUf(sigla, rotulo) {
    const selectUf = document.getElementById("filtro-uf");
    if (!selectUf || !sigla) return;
    const existente = Array.from(selectUf.options).find((opt) => opt.value === sigla);
    if (!existente) {
      const opt = document.createElement("option");
      opt.value = sigla;
      opt.textContent = rotulo || sigla;
      selectUf.appendChild(opt);
    }
  }

  function aplicarSelecaoTerritorioDoMapa(props) {
    const codigo = String(props.codigo_ibge || props.codarea || "").trim().toUpperCase();
    const siglaUf = String(props.sigla_uf || "").trim().toUpperCase();
    const nome = String(props.nome || codigo || "Território").trim();
    const selectUf = document.getElementById("filtro-uf");

    if (!codigo && !siglaUf) {
      return;
    }

    // Município (7 dígitos IBGE): filtra por codigo_ibge e exibe o nome do município
    if (/^\d{7}$/.test(codigo)) {
      if (state.codigo_ibge === codigo) {
        state.codigo_ibge = "";
        state.territorioLabel = "";
      } else {
        state.codigo_ibge = codigo;
        state.uf = "";
        state.territorioLabel = siglaUf ? `${nome} (${siglaUf})` : nome;
        if (selectUf) {
          selectUf.value = "";
        }
      }
    } else if (/^\d{2}$/.test(codigo) || codigo === "BR") {
      // UF (2 dígitos) ou Brasil ('BR'): filtra por uf e sincroniza o <select>
      const ufAlvo = codigo === "BR" ? "BR" : siglaUf;
      if (!ufAlvo) {
        return;
      }
      if (state.uf === ufAlvo && !state.codigo_ibge) {
        state.uf = "";
        state.territorioLabel = "";
        if (selectUf) {
          selectUf.value = "";
        }
      } else {
        state.uf = ufAlvo;
        state.codigo_ibge = "";
        state.territorioLabel = ufAlvo === "BR" ? "Brasil (Federal)" : `${nome} (${ufAlvo})`;
        garantirOpcaoUf(ufAlvo, state.territorioLabel);
        if (selectUf) {
          selectUf.value = ufAlvo;
        }
      }
    } else if (siglaUf) {
      state.uf = siglaUf;
      state.codigo_ibge = "";
      state.territorioLabel = `${nome} (${siglaUf})`;
      garantirOpcaoUf(siglaUf, state.territorioLabel);
      if (selectUf) {
        selectUf.value = siglaUf;
      }
    }

    atualizarBannerMapa();
    atualizarEstilosSelecaoMapa();
    resetarPaginacao();
    carregarTopicos();
    carregarEventos();
  }

  function atualizarEstilosSelecaoMapa() {
    if (geoLayer && typeof geoLayer.setStyle === "function") {
      geoLayer.setStyle((feature) => estiloFeicaoGeo(feature));
    }
    if (markersLayer && typeof markersLayer.eachLayer === "function") {
      markersLayer.eachLayer((layer) => {
        const reg = layer._monitorRegiao;
        if (!reg) return;
        const selecionado = territorioEstaSelecionado(reg.codigo_ibge, reg.sigla_uf);
        layer.setStyle({
          color: selecionado ? "#38bdf8" : "#f8fafc",
          weight: selecionado ? 3 : 1.2,
        });
      });
    }
  }

  function estiloFeicaoGeo(feature) {
    const props = (feature && feature.properties) || {};
    const ocorr = Number(props.total_ocorrencias) || 0;
    const selecionado = territorioEstaSelecionado(
      props.codigo_ibge || props.codarea,
      props.sigla_uf
    );
    return {
      color: selecionado ? "#38bdf8" : "#94a3b8",
      weight: selecionado ? 3 : 1.4,
      fillColor: corPorOcorrencias(ocorr),
      fillOpacity: selecionado ? 0.7 : 0.46,
    };
  }

  function atualizarBannerMapa() {
    const banner = document.getElementById("map-filter-banner");
    const btnLimparTerr = document.getElementById("btn-limpar-territorio");
    if (!banner) return;

    limparNo(banner);
    const pills = [];

    if (state.codigo_ibge) {
      pills.push(`Município: ${state.territorioLabel || state.codigo_ibge}`);
    } else if (state.uf) {
      pills.push(`Território: ${state.territorioLabel || state.uf}`);
    }

    if (state.topico) {
      pills.push(`Tópico: ${state.topico}`);
    }
    if (state.severidade) {
      pills.push(`Severidade: ${rotuloSeveridade(state.severidade)}`);
    }

    if (!pills.length) {
      banner.appendChild(
        el("span", "map-hint", "Clique em um estado ou município no mapa para filtrar o feed")
      );
    } else {
      for (const texto of pills) {
        banner.appendChild(el("span", "active-filter-pill", texto));
      }
    }

    if (btnLimparTerr) {
      const temTerritorio = Boolean(state.uf || state.codigo_ibge);
      btnLimparTerr.classList.toggle("hidden", !temTerritorio);
    }
  }

  function renderizarMarcadoresCentroides(regioes) {
    if (!map || !markersLayer) return;
    markersLayer.clearLayers();

    for (const reg of regioes) {
      if (reg.latitude === null || reg.latitude === undefined) continue;
      if (reg.longitude === null || reg.longitude === undefined) continue;
      const lat = Number(reg.latitude);
      const lon = Number(reg.longitude);
      if (!Number.isFinite(lat) || !Number.isFinite(lon)) continue;

      const ocorr = Number(reg.total_ocorrencias) || 0;
      const raio = Math.min(22, Math.max(7, Math.log10(ocorr + 1) * 7.5));
      const selecionado = territorioEstaSelecionado(reg.codigo_ibge, reg.sigla_uf);

      const marker = L.circleMarker([lat, lon], {
        radius: raio,
        color: selecionado ? "#38bdf8" : "#f8fafc",
        weight: selecionado ? 3 : 1.2,
        fillColor: corPorOcorrencias(ocorr),
        fillOpacity: 0.85,
      });
      marker._monitorRegiao = reg;
      marker.bindTooltip(criarTooltipMapa(reg));
      marker.bindPopup(criarConteudoPopupMapa(reg));
      marker.on("click", () => aplicarSelecaoTerritorioDoMapa(reg));
      marker.addTo(markersLayer);
    }
  }

  function renderizarGeoJSON(geojsonPayload) {
    if (!map) return;
    if (geoLayer) {
      map.removeLayer(geoLayer);
      geoLayer = null;
    }

    const features = Array.isArray(geojsonPayload && geojsonPayload.features)
      ? geojsonPayload.features
      : [];

    if (!features.length) {
      return;
    }

    geoLayer = L.geoJSON(
      { type: "FeatureCollection", features },
      {
        style: (feature) => estiloFeicaoGeo(feature),
        onEachFeature: (feature, layer) => {
          const props = (feature && feature.properties) || {};
          layer.bindTooltip(criarTooltipMapa(props));
          layer.bindPopup(criarConteudoPopupMapa(props));
          layer.on("click", () => aplicarSelecaoTerritorioDoMapa(props));
        },
      }
    ).addTo(map);

    if (!state.mapaAjustadoInicialmente && geoLayer.getBounds && geoLayer.getBounds().isValid()) {
      map.fitBounds(geoLayer.getBounds().pad(0.2));
      state.mapaAjustadoInicialmente = true;
    }
  }

  // -------------------------------------------------------------------------
  // 1. Resumo Regional e KPIs (GET /api/v1/regioes/resumo)
  // -------------------------------------------------------------------------

  function renderizarKpis(payload) {
    const regioes = Array.isArray(payload && payload.regioes) ? payload.regioes : [];
    const kpis = (payload && payload.kpis) || {};

    const totalLocalidades =
      typeof payload.total_localidades === "number" ? payload.total_localidades : regioes.length;
    const totalAtos =
      (Number(kpis.total_atos_diretos) || 0) + (Number(kpis.total_atos_mencionados) || 0);
    const totalVotacoes =
      (Number(kpis.total_votacoes_diretas) || 0) + (Number(kpis.total_votacoes_mencionadas) || 0);
    const totalAlertas = Number(kpis.total_alertas) || 0;
    const totalOcorrencias = Number(kpis.total_ocorrencias) || 0;

    const kpiLoc = document.getElementById("kpi-localidades");
    const kpiAtos = document.getElementById("kpi-atos");
    const kpiVot = document.getElementById("kpi-votacoes");
    const kpiAlt = document.getElementById("kpi-alertas");
    const kpiOco = document.getElementById("kpi-ocorrencias");

    if (kpiLoc) kpiLoc.textContent = formatarNumero(totalLocalidades);
    if (kpiAtos) kpiAtos.textContent = formatarNumero(totalAtos);
    if (kpiVot) kpiVot.textContent = formatarNumero(totalVotacoes);
    if (kpiAlt) kpiAlt.textContent = formatarNumero(totalAlertas);
    if (kpiOco) kpiOco.textContent = formatarNumero(totalOcorrencias);
  }

  function popularSelectUf(regioes) {
    const selectUf = document.getElementById("filtro-uf");
    if (!selectUf) return;

    const ufs = new Map();
    ufs.set("BR", "Brasil (Federal)");

    for (const reg of regioes) {
      const uf = typeof reg.sigla_uf === "string" ? reg.sigla_uf.trim().toUpperCase() : "";
      if (!uf || uf === "BR") continue;
      if (/^\d{2}$/.test(String(reg.codigo_ibge || "").trim())) {
        ufs.set(uf, `${reg.nome || uf} (${uf})`);
      } else if (!ufs.has(uf)) {
        ufs.set(uf, uf);
      }
    }

    const valorAtual = state.uf;
    limparNo(selectUf);
    const optTodas = document.createElement("option");
    optTodas.value = "";
    optTodas.textContent = "Todas as UFs";
    selectUf.appendChild(optTodas);

    const ordenadas = Array.from(ufs.entries()).sort((a, b) => {
      if (a[0] === "BR") return -1;
      if (b[0] === "BR") return 1;
      return a[1].localeCompare(b[1], "pt-BR");
    });

    for (const [sigla, rotulo] of ordenadas) {
      const opt = document.createElement("option");
      opt.value = sigla;
      opt.textContent = rotulo;
      selectUf.appendChild(opt);
    }

    if (valorAtual) {
      garantirOpcaoUf(valorAtual, state.territorioLabel || valorAtual);
      selectUf.value = valorAtual;
    }
  }

  async function carregarResumoRegional() {
    try {
      const payload = await fetchJson(`${API_BASE}/regioes/resumo`, "resumo");
      const regioes = Array.isArray(payload.regioes) ? payload.regioes : [];
      state.regioes = regioes;
      state.regioesPorCodigo.clear();
      for (const reg of regioes) {
        if (reg.codigo_ibge) {
          state.regioesPorCodigo.set(String(reg.codigo_ibge), reg);
        }
      }

      renderizarKpis(payload);
      popularSelectUf(regioes);
      renderizarMarcadoresCentroides(regioes);
      definirStatusApi("API online", "ok");
    } catch (err) {
      if (ehAbortError(err)) return;
      definirStatusApi("Erro ao consultar API", "erro");
    }
  }

  // -------------------------------------------------------------------------
  // 2. Camada Coroplética Dinâmica (GET /api/v1/mapa/geojson)
  // -------------------------------------------------------------------------

  async function carregarMapaGeoJSON() {
    const params = new URLSearchParams();
    if (state.topico) params.set("topico", state.topico);
    if (state.severidade) params.set("severidade", state.severidade);

    const qs = params.toString();
    const url = qs ? `${API_BASE}/mapa/geojson?${qs}` : `${API_BASE}/mapa/geojson`;

    try {
      const payload = await fetchJson(url, "geojson");
      renderizarGeoJSON(payload);
    } catch (err) {
      if (ehAbortError(err)) return;
      // Mantém marcadores de centroide caso GeoJSON não esteja disponível
    }
  }

  // -------------------------------------------------------------------------
  // 3. Chips Clicáveis de Tópicos (GET /api/v1/topicos)
  // -------------------------------------------------------------------------

  function renderizarTopicos(payload) {
    const container = document.getElementById("topicos-container");
    const contador = document.getElementById("topicos-contador");
    if (!container) return;

    const itens = Array.isArray(payload && payload.itens) ? payload.itens : [];
    if (contador) {
      contador.textContent = `${formatarNumero(itens.length)} disponíveis`;
    }

    limparNo(container);

    const chipTodos = el("button", `topic-chip${state.topico === "" ? " active" : ""}`, "Todos");
    chipTodos.type = "button";
    chipTodos.setAttribute("aria-pressed", String(state.topico === ""));
    chipTodos.addEventListener("click", () => {
      if (state.topico === "") return;
      state.topico = "";
      atualizarFiltroTopico();
    });
    container.appendChild(chipTodos);

    if (!itens.length) {
      container.appendChild(el("span", "chip-placeholder", "Nenhum tópico neste recorte"));
      return;
    }

    for (const item of itens) {
      const ativo = state.topico === item.slug;
      const btn = el("button", `topic-chip${ativo ? " active" : ""}`);
      btn.type = "button";
      btn.dataset.slug = item.slug;
      btn.setAttribute("aria-pressed", String(ativo));

      if (Number(item.total_alertas_criticos) > 0) {
        const dot = el("span", "topic-crit-dot");
        dot.title = `${formatarNumero(item.total_alertas_criticos)} alertas críticos`;
        btn.appendChild(dot);
      }

      btn.appendChild(el("span", "", item.nome || item.slug));
      btn.appendChild(el("span", "topic-count", formatarNumero(item.total_eventos)));

      btn.addEventListener("click", () => {
        state.topico = state.topico === item.slug ? "" : item.slug;
        atualizarFiltroTopico();
      });

      container.appendChild(btn);
    }
  }

  function atualizarFiltroTopico() {
    const container = document.getElementById("topicos-container");
    if (container) {
      container.querySelectorAll(".topic-chip").forEach((btn) => {
        const slug = btn.dataset.slug || "";
        const ativo = slug === state.topico;
        btn.classList.toggle("active", ativo);
        btn.setAttribute("aria-pressed", String(ativo));
      });
    }
    atualizarBannerMapa();
    resetarPaginacao();
    carregarMapaGeoJSON();
    carregarEventos();
  }

  async function carregarTopicos() {
    const params = new URLSearchParams();
    if (state.uf) params.set("uf", state.uf);
    if (state.esfera) params.set("esfera", state.esfera);

    const qs = params.toString();
    const url = qs ? `${API_BASE}/topicos?${qs}` : `${API_BASE}/topicos`;

    try {
      const payload = await fetchJson(url, "topicos");
      renderizarTopicos(payload);
    } catch (err) {
      if (ehAbortError(err)) return;
      const container = document.getElementById("topicos-container");
      if (container) {
        limparNo(container);
        container.appendChild(el("span", "chip-placeholder", "Falha ao carregar tópicos."));
      }
    }
  }

  // -------------------------------------------------------------------------
  // 4. Feed Paginado de Eventos (GET /api/v1/eventos)
  // -------------------------------------------------------------------------

  function resetarPaginacao() {
    state.offset = 0;
  }

  function construirCardEvento(ev) {
    const card = el("button", "event-card");
    card.type = "button";
    card.dataset.eventoId = ev.evento_id;

    // Cabeçalho com badges e data
    const top = el("div", "card-top");
    const badges = el("div", "card-badges");

    const sevCls = classeSeveridade(ev.severidade);
    badges.appendChild(el("span", `badge ${sevCls}`, rotuloSeveridade(ev.severidade)));

    if (ev.esfera) {
      badges.appendChild(el("span", "badge ESFERA", ev.esfera));
    }
    if (ev.rotulo_oficial) {
      badges.appendChild(el("span", "badge ROTULO", ev.rotulo_oficial));
    }
    if (ev.placar && ev.placar.resultado) {
      const resCls = classeResultado(ev.placar.resultado);
      badges.appendChild(el("span", `badge ${resCls}`, ev.placar.resultado));
    }

    top.appendChild(badges);
    top.appendChild(el("span", "card-date", formatarData(ev.data_evento)));
    card.appendChild(top);

    // Título amigável e resumo cidadão
    card.appendChild(el("h3", "card-title", ev.titulo_amigavel || ev.rotulo_oficial || "Evento legislativo"));
    card.appendChild(el("p", "card-summary", ev.resumo_cidadao || "Sem resumo disponível."));

    // Chips de tópicos
    if (Array.isArray(ev.topicos) && ev.topicos.length > 0) {
      const tags = el("div", "card-tags");
      for (const topicoNome of ev.topicos.slice(0, 4)) {
        tags.appendChild(el("span", "tag-pill", topicoNome));
      }
      card.appendChild(tags);
    }

    // Rodapé: localidade, órgão, placar resumido e CTA
    const footer = el("div", "card-footer");
    const metaPartes = [];
    if (ev.localidade_nome) {
      metaPartes.push(
        ev.sigla_uf && ev.sigla_uf !== "BR" && !ev.localidade_nome.includes(ev.sigla_uf)
          ? `${ev.localidade_nome} (${ev.sigla_uf})`
          : ev.localidade_nome
      );
    }
    if (ev.casa_legislativa) {
      metaPartes.push(ev.casa_legislativa);
    } else if (ev.orgao) {
      metaPartes.push(ev.orgao);
    }
    if (ev.placar && (ev.placar.votos_sim !== null || ev.placar.votos_nao !== null)) {
      metaPartes.push(
        `Placar: ${formatarNumero(ev.placar.votos_sim || 0)} Sim · ${formatarNumero(ev.placar.votos_nao || 0)} Não`
      );
    }

    footer.appendChild(el("span", "", metaPartes.join(" · ")));
    footer.appendChild(el("span", "card-cta", "Ver detalhes →"));
    card.appendChild(footer);

    card.addEventListener("click", () => abrirModalDetalhe(ev.evento_id, card));
    return card;
  }

  function renderizarEventos(payload) {
    const lista = document.getElementById("eventos-lista");
    const resumo = document.getElementById("feed-resumo");
    const btnAnt = document.getElementById("btn-pag-anterior");
    const btnProx = document.getElementById("btn-pag-proxima");
    const pagInfo = document.getElementById("paginacao-info");
    if (!lista) return;

    const itens = Array.isArray(payload && payload.itens) ? payload.itens : [];
    const pag = (payload && payload.paginacao) || {
      limit: state.limit,
      offset: state.offset,
      total: itens.length,
      tem_proxima: false,
      tem_anterior: false,
    };

    state.total = Number(pag.total) || 0;

    if (resumo) {
      if (state.total === 0) {
        resumo.textContent = "0 eventos encontrados";
      } else {
        const inicio = pag.offset + 1;
        const fim = pag.offset + itens.length;
        resumo.textContent = `Exibindo ${formatarNumero(inicio)}–${formatarNumero(fim)} de ${formatarNumero(state.total)} eventos`;
      }
    }

    const paginaAtual = Math.floor(pag.offset / pag.limit) + 1;
    const totalPaginas = Math.max(1, Math.ceil(state.total / pag.limit));
    if (pagInfo) {
      pagInfo.textContent = `Página ${formatarNumero(paginaAtual)} de ${formatarNumero(totalPaginas)}`;
    }
    if (btnAnt) btnAnt.disabled = !pag.tem_anterior;
    if (btnProx) btnProx.disabled = !pag.tem_proxima;

    limparNo(lista);

    if (!itens.length) {
      lista.appendChild(
        el(
          "div",
          "state-box",
          "Nenhum evento legislativo encontrado para os filtros selecionados. Tente ampliar a busca ou limpar os filtros."
        )
      );
      return;
    }

    const fragment = document.createDocumentFragment();
    for (const ev of itens) {
      fragment.appendChild(construirCardEvento(ev));
    }
    lista.appendChild(fragment);
  }

  async function carregarEventos() {
    const lista = document.getElementById("eventos-lista");
    const resumo = document.getElementById("feed-resumo");
    if (resumo) {
      resumo.textContent = "Consultando eventos…";
    }

    const params = new URLSearchParams();
    if (state.topico) params.set("topico", state.topico);
    if (state.esfera) params.set("esfera", state.esfera);
    if (state.uf) params.set("uf", state.uf);
    if (state.codigo_ibge) params.set("codigo_ibge", state.codigo_ibge);
    if (state.severidade) params.set("severidade", state.severidade);
    if (state.q) params.set("q", state.q);
    params.set("ordenar_por", state.ordenar_por);
    params.set("limit", String(state.limit));
    params.set("offset", String(state.offset));

    try {
      const payload = await fetchJson(`${API_BASE}/eventos?${params.toString()}`, "eventos");
      renderizarEventos(payload);
    } catch (err) {
      if (ehAbortError(err)) return;
      if (resumo) resumo.textContent = "Erro ao carregar eventos";
      if (lista) {
        limparNo(lista);
        lista.appendChild(
          el(
            "div",
            "state-box error",
            "Não foi possível carregar o feed de eventos. Verifique se a API está ativa e tente novamente."
          )
        );
      }
    }
  }

  // -------------------------------------------------------------------------
  // 5. Modal / Gaveta de Detalhe (GET /api/v1/eventos/{evento_id})
  // -------------------------------------------------------------------------

  function renderizarPlacarDetalhe(placar) {
    const sec = el("section", "detail-section");
    sec.appendChild(el("h3", "", "Placar da votação"));

    if (placar.resultado) {
      const resCls = classeResultado(placar.resultado);
      sec.appendChild(el("span", `badge ${resCls}`, placar.resultado));
    }

    const sim = Number(placar.votos_sim) || 0;
    const nao = Number(placar.votos_nao) || 0;
    const outros = Number(placar.votos_outros) || 0;
    const total = Number(placar.total_votos) || sim + nao + outros;

    const box = el("div", "placar-box");

    const itemSim = el("div", "placar-item sim");
    itemSim.appendChild(el("div", "p-label", "Sim"));
    itemSim.appendChild(el("div", "p-val", formatarNumero(sim)));

    const itemNao = el("div", "placar-item nao");
    itemNao.appendChild(el("div", "p-label", "Não"));
    itemNao.appendChild(el("div", "p-val", formatarNumero(nao)));

    const itemOutros = el("div", "placar-item outros");
    itemOutros.appendChild(el("div", "p-label", "Outros"));
    itemOutros.appendChild(el("div", "p-val", formatarNumero(outros)));

    box.appendChild(itemSim);
    box.appendChild(itemNao);
    box.appendChild(itemOutros);
    sec.appendChild(box);

    if (total > 0) {
      const bar = el("div", "placar-bar");
      const segSim = el("div", "placar-bar-sim");
      segSim.style.width = `${(sim / total) * 100}%`;
      const segNao = el("div", "placar-bar-nao");
      segNao.style.width = `${(nao / total) * 100}%`;
      const segOutros = el("div", "placar-bar-outros");
      segOutros.style.width = `${(outros / total) * 100}%`;
      bar.appendChild(segSim);
      bar.appendChild(segNao);
      bar.appendChild(segOutros);
      sec.appendChild(bar);
    }

    return sec;
  }

  function renderizarGlossarioDetalhe(notas) {
    const sec = el("section", "detail-section");
    sec.appendChild(el("h3", "", "Glossário de ritos e termos legislativos"));

    const list = el("div", "glossary-list");
    for (const nota of notas) {
      const card = el("article", "glossary-card");
      const head = el("div", "glossary-head");
      head.appendChild(el("span", "glossary-term", nota.termo || nota.id));
      if (nota.categoria) {
        head.appendChild(el("span", "badge ESFERA", nota.categoria));
      }
      card.appendChild(head);

      if (nota.resumo_curto) {
        card.appendChild(el("p", "glossary-short", nota.resumo_curto));
      }
      if (nota.explicacao_cidada) {
        card.appendChild(el("p", "glossary-explain", nota.explicacao_cidada));
      }
      list.appendChild(card);
    }
    sec.appendChild(list);
    return sec;
  }

  function renderizarTextoTecnicoEOrigem(ev) {
    const sec = el("section", "detail-section");
    sec.appendChild(el("h3", "", "Texto técnico oficial e transparência"));

    const row = el("div", "tech-toggle-row");
    const temTextoTecnico = Boolean(
      ev.ementa_oficial || ev.descricao_votacao || ev.descricao_efeito
    );

    let techPanel = null;
    if (temTextoTecnico) {
      const btnToggle = el("button", "btn-secondary", "Ver texto técnico oficial");
      btnToggle.type = "button";
      btnToggle.id = "btn-texto-tecnico";
      btnToggle.setAttribute("aria-expanded", "false");

      techPanel = el("div", "tech-panel hidden");
      techPanel.id = "texto-tecnico-painel";

      if (ev.ementa_oficial) {
        const bloco = el("div");
        bloco.appendChild(el("div", "tech-block-label", "Ementa oficial"));
        bloco.appendChild(el("p", "tech-block-text", ev.ementa_oficial));
        techPanel.appendChild(bloco);
      }
      if (ev.descricao_votacao) {
        const bloco = el("div");
        bloco.appendChild(el("div", "tech-block-label", "Descrição da votação"));
        bloco.appendChild(el("p", "tech-block-text", ev.descricao_votacao));
        techPanel.appendChild(bloco);
      }
      if (ev.descricao_efeito) {
        const bloco = el("div");
        bloco.appendChild(el("div", "tech-block-label", "Efeito registrado"));
        bloco.appendChild(el("p", "tech-block-text", ev.descricao_efeito));
        techPanel.appendChild(bloco);
      }

      btnToggle.addEventListener("click", () => {
        const aberto = !techPanel.classList.contains("hidden");
        techPanel.classList.toggle("hidden", aberto);
        btnToggle.setAttribute("aria-expanded", String(!aberto));
        btnToggle.textContent = aberto
          ? "Ver texto técnico oficial"
          : "Ocultar texto técnico oficial";
      });

      row.appendChild(btnToggle);
    }

    const urlSegura = sanitizarUrlExterna(ev.url_origem);
    if (urlSegura) {
      const link = el("a", "btn-primary-link", "Abrir fonte oficial ↗");
      link.href = urlSegura;
      link.target = "_blank";
      link.rel = "noopener noreferrer";
      row.appendChild(link);
    }

    sec.appendChild(row);
    if (techPanel) {
      sec.appendChild(techPanel);
    }
    return sec;
  }

  function renderizarDetalheEvento(ev) {
    const badgesEl = document.getElementById("modal-badges");
    const tituloEl = document.getElementById("modal-titulo");
    const subtituloEl = document.getElementById("modal-subtitulo");
    const bodyEl = document.getElementById("modal-conteudo");
    if (!badgesEl || !tituloEl || !subtituloEl || !bodyEl) return;

    limparNo(badgesEl);
    badgesEl.appendChild(
      el("span", `badge ${classeSeveridade(ev.severidade)}`, rotuloSeveridade(ev.severidade))
    );
    if (ev.tipo_evento) {
      badgesEl.appendChild(el("span", "badge ESFERA", ev.tipo_evento));
    }
    if (ev.esfera) {
      badgesEl.appendChild(el("span", "badge ESFERA", ev.esfera));
    }
    if (ev.rotulo_oficial) {
      badgesEl.appendChild(el("span", "badge ROTULO", ev.rotulo_oficial));
    }

    tituloEl.textContent = ev.titulo_amigavel || ev.rotulo_oficial || "Detalhe do evento";

    const subPartes = [];
    if (ev.data_evento) subPartes.push(formatarData(ev.data_evento));
    if (ev.casa_legislativa) subPartes.push(ev.casa_legislativa);
    if (ev.orgao) subPartes.push(ev.orgao);
    if (ev.localidade_nome) {
      subPartes.push(
        ev.sigla_uf && ev.sigla_uf !== "BR" && !ev.localidade_nome.includes(ev.sigla_uf)
          ? `${ev.localidade_nome} (${ev.sigla_uf})`
          : ev.localidade_nome
      );
    }
    if (Array.isArray(ev.ufs_relacionadas) && ev.ufs_relacionadas.length > 0) {
      subPartes.push(`UFs relacionadas: ${ev.ufs_relacionadas.join(", ")}`);
    }
    subtituloEl.textContent = subPartes.join(" · ");

    limparNo(bodyEl);

    // Resumo cidadão
    const secResumo = el("section", "detail-section");
    secResumo.appendChild(el("h3", "", "Resumo em linguagem cidadã"));
    secResumo.appendChild(
      el("p", "detail-text", ev.resumo_cidadao || "Sem resumo simplificado disponível.")
    );
    if (ev.trecho_alerta) {
      const quote = el("blockquote", "alert-quote", `Trecho em destaque: ${ev.trecho_alerta}`);
      secResumo.appendChild(quote);
    }
    bodyEl.appendChild(secResumo);

    // Placar de votação
    if (ev.placar) {
      bodyEl.appendChild(renderizarPlacarDetalhe(ev.placar));
    }

    // Tópicos e palavras-chave
    const temTopicos = Array.isArray(ev.topicos) && ev.topicos.length > 0;
    const temKeywords = Array.isArray(ev.palavras_chave) && ev.palavras_chave.length > 0;
    const temAlertasPal = Array.isArray(ev.palavras_alerta) && ev.palavras_alerta.length > 0;
    if (temTopicos || temKeywords || temAlertasPal) {
      const secTags = el("section", "detail-section");
      secTags.appendChild(el("h3", "", "Tópicos e palavras-chave"));
      const wrap = el("div", "card-tags");

      if (temTopicos) {
        for (const t of ev.topicos) {
          wrap.appendChild(el("span", "tag-pill", t));
        }
      }
      const vistosKw = new Set();
      for (const kw of [...(ev.palavras_chave || []), ...(ev.palavras_alerta || [])]) {
        const norm = String(kw || "").trim();
        if (!norm || vistosKw.has(norm.toLowerCase())) continue;
        vistosKw.add(norm.toLowerCase());
        wrap.appendChild(el("span", "tag-pill keyword", norm));
      }
      secTags.appendChild(wrap);
      bodyEl.appendChild(secTags);
    }

    // Notas do glossário de ritos
    if (Array.isArray(ev.notas_glossario) && ev.notas_glossario.length > 0) {
      bodyEl.appendChild(renderizarGlossarioDetalhe(ev.notas_glossario));
    }

    // Botão "Ver texto técnico oficial" + link externo
    bodyEl.appendChild(renderizarTextoTecnicoEOrigem(ev));
  }

  async function abrirModalDetalhe(eventoId, elementoOrigem) {
    const modal = document.getElementById("evento-modal");
    const badgesEl = document.getElementById("modal-badges");
    const tituloEl = document.getElementById("modal-titulo");
    const subtituloEl = document.getElementById("modal-subtitulo");
    const bodyEl = document.getElementById("modal-conteudo");
    const btnFechar = document.getElementById("btn-fechar-modal");
    if (!modal || !bodyEl) return;

    ultimoElementoFocado = elementoOrigem || document.activeElement;
    modal.classList.remove("hidden");

    if (badgesEl) limparNo(badgesEl);
    if (tituloEl) tituloEl.textContent = "Carregando evento…";
    if (subtituloEl) subtituloEl.textContent = "";
    limparNo(bodyEl);
    bodyEl.appendChild(el("div", "state-box", "Buscando detalhes completos na API…"));

    if (btnFechar) {
      btnFechar.focus();
    }

    try {
      const encodedId = encodeURIComponent(String(eventoId));
      const detalhe = await fetchJson(`${API_BASE}/eventos/${encodedId}`, "detalhe");
      renderizarDetalheEvento(detalhe);
    } catch (err) {
      if (ehAbortError(err)) return;
      if (tituloEl) tituloEl.textContent = "Não foi possível carregar o evento";
      limparNo(bodyEl);
      bodyEl.appendChild(
        el(
          "div",
          "state-box error",
          "Falha ao obter os detalhes deste evento na API. Tente novamente em instantes."
        )
      );
    }
  }

  function fecharModalDetalhe() {
    const modal = document.getElementById("evento-modal");
    if (!modal || modal.classList.contains("hidden")) return;
    if (controllers.detalhe) {
      controllers.detalhe.abort();
    }
    modal.classList.add("hidden");
    if (ultimoElementoFocado && typeof ultimoElementoFocado.focus === "function") {
      ultimoElementoFocado.focus();
    }
  }

  // -------------------------------------------------------------------------
  // Eventos de UI (filtros, paginação, limpeza e modal)
  // -------------------------------------------------------------------------

  function limparTerritorio() {
    state.uf = "";
    state.codigo_ibge = "";
    state.territorioLabel = "";
    const selectUf = document.getElementById("filtro-uf");
    if (selectUf) selectUf.value = "";
    atualizarBannerMapa();
    atualizarEstilosSelecaoMapa();
    resetarPaginacao();
    carregarTopicos();
    carregarEventos();
  }

  function limparTodosFiltros() {
    state.topico = "";
    state.esfera = "";
    state.uf = "";
    state.codigo_ibge = "";
    state.territorioLabel = "";
    state.severidade = "";
    state.q = "";
    state.ordenar_por = "data_desc";
    resetarPaginacao();

    const inputQ = document.getElementById("filtro-q");
    const selEsfera = document.getElementById("filtro-esfera");
    const selUf = document.getElementById("filtro-uf");
    const selSev = document.getElementById("filtro-severidade");
    const selOrd = document.getElementById("filtro-ordenar");

    if (inputQ) inputQ.value = "";
    if (selEsfera) selEsfera.value = "";
    if (selUf) selUf.value = "";
    if (selSev) selSev.value = "";
    if (selOrd) selOrd.value = "data_desc";

    atualizarBannerMapa();
    atualizarEstilosSelecaoMapa();
    carregarMapaGeoJSON();
    carregarTopicos();
    carregarEventos();
  }

  function vincularEventosUi() {
    const form = document.getElementById("filtros-form");
    const inputQ = document.getElementById("filtro-q");
    const selEsfera = document.getElementById("filtro-esfera");
    const selUf = document.getElementById("filtro-uf");
    const selSev = document.getElementById("filtro-severidade");
    const selOrd = document.getElementById("filtro-ordenar");
    const selLimit = document.getElementById("filtro-limit");
    const btnLimpar = document.getElementById("btn-limpar-filtros");
    const btnLimparTerr = document.getElementById("btn-limpar-territorio");
    const btnAnt = document.getElementById("btn-pag-anterior");
    const btnProx = document.getElementById("btn-pag-proxima");
    const modal = document.getElementById("evento-modal");
    const btnFecharModal = document.getElementById("btn-fechar-modal");

    if (form) {
      form.addEventListener("submit", (e) => {
        e.preventDefault();
        if (searchDebounceTimer) {
          clearTimeout(searchDebounceTimer);
        }
        state.q = inputQ ? inputQ.value.trim() : "";
        resetarPaginacao();
        carregarEventos();
      });
    }

    if (inputQ) {
      inputQ.addEventListener("input", () => {
        if (searchDebounceTimer) {
          clearTimeout(searchDebounceTimer);
        }
        searchDebounceTimer = setTimeout(() => {
          state.q = inputQ.value.trim();
          resetarPaginacao();
          carregarEventos();
        }, 300);
      });
    }

    if (selEsfera) {
      selEsfera.addEventListener("change", () => {
        state.esfera = selEsfera.value;
        resetarPaginacao();
        carregarTopicos();
        carregarEventos();
      });
    }

    if (selUf) {
      selUf.addEventListener("change", () => {
        state.uf = selUf.value;
        state.codigo_ibge = "";
        const optSel = selUf.options[selUf.selectedIndex];
        state.territorioLabel = state.uf && optSel ? optSel.textContent : "";
        atualizarBannerMapa();
        atualizarEstilosSelecaoMapa();
        resetarPaginacao();
        carregarTopicos();
        carregarEventos();
      });
    }

    if (selSev) {
      selSev.addEventListener("change", () => {
        state.severidade = selSev.value;
        atualizarBannerMapa();
        resetarPaginacao();
        carregarMapaGeoJSON();
        carregarEventos();
      });
    }

    if (selOrd) {
      selOrd.addEventListener("change", () => {
        state.ordenar_por = selOrd.value;
        resetarPaginacao();
        carregarEventos();
      });
    }

    if (selLimit) {
      selLimit.addEventListener("change", () => {
        const novoLimit = Number(selLimit.value);
        if (Number.isFinite(novoLimit) && novoLimit >= 1 && novoLimit <= 100) {
          state.limit = novoLimit;
          resetarPaginacao();
          carregarEventos();
        }
      });
    }

    if (btnLimpar) {
      btnLimpar.addEventListener("click", limparTodosFiltros);
    }

    if (btnLimparTerr) {
      btnLimparTerr.addEventListener("click", limparTerritorio);
    }

    if (btnAnt) {
      btnAnt.addEventListener("click", () => {
        state.offset = Math.max(0, state.offset - state.limit);
        carregarEventos();
      });
    }

    if (btnProx) {
      btnProx.addEventListener("click", () => {
        state.offset = state.offset + state.limit;
        carregarEventos();
      });
    }

    if (btnFecharModal) {
      btnFecharModal.addEventListener("click", fecharModalDetalhe);
    }

    if (modal) {
      modal.addEventListener("click", (e) => {
        if (e.target === modal) {
          fecharModalDetalhe();
        }
      });
    }

    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        fecharModalDetalhe();
      }
    });
  }

  // -------------------------------------------------------------------------
  // Inicialização
  // -------------------------------------------------------------------------

  function boot() {
    inicializarMapa();
    vincularEventosUi();
    atualizarBannerMapa();
    carregarResumoRegional();
    carregarMapaGeoJSON();
    carregarTopicos();
    carregarEventos();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
