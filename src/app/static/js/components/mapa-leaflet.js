/**
 * Web Component <mapa-leaflet> em Light DOM.
 *
 * Renderiza o mapa coroplético interativo com Leaflet + OpenStreetMap adaptado ao tema
 * editorial (`document.documentElement.dataset.theme` -> "light" padrão / "dark" opcional),
 * consumindo `/api/v1/mapa/geojson` e `/api/v1/regioes/resumo` com `AbortController`.
 *
 * Regras de segurança e ciclo de vida:
 * - Zero Shadow DOM (usa tokens CSS globais e compatibilidade nativa com Leaflet).
 * - Zero injeção de HTML bruto no DOM (apenas `document.createElement`, `textContent`
 *   e `replaceChildren`).
 * - Recoloração dinâmica por `topico`/`severidade` preservando zoom/centro após carga inicial.
 * - Ao clicar em UF (2 dígitos), município (7 dígitos) ou Brasil (`BR`), dispara
 *   `CustomEvent("territorio-selecionado", ...)` e carrega a gaveta via `htmx.ajax`.
 * - Limpeza determinística em `disconnectedCallback()`: destrói instância Leaflet,
 *   desconecta observadores e cancela requisições/listeners pendentes.
 */

const CENTRO_BRASIL = [-14.235, -51.9253];
const ZOOM_INICIAL = 4;
const OSM_TILE_URL = "https://tile.openstreetmap.org/{z}/{x}/{y}.png";
const OSM_ATTRIBUTION = "&copy; OpenStreetMap contributors | Malhas IBGE";
const CODIGO_TERRITORIO_RE = /^(?:BR|\d{2}|\d{7})$/;

const PALETA_POR_TEMA = {
  light: {
    semDados: "#e2e8f0",
    faixa1: "#60a5fa",
    faixa2: "#f59e0b",
    faixa3: "#ea580c",
    faixa4: "#dc2626",
    borda: "#94a3b8",
    bordaSelecionada: "#1d4ed8",
    bordaMarcador: "#ffffff",
  },
  dark: {
    semDados: "#334155",
    faixa1: "#38bdf8",
    faixa2: "#eab308",
    faixa3: "#f97316",
    faixa4: "#ef4444",
    borda: "#64748b",
    bordaSelecionada: "#60a5fa",
    bordaMarcador: "#0f172a",
  },
};

function lerTemaAtual() {
  return document.documentElement.dataset.theme === "dark" ? "dark" : "light";
}

function obterPaleta(tema) {
  return tema === "dark" ? PALETA_POR_TEMA.dark : PALETA_POR_TEMA.light;
}

function corPorOcorrencias(total, tema) {
  const paleta = obterPaleta(tema);
  const n = Number(total) || 0;
  if (n >= 100) return paleta.faixa4;
  if (n >= 20) return paleta.faixa3;
  if (n >= 5) return paleta.faixa2;
  if (n >= 1) return paleta.faixa1;
  return paleta.semDados;
}

function formatarNumero(valor) {
  const num = Number(valor);
  if (!Number.isFinite(num)) {
    return "0";
  }
  return num.toLocaleString("pt-BR");
}

function pluralizar(quantidade, singular, plural) {
  const n = Number(quantidade) || 0;
  return `${formatarNumero(n)} ${n === 1 ? singular : plural}`;
}

function extrairCodigoTerritorio(props) {
  if (!props || typeof props !== "object") {
    return "";
  }
  const bruto = props.codigo_ibge ?? props.codarea ?? "";
  const normalizado = String(bruto).trim().toUpperCase();
  return CODIGO_TERRITORIO_RE.test(normalizado) ? normalizado : "";
}

function classificarTipoTerritorio(codigoIbge) {
  if (/^\d{7}$/.test(codigoIbge)) {
    return "municipio";
  }
  if (/^\d{2}$/.test(codigoIbge)) {
    return "uf";
  }
  if (codigoIbge === "BR") {
    return "pais";
  }
  return "outro";
}

function ehAbortError(erro) {
  return Boolean(erro && erro.name === "AbortError");
}

class MapaLeaflet extends HTMLElement {
  static get observedAttributes() {
    return ["topico", "severidade", "territorio-selecionado"];
  }

  constructor() {
    super();
    this._map = null;
    this._tileLayer = null;
    this._geoLayer = null;
    this._markersLayer = null;
    this._canvasEl = null;
    this._statusEl = null;

    this._lifecycleController = null;
    this._geojsonController = null;
    this._resumoController = null;
    this._themeObserver = null;

    this._temaAtual = lerTemaAtual();
    this._mapaAjustadoInicialmente = false;
    this._regioes = [];
    this._metricasFiltradasPorCodigo = new Map();
    this._territorioSelecionado = "";
    this._conectado = false;
  }

  connectedCallback() {
    this._limparRecursos();
    this._conectado = true;
    this._temaAtual = lerTemaAtual();
    this._territorioSelecionado = (this.getAttribute("territorio-selecionado") || "")
      .trim()
      .toUpperCase();

    this._lifecycleController = new AbortController();
    const { signal } = this._lifecycleController;

    // Montagem idempotente em Light DOM (zero innerHTML)
    this.replaceChildren();

    const canvas = document.createElement("div");
    canvas.className = "mapa-leaflet__canvas";
    canvas.setAttribute("role", "region");
    canvas.setAttribute(
      "aria-label",
      "Mapa interativo de decisões legislativas por estado e município"
    );

    const status = document.createElement("div");
    status.className = "mapa-leaflet__status";
    status.setAttribute("role", "status");
    status.setAttribute("aria-live", "polite");
    status.hidden = true;

    this.append(canvas, status);
    this._canvasEl = canvas;
    this._statusEl = status;

    this._inicializarMapa();
    this._observarTema(signal);

    void this._carregarResumoRegional();
    void this._carregarGeoJSON();
  }

  disconnectedCallback() {
    this._conectado = false;
    this._limparRecursos();
  }

  attributeChangedCallback(nome, valorAnterior, novoValor) {
    if (!this._conectado || valorAnterior === novoValor) {
      return;
    }

    if (nome === "topico" || nome === "severidade") {
      void this._carregarGeoJSON();
      return;
    }

    if (nome === "territorio-selecionado") {
      this._territorioSelecionado = (novoValor || "").trim().toUpperCase();
      this._reestilizarCamadas();
    }
  }

  atualizarFiltros({ topico = "", severidade = "" } = {}) {
    const topicoLimpo = String(topico || "").trim();
    const sevLimpa = String(severidade || "").trim().toUpperCase();

    const mudouTopico = (this.getAttribute("topico") || "") !== topicoLimpo;
    const mudouSev = (this.getAttribute("severidade") || "") !== sevLimpa;

    if (topicoLimpo) {
      this.setAttribute("topico", topicoLimpo);
    } else {
      this.removeAttribute("topico");
    }

    if (sevLimpa) {
      this.setAttribute("severidade", sevLimpa);
    } else {
      this.removeAttribute("severidade");
    }

    if (!mudouTopico && !mudouSev && this._conectado) {
      void this._carregarGeoJSON();
    }
  }

  limparSelecao() {
    this._territorioSelecionado = "";
    this.removeAttribute("territorio-selecionado");
    this._reestilizarCamadas();
  }

  _limparRecursos() {
    if (this._lifecycleController) {
      this._lifecycleController.abort();
      this._lifecycleController = null;
    }
    if (this._geojsonController) {
      this._geojsonController.abort();
      this._geojsonController = null;
    }
    if (this._resumoController) {
      this._resumoController.abort();
      this._resumoController = null;
    }
    if (this._themeObserver) {
      this._themeObserver.disconnect();
      this._themeObserver = null;
    }
    if (this._map) {
      this._map.remove();
      this._map = null;
    }
    this._tileLayer = null;
    this._geoLayer = null;
    this._markersLayer = null;
    this._mapaAjustadoInicialmente = false;
  }

  _definirStatus(mensagem, ehErro = false) {
    if (!this._statusEl) {
      return;
    }
    const texto = String(mensagem || "").trim();
    if (!texto) {
      this._statusEl.textContent = "";
      this._statusEl.hidden = true;
      this._statusEl.classList.remove("is-error");
      return;
    }
    this._statusEl.textContent = texto;
    this._statusEl.hidden = false;
    this._statusEl.classList.toggle("is-error", Boolean(ehErro));
  }

  _inicializarMapa() {
    if (!this._canvasEl) {
      return;
    }
    if (typeof window.L === "undefined") {
      this._definirStatus("Biblioteca de mapa indisponível no momento.", true);
      return;
    }

    this._map = window.L.map(this._canvasEl, {
      zoomControl: true,
      preferCanvas: false,
    }).setView(CENTRO_BRASIL, ZOOM_INICIAL);

    this._tileLayer = window.L.tileLayer(OSM_TILE_URL, {
      attribution: OSM_ATTRIBUTION,
      maxZoom: 18,
    }).addTo(this._map);

    this._markersLayer = window.L.layerGroup().addTo(this._map);
    this._aplicarTema(this._temaAtual);
  }

  _observarTema(signal) {
    document.addEventListener(
      "monitor:theme-change",
      (event) => {
        const novoTema = event?.detail?.theme === "dark" ? "dark" : "light";
        this._aplicarTema(novoTema);
      },
      { signal }
    );

    if (typeof MutationObserver !== "undefined") {
      this._themeObserver = new MutationObserver(() => {
        const temaDetectado = lerTemaAtual();
        if (temaDetectado !== this._temaAtual) {
          this._aplicarTema(temaDetectado);
        }
      });
      this._themeObserver.observe(document.documentElement, {
        attributes: true,
        attributeFilter: ["data-theme"],
      });
    }
  }

  _aplicarTema(tema) {
    this._temaAtual = tema === "dark" ? "dark" : "light";
    this.dataset.mapTheme = this._temaAtual;
    if (this._canvasEl) {
      this._canvasEl.classList.toggle("is-dark", this._temaAtual === "dark");
    }
    this._reestilizarCamadas();
  }

  _filtrosAtivos() {
    const topico = (this.getAttribute("topico") || "").trim();
    const severidade = (this.getAttribute("severidade") || "").trim().toUpperCase();
    return {
      topico,
      severidade,
      temFiltro: Boolean(topico || severidade),
    };
  }

  _criarTooltip(props) {
    const root = document.createElement("div");
    root.className = "mapa-tooltip";

    const nome = String(props?.nome || props?.codigo_ibge || "Território").trim();
    const uf = props?.sigla_uf && props.sigla_uf !== "BR" ? ` (${props.sigla_uf})` : "";

    const titulo = document.createElement("strong");
    titulo.className = "mapa-tooltip__titulo";
    titulo.textContent = `${nome}${uf}`;

    const resumo = document.createElement("span");
    resumo.className = "mapa-tooltip__meta";
    const ocorrTexto = pluralizar(props?.total_ocorrencias || 0, "registro", "registros");
    const alertasTexto = pluralizar(props?.total_alertas || 0, "alerta ativo", "alertas ativos");
    resumo.textContent = `${ocorrTexto} · ${alertasTexto}`;

    root.append(titulo, resumo);
    return root;
  }

  _estiloFeicao(feature) {
    const props = (feature && feature.properties) || {};
    const codigo = extrairCodigoTerritorio(props);
    const selecionado = Boolean(codigo && codigo === this._territorioSelecionado);
    const paleta = obterPaleta(this._temaAtual);
    const total = Number(props.total_ocorrencias) || 0;

    return {
      color: selecionado ? paleta.bordaSelecionada : paleta.borda,
      weight: selecionado ? 3 : 1.25,
      fillColor: corPorOcorrencias(total, this._temaAtual),
      fillOpacity: selecionado ? 0.72 : total > 0 ? 0.56 : 0.28,
    };
  }

  _estiloMarcador(regiao) {
    const codigo = extrairCodigoTerritorio(regiao);
    const selecionado = Boolean(codigo && codigo === this._territorioSelecionado);
    const paleta = obterPaleta(this._temaAtual);
    const metricas = this._obterMetricasMarcador(regiao);
    const total = Number(metricas.total_ocorrencias) || 0;
    const raio = Math.min(20, Math.max(6, Math.log10(total + 1) * 7.2));

    return {
      radius: raio,
      color: selecionado ? paleta.bordaSelecionada : paleta.bordaMarcador,
      weight: selecionado ? 3 : 1.4,
      fillColor: corPorOcorrencias(total, this._temaAtual),
      fillOpacity: total > 0 ? 0.85 : 0.45,
    };
  }

  _obterMetricasMarcador(regiao) {
    const { temFiltro } = this._filtrosAtivos();
    const codigo = extrairCodigoTerritorio(regiao);
    if (temFiltro && codigo && this._metricasFiltradasPorCodigo.has(codigo)) {
      return { ...regiao, ...this._metricasFiltradasPorCodigo.get(codigo) };
    }
    if (temFiltro) {
      return {
        ...regiao,
        total_ocorrencias: 0,
        total_alertas: 0,
      };
    }
    return regiao;
  }

  _reestilizarCamadas() {
    if (this._geoLayer && typeof this._geoLayer.setStyle === "function") {
      this._geoLayer.setStyle((feature) => this._estiloFeicao(feature));
    }
    if (this._markersLayer && typeof this._markersLayer.eachLayer === "function") {
      this._markersLayer.eachLayer((layer) => {
        const regiao = layer._monitorRegiao;
        if (!regiao) {
          return;
        }
        const estilo = this._estiloMarcador(regiao);
        if (typeof layer.setStyle === "function") {
          layer.setStyle(estilo);
        }
        if (typeof layer.setRadius === "function") {
          layer.setRadius(estilo.radius);
        }
      });
    }
  }

  _aoClicarTerritorio(props) {
    const codigoIbge = extrairCodigoTerritorio(props);
    if (!codigoIbge) {
      return;
    }

    const tipo = classificarTipoTerritorio(codigoIbge);
    const nome = String(props?.nome || codigoIbge).trim();
    const siglaUf = props?.sigla_uf ? String(props.sigla_uf).trim().toUpperCase() : "";
    const nivelGeografico = props?.nivel_geografico ? String(props.nivel_geografico).trim() : "";

    this._territorioSelecionado = codigoIbge;
    this.setAttribute("territorio-selecionado", codigoIbge);
    this._reestilizarCamadas();

    this.dispatchEvent(
      new CustomEvent("territorio-selecionado", {
        bubbles: true,
        detail: {
          codigoIbge,
          nome,
          siglaUf,
          nivelGeografico,
          tipo,
        },
      })
    );

    const { topico, severidade } = this._filtrosAtivos();
    const params = new URLSearchParams();
    if (topico) {
      params.set("topico", topico);
    }
    if (severidade) {
      params.set("severidade", severidade);
    }
    const qs = params.toString();
    const caminhoBase = "/partials/territorio/" + encodeURIComponent(codigoIbge);
    const urlParcial = qs ? `${caminhoBase}?${qs}` : caminhoBase;

    if (window.htmx && typeof window.htmx.ajax === "function") {
      window.htmx.ajax("GET", urlParcial, {
        target: "#territorio-drawer-body",
        swap: "innerHTML",
      });
    }
  }

  _renderizarMarcadores() {
    if (!this._map || !this._markersLayer || typeof window.L === "undefined") {
      return;
    }
    this._markersLayer.clearLayers();

    const coords = [];
    for (const regiao of this._regioes) {
      const codigo = extrairCodigoTerritorio(regiao);
      if (!codigo) {
        continue;
      }
      if (regiao.latitude === null || regiao.latitude === undefined) {
        continue;
      }
      if (regiao.longitude === null || regiao.longitude === undefined) {
        continue;
      }
      const lat = Number(regiao.latitude);
      const lon = Number(regiao.longitude);
      if (!Number.isFinite(lat) || !Number.isFinite(lon)) {
        continue;
      }

      const dadosTooltip = this._obterMetricasMarcador(regiao);
      const marker = window.L.circleMarker([lat, lon], this._estiloMarcador(regiao));
      marker._monitorRegiao = regiao;
      marker.bindTooltip(this._criarTooltip(dadosTooltip), { sticky: true });
      marker.on("click", () => this._aoClicarTerritorio(regiao));
      marker.addTo(this._markersLayer);
      coords.push([lat, lon]);
    }

    if (!this._mapaAjustadoInicialmente && !this._geoLayer && coords.length > 0) {
      const bounds = window.L.latLngBounds(coords);
      if (bounds.isValid()) {
        this._map.fitBounds(bounds.pad(0.2), { maxZoom: 6 });
        this._mapaAjustadoInicialmente = true;
      }
    }
  }

  _renderizarGeoJSON(payload) {
    if (!this._map || typeof window.L === "undefined") {
      return;
    }

    if (this._geoLayer) {
      this._map.removeLayer(this._geoLayer);
      this._geoLayer = null;
    }

    const features = Array.isArray(payload?.features) ? payload.features : [];
    this._metricasFiltradasPorCodigo.clear();

    for (const feicao of features) {
      const props = feicao?.properties;
      const codigo = extrairCodigoTerritorio(props);
      if (codigo && props) {
        this._metricasFiltradasPorCodigo.set(codigo, {
          total_ocorrencias: Number(props.total_ocorrencias) || 0,
          total_alertas: Number(props.total_alertas) || 0,
        });
      }
    }

    if (features.length > 0) {
      this._geoLayer = window.L.geoJSON(
        { type: "FeatureCollection", features },
        {
          style: (feature) => this._estiloFeicao(feature),
          onEachFeature: (feature, layer) => {
            const props = (feature && feature.properties) || {};
            layer.bindTooltip(this._criarTooltip(props), { sticky: true });
            layer.on("click", () => this._aoClicarTerritorio(props));
          },
        }
      ).addTo(this._map);

      // Preserva zoom e posição após a carga inicial
      if (!this._mapaAjustadoInicialmente) {
        const bounds = this._geoLayer.getBounds();
        if (bounds && bounds.isValid()) {
          this._map.fitBounds(bounds.pad(0.15));
          this._mapaAjustadoInicialmente = true;
        }
      }
    }

    // Mantém marcadores de centroides sincronizados com os filtros ativos
    if (this._regioes.length > 0) {
      this._renderizarMarcadores();
    }
  }

  async _carregarResumoRegional() {
    if (this._resumoController) {
      this._resumoController.abort();
    }
    const controller = new AbortController();
    this._resumoController = controller;

    try {
      const resp = await fetch("/api/v1/regioes/resumo", {
        method: "GET",
        headers: { Accept: "application/json" },
        signal: controller.signal,
      });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status}`);
      }
      const payload = await resp.json();
      if (!this._conectado || controller.signal.aborted) {
        return;
      }

      this._regioes = Array.isArray(payload?.regioes) ? payload.regioes : [];
      this._renderizarMarcadores();
    } catch (erro) {
      if (ehAbortError(erro)) {
        return;
      }
      this._definirStatus("Não foi possível carregar o resumo regional.", true);
    } finally {
      if (this._resumoController === controller) {
        this._resumoController = null;
      }
    }
  }

  async _carregarGeoJSON() {
    if (this._geojsonController) {
      this._geojsonController.abort();
    }
    const controller = new AbortController();
    this._geojsonController = controller;

    const { topico, severidade } = this._filtrosAtivos();
    const params = new URLSearchParams();
    if (topico) {
      params.set("topico", topico);
    }
    if (severidade) {
      params.set("severidade", severidade);
    }
    const qs = params.toString();
    const url = qs ? `/api/v1/mapa/geojson?${qs}` : "/api/v1/mapa/geojson";

    this._definirStatus("Atualizando mapa…", false);

    try {
      const resp = await fetch(url, {
        method: "GET",
        headers: { Accept: "application/json" },
        signal: controller.signal,
      });
      if (!resp.ok) {
        throw new Error(`HTTP ${resp.status}`);
      }
      const payload = await resp.json();
      if (!this._conectado || controller.signal.aborted) {
        return;
      }

      this._renderizarGeoJSON(payload);
      this._definirStatus("", false);
    } catch (erro) {
      if (ehAbortError(erro)) {
        return;
      }
      this._definirStatus("Não foi possível carregar as malhas do mapa.", true);
    } finally {
      if (this._geojsonController === controller) {
        this._geojsonController = null;
      }
    }
  }
}

if (!customElements.get("mapa-leaflet")) {
  customElements.define("mapa-leaflet", MapaLeaflet);
}
