/**
 * Web Component <glossario-popover> em Light DOM.
 *
 * Exibe explicações cidadãs para termos e ritos legislativos de forma acessível.
 * Atributos aceitos:
 * - termo: nome do termo legislativo exibido no gatilho e no título do popover.
 * - resumo: frase curta de resumo (opcional).
 * - explicacao: explicação cidadã completa (opcional).
 * - categoria: categoria do termo no glossário (opcional).
 *
 * Regras de segurança e resiliência:
 * - Zero Shadow DOM (herda tokens CSS globais).
 * - Construção segura de DOM via createElement + textContent (sem injeção de HTML bruto).
 * - Idempotente em connectedCallback() para suportar reconexões pós-swap HTMX.
 * - Limpeza completa de listeners globais em disconnectedCallback() via AbortController.
 */

let contadorPopover = 0;

class GlossarioPopover extends HTMLElement {
  constructor() {
    super();
    this._abortController = null;
    this._trigger = null;
    this._panel = null;
    this._aberto = false;
    this._panelId = "";
    this._textoOriginal = "";
  }

  connectedCallback() {
    if (this._abortController) {
      this._abortController.abort();
    }
    this._abortController = new AbortController();
    const { signal } = this._abortController;

    if (!this._textoOriginal) {
      this._textoOriginal = (this.textContent || "").trim();
    }

    const termo = (this.getAttribute("termo") || this._textoOriginal || "Termo legislativo").trim();
    const resumo = (this.getAttribute("resumo") || "").trim();
    const explicacao = (this.getAttribute("explicacao") || "").trim();
    const categoria = (this.getAttribute("categoria") || "").trim();

    if (!this._panelId) {
      contadorPopover += 1;
      this._panelId = `glossario-popover-painel-${contadorPopover}`;
    }

    // Montagem idempotente: evita duplicar nós caso reconectado após swap HTMX
    this.replaceChildren();

    const trigger = document.createElement("button");
    trigger.type = "button";
    trigger.className = "glossario-popover__trigger";
    trigger.setAttribute("aria-expanded", "false");
    trigger.setAttribute("aria-controls", this._panelId);
    trigger.textContent = termo;

    const painel = document.createElement("div");
    painel.id = this._panelId;
    painel.className = "glossario-popover__painel";
    painel.setAttribute("role", "region");
    painel.setAttribute("aria-label", `Explicação do termo ${termo}`);
    painel.hidden = true;

    const cabecalho = document.createElement("div");
    cabecalho.className = "glossario-popover__cabecalho";

    const tituloGrupo = document.createElement("div");
    const titulo = document.createElement("div");
    titulo.className = "glossario-popover__titulo";
    titulo.textContent = termo;
    tituloGrupo.append(titulo);

    if (categoria) {
      const catEl = document.createElement("span");
      catEl.className = "glossario-popover__categoria";
      catEl.textContent = categoria;
      tituloGrupo.append(catEl);
    }

    const btnFechar = document.createElement("button");
    btnFechar.type = "button";
    btnFechar.className = "glossario-popover__fechar";
    btnFechar.setAttribute("aria-label", `Fechar explicação de ${termo}`);
    btnFechar.textContent = "×";

    cabecalho.append(tituloGrupo, btnFechar);
    painel.append(cabecalho);

    if (resumo) {
      const pResumo = document.createElement("p");
      pResumo.className = "glossario-popover__resumo";
      pResumo.textContent = resumo;
      painel.append(pResumo);
    }

    if (explicacao) {
      const pExplicacao = document.createElement("p");
      pExplicacao.className = "glossario-popover__explicacao";
      pExplicacao.textContent = explicacao;
      painel.append(pExplicacao);
    } else if (!resumo) {
      const pFallback = document.createElement("p");
      pFallback.className = "glossario-popover__explicacao";
      pFallback.textContent = "Termo legislativo monitorado pela plataforma.";
      painel.append(pFallback);
    }

    this.append(trigger, painel);
    this._trigger = trigger;
    this._panel = painel;
    this._aberto = false;

    trigger.addEventListener(
      "click",
      (event) => {
        event.stopPropagation();
        if (this._aberto) {
          this.fechar(false);
        } else {
          this.abrir();
        }
      },
      { signal }
    );

    btnFechar.addEventListener(
      "click",
      (event) => {
        event.stopPropagation();
        this.fechar(true);
      },
      { signal }
    );

    document.addEventListener(
      "click",
      (event) => {
        if (this._aberto && !this.contains(event.target)) {
          this.fechar(false);
        }
      },
      { signal }
    );

    document.addEventListener(
      "keydown",
      (event) => {
        if (this._aberto && event.key === "Escape") {
          event.preventDefault();
          this.fechar(true);
        }
      },
      { signal }
    );

    document.addEventListener(
      "monitor:glossario-open",
      (event) => {
        if (this._aberto && event?.detail?.source !== this) {
          this.fechar(false);
        }
      },
      { signal }
    );
  }

  disconnectedCallback() {
    if (this._abortController) {
      this._abortController.abort();
      this._abortController = null;
    }
    this._aberto = false;
  }

  abrir() {
    if (!this._trigger || !this._panel) {
      return;
    }
    document.dispatchEvent(
      new CustomEvent("monitor:glossario-open", { detail: { source: this } })
    );
    this._aberto = true;
    this._panel.hidden = false;
    this._trigger.setAttribute("aria-expanded", "true");
  }

  fechar(retornarFoco) {
    if (!this._trigger || !this._panel) {
      return;
    }
    this._aberto = false;
    this._panel.hidden = true;
    this._trigger.setAttribute("aria-expanded", "false");
    if (retornarFoco) {
      this._trigger.focus();
    }
  }
}

if (!customElements.get("glossario-popover")) {
  customElements.define("glossario-popover", GlossarioPopover);
}
