/**
 * Web Component <theme-toggle> em Light DOM.
 *
 * Alterna entre tema claro editorial ("light", padrão) e modo escuro ("dark"),
 * persistindo a preferência em localStorage sob a chave "monitor-theme".
 *
 * Regras de segurança e resiliência:
 * - Zero Shadow DOM (usa tokens CSS globais).
 * - Construção segura de DOM via createElement + textContent (sem injeção de HTML bruto).
 * - Idempotente em connectedCallback() para suportar swaps HTMX sem duplicar filhos.
 * - Limpeza determinística de listeners via AbortController em disconnectedCallback().
 */

const STORAGE_KEY = "monitor-theme";
const TEMA_PADRAO = "light";
const TEMAS_VALIDOS = new Set(["light", "dark"]);

function lerTemaPersistido() {
  try {
    const salvo = window.localStorage.getItem(STORAGE_KEY);
    if (salvo && TEMAS_VALIDOS.has(salvo)) {
      return salvo;
    }
  } catch {
    // Fallback silencioso caso localStorage esteja indisponível (modo privado restrito)
  }

  const temaAtual = document.documentElement.dataset.theme;
  return temaAtual && TEMAS_VALIDOS.has(temaAtual) ? temaAtual : TEMA_PADRAO;
}

function aplicarTema(tema) {
  const normalizado = TEMAS_VALIDOS.has(tema) ? tema : TEMA_PADRAO;
  document.documentElement.dataset.theme = normalizado;
  try {
    window.localStorage.setItem(STORAGE_KEY, normalizado);
  } catch {
    // Ignora erros de cota/privacidade sem interromper a UI
  }
  return normalizado;
}

class ThemeToggle extends HTMLElement {
  constructor() {
    super();
    this._abortController = null;
    this._button = null;
    this._iconSpan = null;
    this._labelSpan = null;
  }

  connectedCallback() {
    if (this._abortController) {
      this._abortController.abort();
    }
    this._abortController = new AbortController();
    const { signal } = this._abortController;

    // Montagem idempotente: limpa nós anteriores antes de construir o botão
    this.replaceChildren();

    const botao = document.createElement("button");
    botao.type = "button";
    botao.className = "theme-toggle__btn";

    const icone = document.createElement("span");
    icone.className = "theme-toggle__icone";
    icone.setAttribute("aria-hidden", "true");

    const rotulo = document.createElement("span");
    rotulo.className = "theme-toggle__rotulo";

    botao.append(icone, rotulo);
    this.append(botao);

    this._button = botao;
    this._iconSpan = icone;
    this._labelSpan = rotulo;

    const temaInicial = lerTemaPersistido();
    document.documentElement.dataset.theme = temaInicial;
    this._sincronizarInterface(temaInicial);

    botao.addEventListener(
      "click",
      () => {
        const atual = document.documentElement.dataset.theme === "dark" ? "dark" : "light";
        const proximo = atual === "dark" ? "light" : "dark";
        const aplicado = aplicarTema(proximo);
        this._sincronizarInterface(aplicado);
        document.dispatchEvent(
          new CustomEvent("monitor:theme-change", { detail: { theme: aplicado } })
        );
      },
      { signal }
    );

    document.addEventListener(
      "monitor:theme-change",
      (event) => {
        const novoTema = event?.detail?.theme;
        if (novoTema && TEMAS_VALIDOS.has(novoTema)) {
          this._sincronizarInterface(novoTema);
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
  }

  _sincronizarInterface(tema) {
    if (!this._button || !this._iconSpan || !this._labelSpan) {
      return;
    }
    const ehEscuro = tema === "dark";
    this._button.setAttribute("aria-pressed", ehEscuro ? "true" : "false");
    this._button.setAttribute(
      "aria-label",
      ehEscuro ? "Alternar para tema claro editorial" : "Alternar para modo escuro"
    );
    this._iconSpan.textContent = ehEscuro ? "☀" : "☾";
    this._labelSpan.textContent = ehEscuro ? "Tema claro" : "Modo escuro";
  }
}

if (!customElements.get("theme-toggle")) {
  customElements.define("theme-toggle", ThemeToggle);
}
