/**
 * Custom elements that draw datasight's results in the page of another application:
 * `<datasight-chart>` and `<datasight-table>`. They need no datasight server. Each has
 * a shadow root, so its styles and those of the page do not affect each other. Only
 * the design tokens of `app.css`, which are CSS variables, come in from the page.
 */
import maplibreCss from "maplibre-gl/dist/maplibre-gl.css?inline";
import { mount, unmount } from "svelte";
import appCss from "../app.css?inline";
import TableResult from "$lib/components/TableResult.svelte";
import EmbedChart from "./EmbedChart.svelte";

function styleSheet(css: string): CSSStyleSheet {
  const sheet = new CSSStyleSheet();
  sheet.replaceSync(css);
  return sheet;
}

const sheets = [
  styleSheet(appCss),
  styleSheet(maplibreCss),
  styleSheet(":host { display: block } :host([hidden]) { display: none }"),
];

// Browsers ignore @property in a shadow root, and Tailwind's borders and shadows need
// theirs. All of them are named --tw-*.
document.adoptedStyleSheets.push(
  styleSheet((appCss.match(/@property[^{]+\{[^}]*\}/g) ?? []).join("\n")),
);

abstract class DatasightElement extends HTMLElement {
  #view: Record<string, unknown> | null = null;
  #themeObserver = new MutationObserver(() => this.#syncTheme());
  #root = document.createElement("div");

  constructor() {
    super();
    const shadow = this.attachShadow({ mode: "open" });
    shadow.adoptedStyleSheets = sheets;
    this.#root.style.cssText = "height:100%;color:var(--text);font-family:var(--font-family-sans)";
    shadow.append(this.#root);
  }

  /** Mount the component. Its props are getters, so that it follows changes. */
  protected abstract render(target: HTMLElement): Record<string, unknown>;

  connectedCallback(): void {
    // A property that the page set before this script had loaded hides our accessor.
    for (const name of ["spec", "html"]) {
      if (name in Object.getPrototypeOf(this) && Object.hasOwn(this, name)) {
        const own = this as Record<string, unknown>;
        const value = own[name];
        delete own[name];
        own[name] = value;
      }
    }
    this.#syncTheme();
    this.#themeObserver.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme"],
    });
    this.#view = this.render(this.#root);
  }

  disconnectedCallback(): void {
    this.#themeObserver.disconnect();
    if (this.#view) void unmount(this.#view);
    this.#view = null;
  }

  /**
   * Selectors in the shadow root cannot see the theme of the page. The tokens take it from
   * this element, where the page can still override them, and all other rules from the root.
   */
  #syncTheme(): void {
    const theme = document.documentElement.getAttribute("data-theme") || "light";
    this.#root.dataset.theme = theme;
    if (this.dataset.theme !== theme) this.dataset.theme = theme;
  }

  attributeChangedCallback(name: string, _old: string | null, value: string | null): void {
    // Libraries that update a page in place remove attributes that they do not know.
    if (name === "data-theme" && this.isConnected) this.#syncTheme();
    else this.attributeChanged(name, value);
  }

  protected abstract attributeChanged(name: string, value: string | null): void;
}

/** A Plotly chart or a deck.gl map, from a spec that has its data. */
export class DatasightChart extends DatasightElement {
  static observedAttributes = ["spec", "data-theme"];
  #spec = $state.raw<unknown>(null);

  get spec(): unknown {
    return this.#spec;
  }

  set spec(value: unknown) {
    this.#spec = value;
  }

  protected attributeChanged(name: string, value: string | null): void {
    if (name === "spec") this.spec = value ? JSON.parse(value) : null;
  }

  protected render(target: HTMLElement): Record<string, unknown> {
    const spec = () => this.#spec;
    return mount(EmbedChart, {
      target,
      props: {
        get spec() {
          return spec();
        },
      },
    });
  }
}

/** A table that can be sorted, filtered and downloaded, from the HTML of a `<table>`. */
export class DatasightTable extends DatasightElement {
  static observedAttributes = ["html", "filename", "data-theme"];
  #html = $state("");
  #filename = $state<string | undefined>();

  get html(): string {
    return this.#html;
  }

  set html(value: string) {
    this.#html = value;
  }

  protected attributeChanged(name: string, value: string | null): void {
    if (name === "html") this.html = value ?? "";
    if (name === "filename") this.#filename = value ?? undefined;
  }

  protected render(target: HTMLElement): Record<string, unknown> {
    const html = () => this.#html;
    const title = () => this.#filename;
    return mount(TableResult, {
      target,
      props: {
        get html() {
          return html();
        },
        get title() {
          return title();
        },
      },
    });
  }
}

// A page may load this twice.
if (!customElements.get("datasight-chart")) {
  customElements.define("datasight-chart", DatasightChart);
  customElements.define("datasight-table", DatasightTable);
}
