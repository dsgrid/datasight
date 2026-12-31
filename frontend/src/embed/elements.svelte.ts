/**
 * Custom elements that draw datasight's results in the page of another application:
 * `<datasight-chart>`, `<datasight-table>` and `<datasight-dashboard>`. They need no datasight server. Each has
 * a shadow root, so its styles and those of the page do not affect each other. Only
 * the design tokens of `app.css`, which are CSS variables, come in from the page.
 */
import maplibreCss from "maplibre-gl/dist/maplibre-gl.css?inline";
import { mount, unmount } from "svelte";
import appCss from "../app.css?inline";
import TableResult from "$lib/components/TableResult.svelte";
import {
  applyDashboardData,
  dashboardData,
  rerunDashboardCards,
  setDashboardHost,
  type DashboardData,
  type DashboardHost,
} from "$lib/api/dashboard";
import EmbedChart from "./EmbedChart.svelte";
import EmbedDashboard from "./EmbedDashboard.svelte";

export { dashboardPage } from "./dashboardPage";

function styleSheet(css: string): CSSStyleSheet {
  const sheet = new CSSStyleSheet();
  sheet.replaceSync(css);
  return sheet;
}

const sheets = [
  styleSheet(appCss),
  styleSheet(maplibreCss),
  styleSheet(":host { display: block } :host([hidden]) { display: none }"),
  // `app.css` sets both to 0 outside of a layer, which wins over the utilities of Tailwind.
  styleSheet("* { margin: revert-layer; padding: revert-layer }"),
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

  /** False while the properties from before this script are taken over */
  protected get isShown(): boolean {
    return this.#view !== null;
  }

  /** Mount the component. Its props are getters, so that it follows changes. */
  protected abstract render(target: HTMLElement): Record<string, unknown>;

  connectedCallback(): void {
    // A property that the page set before this script had loaded hides our accessor.
    for (const name of ["spec", "html", "host", "data"]) {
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
  static observedAttributes = ["html", "filename", "no-csv", "data-theme"];
  #html = $state("");
  #filename = $state<string | undefined>();
  #csv = $state(true);

  get html(): string {
    return this.#html;
  }

  set html(value: string) {
    this.#html = value;
  }

  protected attributeChanged(name: string, value: string | null): void {
    if (name === "html") this.html = value ?? "";
    if (name === "filename") this.#filename = value ?? undefined;
    if (name === "no-csv") this.#csv = value === null;
  }

  protected render(target: HTMLElement): Record<string, unknown> {
    const html = () => this.#html;
    const title = () => this.#filename;
    const csv = () => this.#csv;
    return mount(TableResult, {
      target,
      props: {
        get html() {
          return html();
        },
        get title() {
          return title();
        },
        get csv() {
          return csv();
        },
      },
    });
  }
}

/**
 * A dashboard of charts, maps, tables and notes. The page keeps it and runs its queries,
 * as `host` says. Without a host, it can only be read. A page can have one.
 */
export class DatasightDashboard extends DatasightElement {
  static observedAttributes = ["data-theme"];
  #host: DashboardHost | null = null;
  #data: DashboardData = { items: [], columns: 0 };

  get host(): DashboardHost | null {
    return this.#host;
  }

  set host(value: DashboardHost | null) {
    this.#host = value;
    if (this.isShown) this.#run();
  }

  /** With what the user has changed since */
  get data(): DashboardData {
    return this.isShown ? ($state.snapshot(dashboardData()) as DashboardData) : this.#data;
  }

  /** Cards with SQL and without `html` or `render_plotly_spec` run at once. */
  set data(value: DashboardData) {
    this.#data = value;
    if (this.isShown) this.#open();
  }

  disconnectedCallback(): void {
    // It may only move to another place.
    this.#data = this.data;
    super.disconnectedCallback();
  }

  #open(): void {
    applyDashboardData(this.#data);
    this.#run();
  }

  #run(): void {
    setDashboardHost(this.#host && plain(this.#host));
    void rerunDashboardCards(undefined, { missing: true });
  }

  protected attributeChanged(): void {}

  protected render(target: HTMLElement): Record<string, unknown> {
    this.#open();
    return mount(EmbedDashboard, { target });
  }
}

/** The page gets plain objects, and not the proxies of Svelte, which cannot be cloned. */
function plain(host: DashboardHost): DashboardHost {
  return {
    save: (data) => host.save($state.snapshot(data) as DashboardData),
    clear: host.clear && (() => host.clear!()),
    runCard: (item, filters) =>
      host.runCard($state.snapshot(item) as typeof item, $state.snapshot(filters) as typeof filters),
    filterValues:
      host.filterValues &&
      ((column, data, allowed) =>
        host.filterValues!(column, $state.snapshot(data) as DashboardData, allowed)),
    export: host.export && ((data) => host.export!($state.snapshot(data) as DashboardData)),
  };
}

// A page may load this twice.
if (!customElements.get("datasight-chart")) {
  customElements.define("datasight-chart", DatasightChart);
  customElements.define("datasight-table", DatasightTable);
  customElements.define("datasight-dashboard", DatasightDashboard);
}
