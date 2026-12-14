/** Settings — query behavior toggles and LLM configuration. */

export interface LlmConfig {
  provider: string;
  model: string;
  base_url: string;
  has_api_key: boolean;
  connected: boolean;
  error?: string;
  env_keys?: Record<string, boolean>;
  env_models?: Record<string, string>;
  /** The second-opinion model the user can ask for a second opinion. */
  second_opinion?: { enabled: boolean; provider: string; model: string };
}

function createSettingsStore() {
  let confirmSql = $state(false);
  let explainSql = $state(false);
  let clarifySql = $state(false);
  let showCost = $state(true);
  let showProvenance = $state(false);
  let streetBasemap = $state(false);
  let llmConnected = $state(false);
  let llmConfig = $state<LlmConfig | null>(null);

  return {
    get confirmSql() {
      return confirmSql;
    },
    set confirmSql(v: boolean) {
      confirmSql = v;
    },
    get explainSql() {
      return explainSql;
    },
    set explainSql(v: boolean) {
      explainSql = v;
    },
    get clarifySql() {
      return clarifySql;
    },
    set clarifySql(v: boolean) {
      clarifySql = v;
    },
    get showCost() {
      return showCost;
    },
    set showCost(v: boolean) {
      showCost = v;
    },
    get showProvenance() {
      return showProvenance;
    },
    set showProvenance(v: boolean) {
      showProvenance = v;
    },
    get streetBasemap() {
      return streetBasemap;
    },
    set streetBasemap(v: boolean) {
      streetBasemap = v;
    },
    get llmConnected() {
      return llmConnected;
    },
    set llmConnected(v: boolean) {
      llmConnected = v;
    },
    get llmConfig() {
      return llmConfig;
    },
    set llmConfig(v: LlmConfig | null) {
      llmConfig = v;
    },

    applyFromApi(data: {
      confirm_sql: boolean;
      explain_sql: boolean;
      clarify_sql: boolean;
      show_cost: boolean;
      show_provenance?: boolean;
      street_basemap?: boolean;
    }) {
      confirmSql = data.confirm_sql;
      explainSql = data.explain_sql;
      clarifySql = data.clarify_sql;
      showCost = data.show_cost;
      showProvenance = data.show_provenance ?? false;
      streetBasemap = data.street_basemap ?? false;
    },
  };
}

export const settingsStore = createSettingsStore();
