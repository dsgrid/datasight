"""
Centralized configuration for datasight.

Provides a single source of truth for all configuration values,
with support for environment variables and .env files.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from pathlib import Path
from collections.abc import Mapping
from typing import Literal, cast

from dotenv import dotenv_values, load_dotenv

from datasight.exceptions import ConfigurationError
from datasight.runner import DEFAULT_SPARK_MAX_RESULT_BYTES


def _safe_int(value: str, default: int) -> int:
    """Parse an integer from a string, returning default if empty or invalid."""
    if not value:
        return default
    try:
        return int(value)
    except ValueError:
        return default


def _safe_optional_float(value: str, default: float | None) -> float | None:
    """Parse a float from a string, returning default if empty or invalid.

    An explicit ``"none"`` / ``"off"`` / ``"disabled"`` value (case-insensitive)
    returns ``None`` to disable the associated feature.
    """
    if not value:
        return default
    if value.strip().lower() in {"none", "off", "disabled"}:
        return None
    try:
        return float(value)
    except ValueError:
        return default


def _safe_float(value: str, default: float) -> float:
    """Parse a float from a string, returning default if empty or invalid."""
    if not value:
        return default
    try:
        return float(value)
    except ValueError:
        return default


# All env vars that can be set in a project's .env file.
# These are restored to their original shell values before loading each project.
_PROJECT_ENV_VARS = [
    # Database settings
    "DB_MODE",
    "DB_PATH",
    "FLIGHT_SQL_URI",
    "FLIGHT_SQL_TOKEN",
    "FLIGHT_SQL_USERNAME",
    "FLIGHT_SQL_PASSWORD",
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_DATABASE",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_URL",
    "POSTGRES_SSLMODE",
    "SPARK_REMOTE",
    "SPARK_TOKEN",
    "SPARK_MAX_RESULT_BYTES",
    # LLM settings
    "LLM_PROVIDER",
    "LLM_TIMEOUT",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_MODEL",
    "ANTHROPIC_BASE_URL",
    "OLLAMA_BASE_URL",
    "OLLAMA_MODEL",
    "OPENAI_API_KEY",
    "OPENAI_MODEL",
    "OPENAI_BASE_URL",
    # Second-opinion LLM ("Ask another model")
    "SECOND_OPINION_LLM_PROVIDER",
    "SECOND_OPINION_MODEL",
    # App settings
    "PORT",
    "LOG_QUERIES",
    "QUERY_LOG_ENABLED",
    "CONFIRM_SQL",
    "EXPLAIN_SQL",
    "CLARIFY_SQL",
    "SHOW_PROVENANCE",
    "STREET_BASEMAP",
    "QUERY_LOG_PATH",
    "SQL_CACHE_MAX_BYTES",
    "MAX_COST_USD_PER_TURN",
    "MAX_OUTPUT_TOKENS",
    # Project-specific file paths
    "SCHEMA_DESCRIPTION_PATH",
    "EXAMPLE_QUERIES_PATH",
    # Schema include-link resolver
    "SCHEMA_INCLUDE_MAX_BYTES",
    "SCHEMA_INCLUDE_ALLOW_PRIVATE_HOSTS",
]

# Captured after root .env is loaded - the baseline environment that projects
# should restore to when switching. Populated by capture_original_env().
_original_env: dict[str, str] = {}


def global_env_path() -> Path:
    """Return the path to the user-global ``.env`` file.

    Honors ``XDG_CONFIG_HOME`` and falls back to ``~/.config/datasight/.env``.
    The file is not required to exist.
    """
    xdg = os.environ.get("XDG_CONFIG_HOME")
    base = Path(xdg) if xdg else Path.home() / ".config"
    return base / "datasight" / ".env"


def load_global_env(*, override: bool = False) -> bool:
    """Load the user-global ``.env`` file (e.g. ``~/.config/datasight/.env``).

    Intended for storing API keys/tokens that span projects. Returns True if
    the file exists and was loaded, False otherwise.
    """
    path = global_env_path()
    if not path.exists():
        return False
    load_dotenv(path, override=override)
    return True


def env_with_dotenv(env_path: str | Path | None, *, override: bool) -> dict[str, str]:
    """``os.environ`` merged with a ``.env`` file, without changing ``os.environ``.

    With ``override``, the file's values win (project config over the shell's);
    without it, the shell's do.
    """
    values = (
        {k: v for k, v in dotenv_values(env_path).items() if v is not None} if env_path else {}
    )
    return {**os.environ, **values} if override else {**values, **os.environ}


def capture_original_env() -> None:
    """Capture the current environment as the baseline for project switching.

    Call this AFTER loading both the user-global ``.env`` and any root
    ``.env`` file, but BEFORE loading any project-specific ``.env`` files.
    The captured snapshot becomes the baseline that restore_original_env()
    restores to — so global API keys persist across project switches while
    project-specific overrides are dropped.
    """
    global _original_env
    _original_env = {var: os.environ[var] for var in _PROJECT_ENV_VARS if var in os.environ}


def restore_original_env() -> None:
    """Restore project-related env vars to their baseline values.

    Call this before loading a new project's .env to prevent settings
    from leaking between projects. Vars that were in the baseline are
    restored; vars that weren't are removed.
    """
    for var in _PROJECT_ENV_VARS:
        if var in _original_env:
            os.environ[var] = _original_env[var]
        else:
            os.environ.pop(var, None)


# Keep this Literal in sync with ``datasight.llm.SUPPORTED_PROVIDERS``. The
# runtime validation below is driven by ``SUPPORTED_PROVIDERS``; this Literal
# exists only for static typing and must be updated by hand when a provider
# is added or removed (Python can't derive Literals from a runtime set).
LLMProvider = Literal["anthropic", "ollama", "openai"]
DBMode = Literal["duckdb", "sqlite", "postgres", "flightsql", "spark"]

# Mapping from database mode to SQL dialect for query generation
DB_MODE_TO_DIALECT: dict[str, str] = {
    "duckdb": "duckdb",
    "sqlite": "sqlite",
    "postgres": "postgres",
    "flightsql": "duckdb",  # Flight SQL uses DuckDB dialect
    "spark": "spark",
}


@dataclass
class LLMSettings:
    """Settings for LLM providers."""

    provider: LLMProvider = "anthropic"

    # Anthropic settings
    anthropic_api_key: str = ""
    anthropic_model: str = "claude-haiku-5-5"
    anthropic_base_url: str | None = None

    # Ollama settings
    ollama_base_url: str = "http://localhost:11434/v1"
    ollama_model: str = "qwen2.5:7b"

    # OpenAI settings
    openai_api_key: str = ""
    openai_model: str = "gpt-6-luna"
    openai_base_url: str = "https://api.openai.com/v1"

    # Per-request HTTP timeout (seconds).
    timeout: float = 120.0

    @property
    def model(self) -> str:
        """Get the model name for the current provider."""
        match self.provider:
            case "ollama":
                return self.ollama_model
            case "openai":
                return self.openai_model
            case _:
                return self.anthropic_model

    @property
    def api_key(self) -> str:
        """Get the API key for the current provider."""
        match self.provider:
            case "ollama":
                return "ollama"
            case "openai":
                return self.openai_api_key
            case _:
                return self.anthropic_api_key

    @property
    def base_url(self) -> str | None:
        """Get the base URL for the current provider."""
        match self.provider:
            case "ollama":
                return self.ollama_base_url
            case "openai":
                return self.openai_base_url
            case _:
                return self.anthropic_base_url


def second_opinion_llm_settings(llm: LLMSettings, env: Mapping[str, str]) -> LLMSettings | None:
    """The second-opinion LLM: ``llm`` with SECOND_OPINION_LLM_PROVIDER / SECOND_OPINION_MODEL applied.

    API keys and base URLs are shared with the primary model's per-provider
    settings. Returns None when neither variable is set.
    """
    from datasight.llm import SUPPORTED_PROVIDERS

    provider = env.get("SECOND_OPINION_LLM_PROVIDER", "").strip()
    model = env.get("SECOND_OPINION_MODEL", "").strip()
    if not provider and not model:
        return None
    provider = provider or llm.provider
    if provider not in SUPPORTED_PROVIDERS:
        valid = ", ".join(sorted(SUPPORTED_PROVIDERS))
        msg = f"Invalid SECOND_OPINION_LLM_PROVIDER: {provider!r}. Valid providers: {valid}"
        raise ConfigurationError(msg)
    second = replace(llm, provider=cast("LLMProvider", provider))
    if model:
        setattr(second, f"{provider}_model", model)
    return second


@dataclass
class DatabaseSettings:
    """Settings for database connections."""

    mode: DBMode = "duckdb"
    path: str = "database.duckdb"

    # Flight SQL settings
    flight_uri: str = "grpc://localhost:31337"
    flight_token: str | None = None
    flight_username: str | None = None
    flight_password: str | None = None

    # PostgreSQL settings
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_database: str = ""
    postgres_user: str = ""
    postgres_password: str = ""
    postgres_url: str = ""
    postgres_sslmode: str = "prefer"

    # Spark Connect settings
    spark_remote: str = "sc://localhost:15002"
    spark_token: str | None = None
    spark_max_result_bytes: int = DEFAULT_SPARK_MAX_RESULT_BYTES

    @property
    def sql_dialect(self) -> str:
        """Get the SQL dialect for the current mode."""
        return DB_MODE_TO_DIALECT.get(self.mode, "duckdb")


@dataclass
class AppSettings:
    """Application-level settings."""

    port: int = 8084
    confirm_sql: bool = False
    explain_sql: bool = False
    clarify_sql: bool = True
    show_provenance: bool = False
    # Off by default: the tile requests tell CARTO which area a map shows.
    street_basemap: bool = False
    max_history_pairs: int = 10
    response_cache_max: int = 100
    sql_cache_max_bytes: int = 1 << 30  # 1 GiB; 0 disables
    max_cost_usd_per_turn: float | None = 1.0  # None disables the per-turn LLM cost budget
    # Output-token budget per LLM call; None means the provider's default.
    max_output_tokens: int | None = None


@dataclass
class Settings:
    """Root settings container."""

    llm: LLMSettings = field(default_factory=LLMSettings)
    database: DatabaseSettings = field(default_factory=DatabaseSettings)
    app: AppSettings = field(default_factory=AppSettings)
    # Second model the web UI can re-ask a question with; None when not configured.
    second_opinion_llm: LLMSettings | None = None

    @classmethod
    def from_env(cls, env_path: str | Path | None = None, *, override: bool = False) -> Settings:
        """Load settings from environment variables.

        Parameters
        ----------
        env_path:
            Optional path to a .env file. If provided, it will be loaded
            before reading environment variables.
        override:
            If False (default), existing env vars (e.g. shell exports) take
            precedence over .env file values - use for CLI commands where
            users may want to override project config via shell.
            If True, .env file values override existing env vars - use for
            web app project switching where project config should win.

        Returns
        -------
        A Settings instance populated from the environment.
        """
        if env_path:
            load_dotenv(env_path, override=override)
        return cls.from_mapping(os.environ)

    @classmethod
    def from_mapping(cls, env: Mapping[str, str]) -> Settings:
        """Build settings from ``env`` (e.g. :func:`env_with_dotenv`) without reading ``os.environ``."""
        # Validate LLM provider against the factory's registry so both sides
        # stay in sync. ``cast`` is safe after the membership check above:
        # the raw string matches one of the ``LLMProvider`` literal values.
        from datasight.llm import SUPPORTED_PROVIDERS

        llm_provider_raw = env.get("LLM_PROVIDER", "anthropic")
        if llm_provider_raw == "github":
            msg = (
                "LLM_PROVIDER=github is no longer supported: datasight dropped "
                "GitHub Models. Set LLM_PROVIDER to anthropic, openai, or ollama."
            )
            raise ConfigurationError(msg)
        if llm_provider_raw not in SUPPORTED_PROVIDERS:
            valid_providers = ", ".join(sorted(SUPPORTED_PROVIDERS))
            msg = f"Invalid LLM_PROVIDER: {llm_provider_raw!r}. Valid providers: {valid_providers}"
            raise ConfigurationError(msg)
        llm_provider = cast("LLMProvider", llm_provider_raw)

        # Normalize DB_MODE (accept 'local' as alias for 'duckdb')
        db_mode_raw = env.get("DB_MODE", "duckdb")
        match db_mode_raw:
            case "local" | "duckdb":
                db_mode: DBMode = "duckdb"
            case "sqlite":
                db_mode = "sqlite"
            case "postgres":
                db_mode = "postgres"
            case "flightsql":
                db_mode = "flightsql"
            case "spark":
                db_mode = "spark"
            case _:
                valid_modes = "duckdb, sqlite, postgres, flightsql, spark"
                msg = f"Invalid DB_MODE: {db_mode_raw!r}. Valid modes: {valid_modes}"
                raise ConfigurationError(msg)

        llm = LLMSettings(
            provider=llm_provider,
            anthropic_api_key=env.get("ANTHROPIC_API_KEY", ""),
            anthropic_model=env.get("ANTHROPIC_MODEL", "claude-haiku-5-5"),
            anthropic_base_url=env.get("ANTHROPIC_BASE_URL"),
            ollama_base_url=env.get("OLLAMA_BASE_URL", "http://localhost:11434/v1"),
            ollama_model=env.get("OLLAMA_MODEL", "qwen2.5:7b"),
            openai_api_key=env.get("OPENAI_API_KEY", ""),
            openai_model=env.get("OPENAI_MODEL", "gpt-6-luna"),
            openai_base_url=env.get("OPENAI_BASE_URL", "https://api.openai.com/v1"),
            timeout=_safe_float(env.get("LLM_TIMEOUT", ""), 120.0),
        )
        return cls(
            llm=llm,
            second_opinion_llm=second_opinion_llm_settings(llm, env),
            database=DatabaseSettings(
                mode=db_mode,
                path=env.get("DB_PATH", "database.duckdb"),
                flight_uri=env.get("FLIGHT_SQL_URI", "grpc://localhost:31337"),
                flight_token=env.get("FLIGHT_SQL_TOKEN"),
                flight_username=env.get("FLIGHT_SQL_USERNAME"),
                flight_password=env.get("FLIGHT_SQL_PASSWORD"),
                postgres_host=env.get("POSTGRES_HOST", "localhost"),
                postgres_port=_safe_int(env.get("POSTGRES_PORT", ""), 5432),
                postgres_database=env.get("POSTGRES_DATABASE", ""),
                postgres_user=env.get("POSTGRES_USER", ""),
                postgres_password=env.get("POSTGRES_PASSWORD", ""),
                postgres_url=env.get("POSTGRES_URL", ""),
                postgres_sslmode=env.get("POSTGRES_SSLMODE", "prefer"),
                spark_remote=env.get("SPARK_REMOTE", "sc://localhost:15002"),
                spark_token=env.get("SPARK_TOKEN") or None,
                spark_max_result_bytes=_safe_int(
                    env.get("SPARK_MAX_RESULT_BYTES", ""),
                    DEFAULT_SPARK_MAX_RESULT_BYTES,
                ),
            ),
            app=AppSettings(
                port=_safe_int(env.get("PORT", ""), 8084),
                confirm_sql=env.get("CONFIRM_SQL", "").lower() in ("1", "true", "yes"),
                explain_sql=env.get("EXPLAIN_SQL", "").lower() in ("1", "true", "yes"),
                clarify_sql=env.get("CLARIFY_SQL", "1").lower() not in ("0", "false", "no"),
                show_provenance=env.get("SHOW_PROVENANCE", "").lower() in ("1", "true", "yes"),
                street_basemap=env.get("STREET_BASEMAP", "").lower() in ("1", "true", "yes"),
                sql_cache_max_bytes=_safe_int(env.get("SQL_CACHE_MAX_BYTES", ""), 1 << 30),
                max_cost_usd_per_turn=_safe_optional_float(
                    env.get("MAX_COST_USD_PER_TURN", ""), 1.0
                ),
                max_output_tokens=_safe_int(env.get("MAX_OUTPUT_TOKENS", ""), 0) or None,
            ),
        )

    def validate(self) -> list[str]:
        """Validate settings and return a list of error messages (empty if valid)."""
        errors: list[str] = []

        # Check LLM API key
        if self.llm.provider == "anthropic" and not self.llm.anthropic_api_key:
            errors.append("ANTHROPIC_API_KEY is not set")
        elif self.llm.provider == "openai" and not self.llm.openai_api_key:
            errors.append("OPENAI_API_KEY is not set")

        # Check database path for file-based databases
        if self.database.mode in ("duckdb", "sqlite"):
            if not self.database.path:
                errors.append("DB_PATH is not set")

        return errors
