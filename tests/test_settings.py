"""Tests for settings module."""

import os

import pytest

from datasight.exceptions import ConfigurationError
from datasight.settings import (
    Settings,
    _safe_int,
    capture_original_env,
    restore_original_env,
    _PROJECT_ENV_VARS,
)


class TestSafeInt:
    """Tests for _safe_int helper."""

    def test_valid_int(self):
        assert _safe_int("42", 0) == 42

    def test_empty_string_returns_default(self):
        assert _safe_int("", 99) == 99

    def test_invalid_string_returns_default(self):
        assert _safe_int("not-a-number", 123) == 123

    def test_whitespace_returns_default(self):
        assert _safe_int("  ", 5) == 5


class TestEnvIsolation:
    """Tests for capture_original_env and restore_original_env."""

    def test_capture_and_restore_preserves_shell_values(self):
        """Shell values should be restored after project switch."""
        # Simulate shell environment
        os.environ["ANTHROPIC_API_KEY"] = "shell_key"
        os.environ["DB_MODE"] = "duckdb"

        # Capture baseline
        capture_original_env()

        # Simulate loading project A's .env
        os.environ["ANTHROPIC_API_KEY"] = "project_a_key"
        os.environ["DB_MODE"] = "postgres"
        os.environ["POSTGRES_HOST"] = "localhost"

        # Restore should bring back shell values
        restore_original_env()

        assert os.environ.get("ANTHROPIC_API_KEY") == "shell_key"
        assert os.environ.get("DB_MODE") == "duckdb"
        assert os.environ.get("POSTGRES_HOST") is None  # Wasn't in shell

    def test_restore_removes_vars_not_in_baseline(self):
        """Vars added by project should be removed."""
        # Clear any existing values
        for var in ["NEW_PROJECT_VAR", "DB_PATH"]:
            os.environ.pop(var, None)

        capture_original_env()

        # Project adds new vars
        os.environ["DB_PATH"] = "/project/db.duckdb"

        restore_original_env()

        assert os.environ.get("DB_PATH") is None

    def test_project_secrets_dont_leak(self):
        """Secrets from project A shouldn't leak to project B."""
        # Start with no API key
        os.environ.pop("ANTHROPIC_API_KEY", None)
        capture_original_env()

        # Project A sets its key
        os.environ["ANTHROPIC_API_KEY"] = "secret_from_project_a"

        # Switch to project B (restore first)
        restore_original_env()

        # Project A's key should be gone
        assert os.environ.get("ANTHROPIC_API_KEY") is None

    def test_project_cost_and_cache_settings_dont_leak(self):
        """Project-specific cost/cache controls should be restored on switch."""
        for var in ("MAX_COST_USD_PER_TURN", "SQL_CACHE_MAX_BYTES"):
            os.environ.pop(var, None)
        capture_original_env()

        os.environ["MAX_COST_USD_PER_TURN"] = "none"
        os.environ["SQL_CACHE_MAX_BYTES"] = "0"

        restore_original_env()

        assert os.environ.get("MAX_COST_USD_PER_TURN") is None
        assert os.environ.get("SQL_CACHE_MAX_BYTES") is None

    @pytest.fixture(autouse=True)
    def cleanup_env(self):
        """Clean up env vars after each test."""
        yield
        for var in _PROJECT_ENV_VARS:
            os.environ.pop(var, None)


class TestSettingsFromEnv:
    """Tests for Settings.from_env()."""

    def test_shell_env_takes_precedence_over_dotenv(self, tmp_path, monkeypatch):
        """Shell-exported env vars should override .env file values by default.

        This is critical for allowing users to override project config via
        shell exports like: ANTHROPIC_MODEL=claude-sonnet datasight ask ...
        """
        # Create a .env file with specific values
        env_file = tmp_path / ".env"
        env_file.write_text(
            "ANTHROPIC_MODEL=model-from-dotenv\nLLM_PROVIDER=anthropic\nDB_MODE=sqlite\n",
            encoding="utf-8",
        )

        # Simulate shell-exported env var (set BEFORE loading .env)
        monkeypatch.setenv("ANTHROPIC_MODEL", "model-from-shell")

        # Load settings from the .env file (default override=False)
        settings = Settings.from_env(env_file)

        # Shell value should win over .env value
        assert settings.llm.anthropic_model == "model-from-shell"
        # Values only in .env should still be loaded
        assert settings.database.mode == "sqlite"

    def test_dotenv_takes_precedence_with_override_true(self, tmp_path, monkeypatch):
        """With override=True, .env file values should override shell env vars.

        This is used for web app project switching where project config
        should take precedence over any baseline/shell values.
        """
        # Create a .env file with specific values
        env_file = tmp_path / ".env"
        env_file.write_text(
            "ANTHROPIC_MODEL=model-from-dotenv\nLLM_PROVIDER=anthropic\nDB_MODE=sqlite\n",
            encoding="utf-8",
        )

        # Simulate shell-exported env var (set BEFORE loading .env)
        monkeypatch.setenv("ANTHROPIC_MODEL", "model-from-shell")

        # Load settings with override=True
        settings = Settings.from_env(env_file, override=True)

        # .env value should win over shell value
        assert settings.llm.anthropic_model == "model-from-dotenv"
        assert settings.database.mode == "sqlite"

    def test_invalid_db_mode_raises_error(self, monkeypatch):
        """Invalid DB_MODE should raise ConfigurationError."""
        monkeypatch.setenv("DB_MODE", "postgress")  # typo

        with pytest.raises(ConfigurationError) as exc_info:
            Settings.from_env()

        assert "Invalid DB_MODE" in str(exc_info.value)
        assert "postgress" in str(exc_info.value)
        assert "duckdb, sqlite, postgres, flightsql" in str(exc_info.value)

    def test_local_alias_for_duckdb(self, monkeypatch):
        """'local' should be accepted as alias for 'duckdb'."""
        monkeypatch.setenv("DB_MODE", "local")
        monkeypatch.setenv("DB_PATH", "/tmp/test.db")

        settings = Settings.from_env()

        assert settings.database.mode == "duckdb"

    def test_safe_int_for_ports(self, monkeypatch):
        """Invalid port values should use defaults instead of crashing."""
        monkeypatch.setenv("PORT", "not-a-port")
        monkeypatch.setenv("POSTGRES_PORT", "also-invalid")

        settings = Settings.from_env()

        assert settings.app.port == 8084  # default
        assert settings.database.postgres_port == 5432  # default

    def test_defaults_applied(self):
        """Default values should be applied when env vars not set."""
        # Use a clean environment
        settings = Settings.from_env()

        assert settings.llm.provider == "anthropic"
        assert settings.database.mode == "duckdb"
        assert settings.app.port == 8084
        assert settings.app.show_provenance is False

    def test_show_provenance_from_env(self, monkeypatch):
        monkeypatch.setenv("SHOW_PROVENANCE", "true")

        settings = Settings.from_env()

        assert settings.app.show_provenance is True

    def test_street_basemap_is_off_unless_enabled(self, monkeypatch):
        monkeypatch.delenv("STREET_BASEMAP", raising=False)
        assert Settings.from_env().app.street_basemap is False
        monkeypatch.setenv("STREET_BASEMAP", "true")
        assert Settings.from_env().app.street_basemap is True

    @pytest.fixture(autouse=True)
    def clean_env(self, monkeypatch):
        """Ensure clean env for each test."""
        for var in _PROJECT_ENV_VARS:
            monkeypatch.delenv(var, raising=False)


class TestSecondOpinionLlmSettings:
    """The second-opinion model the web UI can ask for a second opinion."""

    def test_off_by_default(self):
        assert Settings.from_mapping({}).second_opinion_llm is None

    def test_model_only_uses_primary_provider_and_keys(self):
        settings = Settings.from_mapping(
            {
                "ANTHROPIC_API_KEY": "key",
                "ANTHROPIC_MODEL": "primary",
                "SECOND_OPINION_MODEL": "second-model",
            }
        )
        second = settings.second_opinion_llm
        assert second is not None
        assert (second.provider, second.model, second.api_key) == (
            "anthropic",
            "second-model",
            "key",
        )
        assert settings.llm.model == "primary"

    def test_other_provider_uses_its_configured_model(self):
        settings = Settings.from_mapping(
            {
                "OPENAI_API_KEY": "okey",
                "OPENAI_MODEL": "gpt-x",
                "SECOND_OPINION_LLM_PROVIDER": "openai",
            }
        )
        second = settings.second_opinion_llm
        assert second is not None
        assert (second.provider, second.model, second.api_key) == ("openai", "gpt-x", "okey")
        assert settings.llm.provider == "anthropic"

    def test_invalid_provider(self):
        with pytest.raises(ConfigurationError, match="SECOND_OPINION_LLM_PROVIDER"):
            Settings.from_mapping({"SECOND_OPINION_LLM_PROVIDER": "nope"})
