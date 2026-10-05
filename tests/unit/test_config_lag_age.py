"""Unit tests for the lag-age watermark history settings in `config.py`."""

from __future__ import annotations

from pathlib import Path

import pytest

from backlog_drain_exporter.config import ConfigError, lag_age_history_entry_bound, load_settings


@pytest.fixture
def base_env(tmp_path: Path) -> dict[str, str]:
    files = {}
    for name in ("cert.pem", "key.pem", "ca.pem"):
        (tmp_path / name).write_text("placeholder")
        files[name] = str(tmp_path / name)
    return {
        "CLUSTER_NAME": "prod-east",
        "METRICS_HOST": "metrics.internal",
        "METRICS_TLS_CERT_FILE": files["cert.pem"],
        "METRICS_TLS_KEY_FILE": files["key.pem"],
        "METRICS_CLIENT_CA_FILE": files["ca.pem"],
        "PROBE_HOST": "probe.internal",
    }


def test_history_defaults_are_one_hour_fine_fifteen_minute_steps_twelve_hours(
    base_env: dict[str, str],
) -> None:
    settings = load_settings(base_env)

    assert settings.lag_age_fine_history_seconds == 3600
    assert settings.lag_age_coarse_step_seconds == 900
    assert settings.lag_age_max_history_seconds == 43200


def test_entry_bound_at_defaults_is_331() -> None:
    # 240 fine entries + 2 per coarse step over the remaining 11 h + 3.
    assert lag_age_history_entry_bound(15, 3600, 900, 43200) == 331


def test_entry_bound_rounds_partial_steps_up() -> None:
    assert lag_age_history_entry_bound(7, 100, 50, 125) == 15 + 2 * 1 + 3


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"LAG_AGE_FINE_HISTORY_SECONDS": "59"}, "LAG_AGE_FINE_HISTORY_SECONDS"),
        ({"LAG_AGE_FINE_HISTORY_SECONDS": "50000"}, "FINE_HISTORY_SECONDS.*MAX_HISTORY"),
        ({"LAG_AGE_COARSE_STEP_SECONDS": "14"}, "LAG_AGE_COARSE_STEP_SECONDS"),
        ({"LAG_AGE_COARSE_STEP_SECONDS": "3601"}, "LAG_AGE_COARSE_STEP_SECONDS"),
        ({"LAG_AGE_MAX_HISTORY_SECONDS": "604801"}, "LAG_AGE_MAX_HISTORY_SECONDS"),
        ({"LAG_AGE_MAX_HISTORY_SECONDS": "3599"}, "LAG_AGE_MAX_HISTORY_SECONDS"),
    ],
)
def test_history_settings_outside_their_ranges_are_rejected(
    base_env: dict[str, str], overrides: dict[str, str], message: str
) -> None:
    base_env.update(overrides)

    with pytest.raises(ConfigError, match=message):
        load_settings(base_env)


def test_range_limits_themselves_are_accepted(base_env: dict[str, str]) -> None:
    base_env.update(
        {
            "LAG_AGE_FINE_HISTORY_SECONDS": "60",
            "LAG_AGE_COARSE_STEP_SECONDS": "15",
            "LAG_AGE_MAX_HISTORY_SECONDS": "60",
        }
    )

    settings = load_settings(base_env)

    assert settings.lag_age_fine_history_seconds == 60
    assert settings.lag_age_coarse_step_seconds == 15
    assert settings.lag_age_max_history_seconds == 60


def test_history_whose_entry_bound_exceeds_2000_is_rejected_naming_all_three(
    base_env: dict[str, str],
) -> None:
    base_env.update(
        {
            "COLLECTION_INTERVAL_SECONDS": "5",
            "OFFSETS_CATCHUP_TIMEOUT_SECONDS": "1",
            "WATERMARK_REQUEST_TIMEOUT_MS": "1000",
            "LAG_AGE_COARSE_STEP_SECONDS": "300",
            "LAG_AGE_MAX_HISTORY_SECONDS": "604800",
        }
    )

    with pytest.raises(ConfigError) as error:
        load_settings(base_env)

    text = str(error.value)
    for name in (
        "LAG_AGE_FINE_HISTORY_SECONDS",
        "LAG_AGE_COARSE_STEP_SECONDS",
        "LAG_AGE_MAX_HISTORY_SECONDS",
    ):
        assert name in text
    assert "4731" in text


@pytest.mark.parametrize(("max_history", "accepted"), [("267015", True), ("267016", False)])
def test_an_entry_bound_of_exactly_2000_is_accepted_and_2001_or_more_rejected(
    base_env: dict[str, str], max_history: str, accepted: bool
) -> None:
    # 241 fine entries + 2 x 878 coarse steps + 3 = 2000; one more second needs a 879th step.
    base_env.update(
        {
            "LAG_AGE_FINE_HISTORY_SECONDS": "3615",
            "LAG_AGE_COARSE_STEP_SECONDS": "300",
            "LAG_AGE_MAX_HISTORY_SECONDS": max_history,
        }
    )

    if accepted:
        assert load_settings(base_env).lag_age_max_history_seconds == float(max_history)
    else:
        with pytest.raises(ConfigError, match="2002"):
            load_settings(base_env)


def test_short_interval_with_default_history_stays_within_the_bound(
    base_env: dict[str, str],
) -> None:
    base_env.update(
        {
            "COLLECTION_INTERVAL_SECONDS": "5",
            "OFFSETS_CATCHUP_TIMEOUT_SECONDS": "1",
            "WATERMARK_REQUEST_TIMEOUT_MS": "1000",
        }
    )

    settings = load_settings(base_env)

    assert settings.lag_age_max_history_seconds == 43200
