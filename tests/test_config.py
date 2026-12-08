from pathlib import Path

import pytest

from locashare.config import load_config


VALID_TOML = """
[tushare]
token = "test_token"

[paths]
data_dir = "data"
db_path = "db/meta.duckdb"
log_path = "logs/pipeline.log"

[scheduler]
daily_kline_hour = 18
daily_kline_minute = 0
basic_hour = 8
adj_factor_hour = 18
adj_factor_minute = 5

[fund_daily]
workers = 8
requests_per_second = 3
max_retries = 3
initial_backoff_seconds = 0.5

[notifier]
wecom_webhook_url = "https://example.com/webhook"
enabled = false
"""


def test_load_config_returns_all_fields(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_TOML, encoding="utf-8")

    cfg = load_config(cfg_file)

    assert cfg.tushare_token == "test_token"
    assert cfg.data_dir == Path("data")
    assert cfg.db_path == Path("db/meta.duckdb")
    assert cfg.log_path == Path("logs/pipeline.log")
    assert cfg.scheduler_daily_kline_hour == 18
    assert cfg.scheduler_daily_kline_minute == 0
    assert cfg.scheduler_basic_hour == 8
    assert cfg.scheduler_adj_factor_hour == 18
    assert cfg.scheduler_adj_factor_minute == 5
    assert cfg.fund_daily_workers == 8
    assert cfg.fund_daily_requests_per_second == 3.0
    assert cfg.fund_daily_max_retries == 3
    assert cfg.fund_daily_initial_backoff_seconds == 0.5
    assert cfg.wecom_webhook_url == "https://example.com/webhook"
    assert cfg.notifier_enabled is False
    assert cfg.index_daily_ts_codes == [
        "000001.SH",
        "000300.SH",
        "000905.SH",
        "000852.SH",
        "399001.SZ",
        "399006.SZ",
    ]


def test_load_config_accepts_custom_index_codes(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(
        VALID_TOML
        + "\n[index]\n"
        + 'daily_ts_codes = ["000300.SH", "931087.CSI"]\n',
        encoding="utf-8",
    )

    cfg = load_config(cfg_file)

    assert cfg.index_daily_ts_codes == ["000300.SH", "931087.CSI"]


def test_load_config_accepts_custom_fund_daily_tuning(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    custom_toml = VALID_TOML.replace(
        "workers = 8\nrequests_per_second = 3\nmax_retries = 3\ninitial_backoff_seconds = 0.5\n",
        "workers = 12\nrequests_per_second = 6\nmax_retries = 5\ninitial_backoff_seconds = 0.25\n",
    )
    cfg_file.write_text(
        custom_toml,
        encoding="utf-8",
    )

    cfg = load_config(cfg_file)

    assert cfg.fund_daily_workers == 12
    assert cfg.fund_daily_requests_per_second == 6.0
    assert cfg.fund_daily_max_retries == 5
    assert cfg.fund_daily_initial_backoff_seconds == 0.25


def test_load_config_notifier_enabled_true(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(
        VALID_TOML.replace("enabled = false", "enabled = true"),
        encoding="utf-8",
    )

    cfg = load_config(cfg_file)

    assert cfg.notifier_enabled is True


def test_load_config_file_not_found():
    with pytest.raises(FileNotFoundError, match="配置文件不存在"):
        load_config(Path("nonexistent/settings.toml"))


def test_load_config_missing_key(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(
        "[tushare]\n"
        "# token missing\n"
        "[paths]\n"
        "data_dir='data'\n"
        "db_path='db/meta.duckdb'\n"
        "log_path='logs/pipeline.log'\n"
        "[scheduler]\n"
        "daily_kline_hour=18\n"
        "daily_kline_minute=0\n"
        "basic_hour=8\n"
        "[notifier]\n"
        "wecom_webhook_url='https://x.com'\n"
        "enabled=false\n",
        encoding="utf-8",
    )

    with pytest.raises(KeyError, match="配置文件缺少必要字段"):
        load_config(cfg_file)


def test_config_is_immutable(tmp_path):
    cfg_file = tmp_path / "settings.toml"
    cfg_file.write_text(VALID_TOML, encoding="utf-8")
    cfg = load_config(cfg_file)

    with pytest.raises(Exception):
        cfg.tushare_token = "hacked"
