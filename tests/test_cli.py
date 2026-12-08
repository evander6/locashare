from datetime import date
from unittest.mock import MagicMock, patch

from click.testing import CliRunner

from locashare.cli import _financial_periods, cli


def test_sync_daily_kline_accepts_date_range():
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False

    with patch("locashare.cli._make_pipeline", return_value=pipeline):
        result = runner.invoke(
            cli,
            [
                "sync",
                "--table",
                "daily_kline",
                "--start-date",
                "2016-01-01",
                "--end-date",
                "2016-01-31",
            ],
        )

    assert result.exit_code == 0
    pipeline.sync_daily_kline.assert_called_once_with(
        start_date=date(2016, 1, 1),
        end_date=date(2016, 1, 31),
    )


def test_sync_end_date_requires_start_date():
    runner = CliRunner()

    result = runner.invoke(
        cli,
        ["sync", "--table", "daily_kline", "--end-date", "2016-01-31"],
    )

    assert result.exit_code != 0
    assert "--end-date 需要同时提供 --start-date" in result.output


def test_sync_fund_basic_invokes_pipeline_method():
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False

    with patch("locashare.cli._make_pipeline", return_value=pipeline):
        result = runner.invoke(cli, ["sync", "--table", "fund_basic"])

    assert result.exit_code == 0
    pipeline.sync_fund_basic.assert_called_once_with()


def test_sync_fund_daily_accepts_date_range():
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False

    with patch("locashare.cli._make_pipeline", return_value=pipeline):
        result = runner.invoke(
            cli,
            [
                "sync",
                "--table",
                "fund_daily",
                "--start-date",
                "2024-01-01",
                "--end-date",
                "2024-01-31",
            ],
        )

    assert result.exit_code == 0
    pipeline.sync_fund_daily.assert_called_once_with(
        start_date=date(2024, 1, 1),
        end_date=date(2024, 1, 31),
    )


def test_sync_fund_daily_accepts_tuning_options():
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False

    with patch("locashare.cli._make_pipeline", return_value=pipeline):
        result = runner.invoke(
            cli,
            [
                "sync",
                "--table",
                "fund_daily",
                "--fund-daily-workers",
                "12",
                "--fund-daily-rps",
                "6",
                "--fund-daily-retries",
                "5",
                "--fund-daily-backoff",
                "0.25",
            ],
        )

    assert result.exit_code == 0
    pipeline.sync_fund_daily.assert_called_once_with(
        start_date=None,
        end_date=None,
        workers=12,
        requests_per_second=6.0,
        max_retries=5,
        initial_backoff_seconds=0.25,
    )


def test_sync_index_daily_accepts_date_range():
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False

    with patch("locashare.cli._make_pipeline", return_value=pipeline):
        result = runner.invoke(
            cli,
            [
                "sync",
                "--table",
                "index_daily",
                "--start-date",
                "2024-01-01",
                "--end-date",
                "2024-01-31",
            ],
        )

    assert result.exit_code == 0
    pipeline.sync_index_daily.assert_called_once_with(
        start_date=date(2024, 1, 1),
        end_date=date(2024, 1, 31),
    )


def test_sync_research_daily_tables_accept_date_range():
    runner = CliRunner()
    for table, method_name in [
        ("daily_basic", "sync_daily_basic"),
        ("stk_limit", "sync_stk_limit"),
        ("suspend_d", "sync_suspend_d"),
        ("moneyflow", "sync_moneyflow"),
        ("index_weight", "sync_index_weight"),
        ("dividend", "sync_dividend"),
    ]:
        pipeline = MagicMock()
        pipeline.__enter__.return_value = pipeline
        pipeline.__exit__.return_value = False
        with patch("locashare.cli._make_pipeline", return_value=pipeline):
            result = runner.invoke(
                cli,
                [
                    "sync",
                    "--table",
                    table,
                    "--start-date",
                    "2024-01-01",
                    "--end-date",
                    "2024-01-31",
                ],
            )
        assert result.exit_code == 0
        getattr(pipeline, method_name).assert_called_once_with(
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 31),
        )


def test_sync_financial_tables_accept_period():
    runner = CliRunner()
    for table, method_name in [
        ("income", "sync_income"),
        ("balancesheet", "sync_balancesheet"),
        ("cashflow", "sync_cashflow"),
        ("fina_indicator", "sync_fina_indicator"),
    ]:
        pipeline = MagicMock()
        pipeline.__enter__.return_value = pipeline
        pipeline.__exit__.return_value = False
        with patch("locashare.cli._make_pipeline", return_value=pipeline):
            result = runner.invoke(cli, ["sync", "--table", table, "--period", "20231231"])
        assert result.exit_code == 0
        getattr(pipeline, method_name).assert_called_once_with(period="20231231")


def test_sync_financial_alias_syncs_all_four_tables(monkeypatch):
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False
    monkeypatch.setattr("locashare.cli._make_pipeline", lambda: pipeline)

    result = runner.invoke(cli, ["sync", "--table", "financial", "--period", "2023"])

    assert result.exit_code == 0, result.output
    for method_name in ("sync_income", "sync_balancesheet", "sync_cashflow", "sync_fina_indicator"):
        assert getattr(pipeline, method_name).call_count == len(_financial_periods("2023"))


def test_sync_financial_alias_accepts_start_year(monkeypatch):
    runner = CliRunner()
    pipeline = MagicMock()
    pipeline.__enter__.return_value = pipeline
    pipeline.__exit__.return_value = False
    monkeypatch.setattr("locashare.cli._make_pipeline", lambda: pipeline)

    result = runner.invoke(
        cli, ["sync", "--table", "financial", "--start-year", "2023"]
    )

    assert result.exit_code == 0, result.output
    for method_name in ("sync_income", "sync_balancesheet", "sync_cashflow", "sync_fina_indicator"):
        assert getattr(pipeline, method_name).call_count == len(_financial_periods(None, 2023))
