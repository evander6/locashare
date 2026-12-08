from datetime import date
import threading
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from locashare.pipeline import Pipeline, EXCHANGES
from locashare.storage import write_basic, write_trade_cal


def _basic_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "symbol": ["000001"],
            "name": ["平安银行"],
            "area": ["深圳"],
            "industry": ["银行"],
            "fullname": ["平安银行股份有限公司"],
            "enname": ["Ping An Bank"],
            "cnspell": ["payh"],
            "market": ["主板"],
            "exchange": ["SZSE"],
            "curr_type": ["CNY"],
            "list_status": ["L"],
            "list_date": [date(1991, 4, 3)],
            "delist_date": [None],
            "is_hs": ["S"],
            "act_name": ["深圳市投资控股有限公司"],
            "act_ent_type": ["地方国企"],
        }
    )


@pytest.fixture
def cfg(tmp_path):
    c = MagicMock()
    c.data_dir = tmp_path
    c.db_path = tmp_path / "meta.duckdb"
    c.index_daily_ts_codes = ["000300.SH"]
    c.fund_daily_workers = 8
    c.fund_daily_requests_per_second = 4.0
    c.fund_daily_max_retries = 3
    c.fund_daily_initial_backoff_seconds = 0.5
    return c


@pytest.fixture
def pipeline(cfg):
    fetcher = MagicMock()
    notifier = MagicMock()
    return Pipeline(cfg, fetcher, notifier)


def test_sync_basic_first_run_writes_parquet(pipeline, cfg):
    pipeline._fetcher.fetch_basic.return_value = _basic_df()
    pipeline.sync_basic()
    assert (cfg.data_dir / "basic" / "data.parquet").exists()


def test_sync_basic_refreshes_even_if_recently_updated(pipeline):
    pipeline._fetcher.fetch_basic.return_value = _basic_df()
    pipeline.sync_basic()
    pipeline._fetcher.fetch_basic.reset_mock()
    pipeline.sync_basic()
    pipeline._fetcher.fetch_basic.assert_called_once()


def _setup_trade_cal_sse(pipeline, cfg) -> None:
    """Load SSE trade_cal with 2024-01-02 as open into DuckDB."""
    trade_cal = pd.DataFrame({
        "exchange": ["SSE"],
        "cal_date": [date(2024, 1, 2)],
        "is_open": [True],
        "pretrade_date": [date(2023, 12, 29)],
    })
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 2))


def test_sync_daily_kline_writes_parquet(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    _setup_trade_cal_sse(pipeline, cfg)
    kline_df = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date(2024, 1, 2)],
            "open": [10.0],
            "high": [11.0],
            "low": [9.5],
            "close": [10.5],
            "pre_close": [10.0],
            "change": [0.5],
            "pct_chg": [5.0],
            "vol": [100000.0],
            "amount": [1050000.0],
        }
    )
    pipeline._fetcher.fetch_daily_kline_range.return_value = kline_df
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_daily_kline()

    assert (cfg.data_dir / "daily_kline" / "date=20240102" / "data.parquet").exists()


def test_sync_daily_kline_skips_empty_dates(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    _setup_trade_cal_sse(pipeline, cfg)
    pipeline._fetcher.fetch_daily_kline_range.return_value = pd.DataFrame()
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_daily_kline()

    assert not (cfg.data_dir / "daily_kline" / "date=20240102" / "data.parquet").exists()


def test_sync_daily_kline_sends_completion_notification(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    _setup_trade_cal_sse(pipeline, cfg)
    kline_df = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date(2024, 1, 2)],
            "open": [10.0],
            "high": [11.0],
            "low": [9.5],
            "close": [10.5],
            "pre_close": [10.0],
            "change": [0.5],
            "pct_chg": [5.0],
            "vol": [100000.0],
            "amount": [1050000.0],
        }
    )
    pipeline._fetcher.fetch_daily_kline_range.return_value = kline_df
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_daily_kline()

    pipeline._notifier.send.assert_called_once()
    msg = pipeline._notifier.send.call_args[0][0]
    assert "同步完成" in msg


def test_sync_daily_kline_already_up_to_date(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    today = date.today()
    pipeline._meta.update_last_date("daily_kline", today)
    pipeline.sync_daily_kline()
    pipeline._fetcher.fetch_daily_kline_range.assert_not_called()


def test_sync_basic_failure_sends_alert_and_raises(pipeline):
    pipeline._fetcher.fetch_basic.side_effect = RuntimeError("API error")
    with pytest.raises(RuntimeError):
        pipeline.sync_basic()
    pipeline._notifier.send.assert_called_once()
    msg = pipeline._notifier.send.call_args[0][0]
    assert "basic 同步失败" in msg


def test_sync_daily_kline_failure_sends_alert_and_raises(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    _setup_trade_cal_sse(pipeline, cfg)
    pipeline._fetcher.fetch_daily_kline_range.side_effect = RuntimeError("API error")
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        with pytest.raises(RuntimeError):
            pipeline.sync_daily_kline()

    pipeline._notifier.send.assert_called_once()
    msg = pipeline._notifier.send.call_args[0][0]
    assert "同步失败" in msg


def test_sync_daily_kline_raises_when_single_day_missing(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE"],
            "cal_date": [date(2024, 1, 2)],
            "is_open": [True],
            "pretrade_date": [date(2023, 12, 29)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 2))
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))
    pipeline._fetcher.fetch_daily_kline_range.return_value = pd.DataFrame()

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        with pytest.raises(RuntimeError, match="daily_kline"):
            pipeline.sync_daily_kline(start_date=date(2024, 1, 2), end_date=date(2024, 1, 2))


@pytest.mark.parametrize(
    "table, method_name, fetcher_name, expected_path, build_df",
    [
        (
            "daily_kline",
            "sync_daily_kline",
            "fetch_daily_kline_range",
            lambda cfg, d: cfg.data_dir / "daily_kline" / f"date={d:%Y%m%d}" / "data.parquet",
            lambda d, close: pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": [d],
                    "open": [10.0],
                    "high": [11.0],
                    "low": [9.5],
                    "close": [close],
                    "pre_close": [10.0],
                    "change": [close - 10.0],
                    "pct_chg": [5.0],
                    "vol": [100000.0],
                    "amount": [1050000.0],
                }
            ),
        ),
        (
            "adj_factor",
            "sync_adj_factor",
            "fetch_adj_factor_range",
            lambda cfg, d: cfg.data_dir / "adj_factor" / f"date={d:%Y%m%d}" / "data.parquet",
            lambda d, close: pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "trade_date": [d],
                    "adj_factor": [close],
                }
            ),
        ),
        (
            "index_daily",
            "sync_index_daily",
            "fetch_index_daily_range",
            lambda cfg, d: cfg.data_dir / "index_daily" / f"date={d:%Y%m%d}" / "data.parquet",
            lambda d, close: pd.DataFrame(
                {
                    "ts_code": ["000300.SH"],
                    "trade_date": [d],
                    "open": [3400.0],
                    "high": [3450.0],
                    "low": [3380.0],
                    "close": [close],
                    "pre_close": [3390.0],
                    "change": [close - 3390.0],
                    "pct_chg": [0.88],
                    "vol": [100000000.0],
                    "amount": [200000000.0],
                }
            ),
        ),
    ],
)
def test_sync_range_tables_recovers_missing_days_by_splitting(
    pipeline,
    cfg,
    table,
    method_name,
    fetcher_name,
    expected_path,
    build_df,
):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE"] * 4,
            "cal_date": [
                date(2024, 1, 2),
                date(2024, 1, 3),
                date(2024, 1, 4),
                date(2024, 1, 5),
            ],
            "is_open": [True, True, True, True],
            "pretrade_date": [
                date(2023, 12, 29),
                date(2024, 1, 2),
                date(2024, 1, 3),
                date(2024, 1, 4),
            ],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 5))
    pipeline._meta.update_last_date(table, date(2024, 1, 1))

    values = {
        date(2024, 1, 2): 10.5,
        date(2024, 1, 3): 10.6,
        date(2024, 1, 4): 10.7,
        date(2024, 1, 5): 10.8,
    }

    def _side_effect(*args):
        batch_start, batch_end = args[-2:]
        rows = []
        for trade_date, close in values.items():
            if batch_start <= trade_date <= batch_end:
                if batch_start < batch_end and trade_date in {date(2024, 1, 3), date(2024, 1, 4)}:
                    continue
                rows.append(build_df(trade_date, close))
        if not rows:
            return pd.DataFrame()
        return pd.concat(rows, ignore_index=True)

    getattr(pipeline._fetcher, fetcher_name).side_effect = _side_effect

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 5)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        getattr(pipeline, method_name)()

    assert expected_path(cfg, date(2024, 1, 2)).exists()
    assert expected_path(cfg, date(2024, 1, 3)).exists()
    assert expected_path(cfg, date(2024, 1, 4)).exists()
    assert expected_path(cfg, date(2024, 1, 5)).exists()


def test_sync_fund_daily_recovers_missing_days_by_splitting(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE"] * 4,
            "cal_date": [
                date(2024, 1, 2),
                date(2024, 1, 3),
                date(2024, 1, 4),
                date(2024, 1, 5),
            ],
            "is_open": [True, True, True, True],
            "pretrade_date": [
                date(2023, 12, 29),
                date(2024, 1, 2),
                date(2024, 1, 3),
                date(2024, 1, 4),
            ],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 5))
    pipeline._meta.update_last_date("fund_daily", date(2024, 1, 1))

    values = {
        date(2024, 1, 2): 3.55,
        date(2024, 1, 3): 3.55,
        date(2024, 1, 4): 3.56,
        date(2024, 1, 5): 3.56,
    }

    def _fetch_fund_daily(trade_date):
        close = values.get(trade_date)
        if close is None:
            return pd.DataFrame()
        return pd.DataFrame(
            {
                "ts_code": ["510300.SH"],
                "trade_date": [trade_date],
                "open": [3.5],
                "high": [3.6],
                "low": [3.4],
                "close": [close],
                "pre_close": [3.48],
                "change": [close - 3.48],
                "pct_chg": [2.01 if trade_date in {date(2024, 1, 2), date(2024, 1, 3)} else 2.3],
                "vol": [1000000.0],
                "amount": [355000.0 if trade_date in {date(2024, 1, 2), date(2024, 1, 3)} else 356000.0],
            }
        )

    pipeline._fetcher.fetch_fund_daily.side_effect = _fetch_fund_daily

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 5)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_fund_daily()

    assert (cfg.data_dir / "fund_daily" / "date=20240102" / "data.parquet").exists()
    assert (cfg.data_dir / "fund_daily" / "date=20240103" / "data.parquet").exists()
    assert (cfg.data_dir / "fund_daily" / "date=20240104" / "data.parquet").exists()
    assert (cfg.data_dir / "fund_daily" / "date=20240105" / "data.parquet").exists()


def test_sync_fund_daily_runs_requests_concurrently(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE", "SSE"],
            "cal_date": [date(2024, 1, 2), date(2024, 1, 3)],
            "is_open": [True, True],
            "pretrade_date": [date(2023, 12, 29), date(2024, 1, 2)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 3))
    pipeline._meta.update_last_date("fund_daily", date(2024, 1, 1))

    gate = threading.Event()
    lock = threading.Lock()
    state = {"active": 0, "max_active": 0}

    def _fetch_fund_daily(trade_date):
        with lock:
            state["active"] += 1
            state["max_active"] = max(state["max_active"], state["active"])
            if state["active"] >= 2:
                gate.set()
        gate.wait(1)
        with lock:
            state["active"] -= 1
        return pd.DataFrame(
            {
                "ts_code": ["510300.SH"],
                "trade_date": [trade_date],
                "open": [3.5],
                "high": [3.6],
                "low": [3.4],
                "close": [3.55],
                "pre_close": [3.48],
                "change": [0.07],
                "pct_chg": [2.01],
                "vol": [1000000.0],
                "amount": [355000.0],
            }
        )

    pipeline._fetcher.fetch_fund_daily.side_effect = _fetch_fund_daily

    pipeline.sync_fund_daily(
        workers=2,
        requests_per_second=100.0,
        max_retries=1,
        initial_backoff_seconds=0.0,
    )

    assert state["max_active"] >= 2
    assert (cfg.data_dir / "fund_daily" / "date=20240102" / "data.parquet").exists()
    assert (cfg.data_dir / "fund_daily" / "date=20240103" / "data.parquet").exists()


def test_sync_fund_daily_retries_transient_failure(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE"],
            "cal_date": [date(2024, 1, 2)],
            "is_open": [True],
            "pretrade_date": [date(2023, 12, 29)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 2))
    pipeline._meta.update_last_date("fund_daily", date(2024, 1, 1))
    pipeline._fetcher.fetch_fund_daily.side_effect = [
        RuntimeError("temporary"),
        pd.DataFrame(
            {
                "ts_code": ["510300.SH"],
                "trade_date": [date(2024, 1, 2)],
                "open": [3.5],
                "high": [3.6],
                "low": [3.4],
                "close": [3.55],
                "pre_close": [3.48],
                "change": [0.07],
                "pct_chg": [2.01],
                "vol": [1000000.0],
                "amount": [355000.0],
            }
        ),
    ]

    pipeline.sync_fund_daily(
        workers=1,
        requests_per_second=100.0,
        max_retries=2,
        initial_backoff_seconds=0.0,
    )

    assert pipeline._fetcher.fetch_fund_daily.call_count == 2
    assert (cfg.data_dir / "fund_daily" / "date=20240102" / "data.parquet").exists()


def test_sync_fund_daily_notifies_after_retries_exhausted(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE"],
            "cal_date": [date(2024, 1, 2)],
            "is_open": [True],
            "pretrade_date": [date(2023, 12, 29)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 2))
    pipeline._meta.update_last_date("fund_daily", date(2024, 1, 1))
    pipeline._fetcher.fetch_fund_daily.side_effect = RuntimeError("temporary")

    with pytest.raises(RuntimeError):
        pipeline.sync_fund_daily(
            workers=1,
            requests_per_second=100.0,
            max_retries=1,
            initial_backoff_seconds=0.0,
        )

    pipeline._notifier.send.assert_called_once()
    assert "fund_daily" in pipeline._notifier.send.call_args[0][0]


def test_sync_index_weight_uses_sparse_batch_sync(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE"] * 4,
            "cal_date": [
                date(2024, 1, 2),
                date(2024, 1, 3),
                date(2024, 1, 4),
                date(2024, 1, 5),
            ],
            "is_open": [True, True, True, True],
            "pretrade_date": [
                date(2023, 12, 29),
                date(2024, 1, 2),
                date(2024, 1, 3),
                date(2024, 1, 4),
            ],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("trade_cal", date(2024, 1, 5))
    pipeline._meta.update_last_date("index_weight", date(2024, 1, 1))

    first_df = pd.DataFrame(
        {
            "index_code": ["000300.SH", "000300.SH"],
            "con_code": ["000001.SZ", "000002.SZ"],
            "trade_date": [date(2024, 1, 2), date(2024, 1, 3)],
            "weight": [2.5, 3.5],
        }
    )
    remaining_df = pd.DataFrame(
        {
            "index_code": ["000300.SH", "000300.SH"],
            "con_code": ["000001.SZ", "000002.SZ"],
            "trade_date": [date(2024, 1, 4), date(2024, 1, 5)],
            "weight": [2.7, 3.7],
        }
    )
    pipeline._fetcher.fetch_index_weight_range.return_value = pd.concat(
        [first_df, remaining_df], ignore_index=True
    )

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 5)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_index_weight()

    assert (cfg.data_dir / "index_weight" / "date=20240102" / "data.parquet").exists()
    assert (cfg.data_dir / "index_weight" / "date=20240103" / "data.parquet").exists()
    assert (cfg.data_dir / "index_weight" / "date=20240104" / "data.parquet").exists()
    assert (cfg.data_dir / "index_weight" / "date=20240105" / "data.parquet").exists()
    pipeline._fetcher.fetch_index_weight_range.assert_called_once()


def test_pipeline_context_manager(cfg):
    fetcher = MagicMock()
    notifier = MagicMock()
    with Pipeline(cfg, fetcher, notifier) as p:
        assert p is not None





def _trade_cal_df(exchange: str) -> pd.DataFrame:
    return pd.DataFrame({
        "exchange": [exchange] * 3,
        "cal_date": [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)],
        "is_open": [True, False, True],
        "pretrade_date": [date(2023, 12, 29), date(2024, 1, 2), date(2024, 1, 2)],
    })


def test_sync_trade_cal_writes_all_exchanges(pipeline, cfg):
    pipeline._fetcher.fetch_trade_cal.return_value = _trade_cal_df("SSE")
    pipeline.sync_trade_cal()
    for ex in EXCHANGES:
        assert (cfg.data_dir / "trade_cal" / f"exchange={ex}" / "data.parquet").exists()


def test_sync_trade_cal_loads_to_duckdb(pipeline, cfg):
    pipeline._fetcher.fetch_trade_cal.return_value = _trade_cal_df("SSE")
    pipeline.sync_trade_cal()
    days = pipeline._meta.get_trading_days("SSE", date(2024, 1, 1), date(2024, 1, 5))
    assert date(2024, 1, 2) in days
    assert date(2024, 1, 3) not in days


def test_sync_trade_cal_updates_meta(pipeline, cfg):
    pipeline._fetcher.fetch_trade_cal.return_value = _trade_cal_df("SSE")
    pipeline.sync_trade_cal()
    assert pipeline._meta.get_last_date("trade_cal") is not None


def test_sync_trade_cal_failure_sends_alert(pipeline, cfg):
    pipeline._fetcher.fetch_trade_cal.side_effect = RuntimeError("API error")
    with pytest.raises(RuntimeError):
        pipeline.sync_trade_cal()
    pipeline._notifier.send.assert_called_once()


def test_sync_daily_kline_uses_trading_calendar(pipeline, cfg):
    write_trade_cal(cfg.data_dir, "SSE", _trade_cal_df("SSE"))
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)

    kline_df = pd.DataFrame({
        "ts_code": ["000001.SZ"], "trade_date": [date(2024, 1, 2)],
        "open": [10.0], "high": [11.0], "low": [9.5], "close": [10.5],
        "pre_close": [10.0], "change": [0.5], "pct_chg": [5.0],
        "vol": [100000.0], "amount": [1050000.0],
    })
    pipeline._fetcher.fetch_daily_kline_range.return_value = kline_df
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 4)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_daily_kline()

    called_start, called_end = pipeline._fetcher.fetch_daily_kline_range.call_args_list[0].args
    assert called_start == date(2024, 1, 2)
    assert called_end == date(2024, 1, 4)
    assert (cfg.data_dir / "daily_kline" / "date=20240102" / "data.parquet").exists()


def test_sync_daily_kline_raises_if_no_trade_cal(pipeline, cfg):
    pipeline._meta.update_last_date("daily_kline", date(2024, 1, 1))
    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 4)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        with pytest.raises(RuntimeError, match="trade_cal"):
            pipeline.sync_daily_kline()


def test_sync_daily_kline_range_skips_existing_partitions(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE", "SSE", "SSE"],
            "cal_date": [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)],
            "is_open": [True, True, True],
            "pretrade_date": [date(2023, 12, 29), date(2024, 1, 2), date(2024, 1, 3)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)

    existing_df = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "trade_date": [date(2024, 1, 2), date(2024, 1, 3), date(2024, 1, 4)],
            "open": [10.0, 10.1, 10.2],
            "high": [11.0, 11.1, 11.2],
            "low": [9.5, 9.6, 9.7],
            "close": [10.5, 10.6, 10.7],
            "pre_close": [10.0, 10.1, 10.2],
            "change": [0.5, 0.5, 0.5],
            "pct_chg": [5.0, 4.9, 4.8],
            "vol": [100000.0, 100000.0, 100000.0],
            "amount": [1050000.0, 1050000.0, 1050000.0],
        }
    )
    from locashare.storage import write_daily_kline

    write_daily_kline(cfg.data_dir, date(2024, 1, 3), existing_df.iloc[[1]])

    pipeline._fetcher.fetch_daily_kline_range.return_value = existing_df

    pipeline.sync_daily_kline(start_date=date(2024, 1, 2), end_date=date(2024, 1, 4))

    pipeline._fetcher.fetch_daily_kline_range.assert_called_once_with(
        date(2024, 1, 2),
        date(2024, 1, 4),
    )


def test_sync_daily_kline_old_range_does_not_rewind_meta(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE", "SSE"],
            "cal_date": [date(2024, 1, 2), date(2024, 1, 3)],
            "is_open": [True, True],
            "pretrade_date": [date(2023, 12, 29), date(2024, 1, 2)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._meta.update_last_date("daily_kline", date(2024, 2, 1))

    kline_df = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date(2024, 1, 2)],
            "open": [10.0],
            "high": [11.0],
            "low": [9.5],
            "close": [10.5],
            "pre_close": [10.0],
            "change": [0.5],
            "pct_chg": [5.0],
            "vol": [100000.0],
            "amount": [1050000.0],
        }
    )
    pipeline._fetcher.fetch_daily_kline_range.return_value = kline_df

    pipeline.sync_daily_kline(start_date=date(2024, 1, 2), end_date=date(2024, 1, 3))

    assert pipeline._meta.get_last_date("daily_kline") == date(2024, 2, 1)


def test_sync_daily_kline_range_defaults_end_date_to_today(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE", "SSE"],
            "cal_date": [date(2024, 1, 2), date(2024, 1, 3)],
            "is_open": [True, True],
            "pretrade_date": [date(2023, 12, 29), date(2024, 1, 2)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._fetcher.fetch_daily_kline_range.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date(2024, 1, 2)],
            "open": [10.0],
            "high": [11.0],
            "low": [9.5],
            "close": [10.5],
            "pre_close": [10.0],
            "change": [0.5],
            "pct_chg": [5.0],
            "vol": [100000.0],
            "amount": [1050000.0],
        }
    )

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 3)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_daily_kline(start_date=date(2024, 1, 2))

    first_call = pipeline._fetcher.fetch_daily_kline_range.call_args_list[0].args
    second_call = pipeline._fetcher.fetch_daily_kline_range.call_args_list[1].args
    assert first_call == (date(2024, 1, 2), date(2024, 1, 3))
    assert second_call == (date(2024, 1, 3), date(2024, 1, 3))


def test_sync_daily_kline_sleeps_between_requests(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    trade_cal = pd.DataFrame(
        {
            "exchange": ["SSE", "SSE"],
            "cal_date": [date(2024, 1, 2), date(2024, 1, 3)],
            "is_open": [True, True],
            "pretrade_date": [date(2023, 12, 29), date(2024, 1, 2)],
        }
    )
    write_trade_cal(cfg.data_dir, "SSE", trade_cal)
    pipeline._meta.load_trade_cal_from_parquet(cfg.data_dir)
    pipeline._fetcher.fetch_daily_kline_range.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date(2024, 1, 2)],
            "open": [10.0],
            "high": [11.0],
            "low": [9.5],
            "close": [10.5],
            "pre_close": [10.0],
            "change": [0.5],
            "pct_chg": [5.0],
            "vol": [100000.0],
            "amount": [1050000.0],
        }
    )

    with patch("locashare.pipeline.time.sleep") as mock_sleep:
        pipeline.sync_daily_kline(start_date=date(2024, 1, 2), end_date=date(2024, 1, 3))

    assert mock_sleep.call_count == 1
    mock_sleep.assert_any_call(0.2)


def test_sync_fund_basic_writes_parquet_and_updates_meta(pipeline, cfg):
    pipeline._fetcher.fetch_fund_basic.return_value = pd.DataFrame(
        {
            "ts_code": ["510300.SH"],
            "name": ["沪深300ETF"],
            "management": ["华泰柏瑞基金"],
            "custodian": ["工商银行"],
            "fund_type": ["股票型"],
            "found_date": [date(2012, 5, 4)],
            "due_date": [None],
            "list_date": [date(2012, 5, 28)],
            "issue_date": [date(2012, 4, 5)],
            "delist_date": [None],
            "issue_amount": [329.69],
            "m_fee": [0.5],
            "c_fee": [0.1],
            "duration_year": [None],
            "p_value": [1.0],
            "min_amount": [100.0],
            "exp_return": [None],
            "benchmark": ["沪深300指数"],
            "status": ["L"],
            "invest_type": ["被动指数型"],
            "type": ["契约型开放式"],
            "trustee": [None],
            "purc_startdate": [date(2012, 5, 28)],
            "redm_startdate": [date(2012, 5, 28)],
            "market": ["E"],
        }
    )

    pipeline.sync_fund_basic()

    assert (cfg.data_dir / "fund_basic" / "data.parquet").exists()
    assert pipeline._meta.get_last_date("fund_basic") is not None


def test_sync_fund_daily_writes_partitioned_parquet(pipeline, cfg):
    _setup_trade_cal_sse(pipeline, cfg)
    pipeline._fetcher.fetch_fund_daily.return_value = pd.DataFrame(
        {
            "ts_code": ["510300.SH"],
            "trade_date": [date(2024, 1, 2)],
            "open": [3.5],
            "high": [3.6],
            "low": [3.4],
            "close": [3.55],
            "pre_close": [3.48],
            "change": [0.07],
            "pct_chg": [2.01],
            "vol": [1000000.0],
            "amount": [355000.0],
        }
    )
    pipeline._meta.update_last_date("fund_daily", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_fund_daily()

    assert (cfg.data_dir / "fund_daily" / "date=20240102" / "data.parquet").exists()
    pipeline._fetcher.fetch_fund_daily.assert_called_once_with(date(2024, 1, 2))


def test_sync_fund_daily_first_run_starts_from_first_available_day(pipeline, cfg):
    _setup_trade_cal_sse(pipeline, cfg)
    pipeline._fetcher.fetch_fund_daily.return_value = pd.DataFrame(
        {
            "ts_code": ["510300.SH"],
            "trade_date": [date(2024, 1, 2)],
            "close": [3.55],
        }
    )

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_fund_daily()

    pipeline._fetcher.fetch_fund_daily.assert_called_once_with(date(2024, 1, 2))


def test_update_frontier_does_not_regress(pipeline):
    pipeline._meta.update_last_date("fund_daily", date(2024, 1, 3))

    pipeline._update_frontier("fund_daily", date(2024, 1, 2))

    assert pipeline._meta.get_last_date("fund_daily") == date(2024, 1, 3)


def test_sync_index_daily_writes_partitioned_parquet(pipeline, cfg):
    _setup_trade_cal_sse(pipeline, cfg)
    pipeline._fetcher.fetch_index_daily_range.return_value = pd.DataFrame(
        {
            "ts_code": ["000300.SH"],
            "trade_date": [date(2024, 1, 2)],
            "open": [3400.0],
            "high": [3450.0],
            "low": [3380.0],
            "close": [3420.0],
            "pre_close": [3390.0],
            "change": [30.0],
            "pct_chg": [0.88],
            "vol": [100000000.0],
            "amount": [200000000.0],
        }
    )
    pipeline._meta.update_last_date("index_daily", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_index_daily()

    assert (cfg.data_dir / "index_daily" / "date=20240102" / "data.parquet").exists()
    pipeline._fetcher.fetch_index_daily_range.assert_called_once_with(
        "000300.SH",
        date(2024, 1, 2),
        date(2024, 1, 2),
    )


def test_sync_index_daily_raises_when_no_index_codes(pipeline, cfg):
    cfg.index_daily_ts_codes = []

    with pytest.raises(ValueError, match="index.daily_ts_codes"):
        pipeline.sync_index_daily(start_date=date(2024, 1, 2), end_date=date(2024, 1, 2))


def test_sync_daily_basic_writes_partitioned_parquet(pipeline, cfg):
    _setup_trade_cal_sse(pipeline, cfg)
    pipeline._fetcher.fetch_daily_basic.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": [date(2024, 1, 2)],
            "close": [10.0],
            "total_mv": [1000.0],
        }
    )
    pipeline._meta.update_last_date("daily_basic", date(2024, 1, 1))

    with patch("locashare.pipeline.date") as mock_date:
        mock_date.today.return_value = date(2024, 1, 2)
        mock_date.side_effect = lambda *a, **kw: date(*a, **kw)
        pipeline.sync_daily_basic()

    assert (cfg.data_dir / "daily_basic" / "date=20240102" / "data.parquet").exists()
    pipeline._fetcher.fetch_daily_basic.assert_called_once_with(date(2024, 1, 2))


def test_sync_fina_indicator_writes_period_partition(pipeline, cfg):
    write_basic(cfg.data_dir, _basic_df())
    pipeline._fetcher.fetch_fina_indicator.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "ann_date": [date(2024, 4, 30)],
            "end_date": [date(2023, 12, 31)],
            "roe": [12.3],
        }
    )

    pipeline.sync_fina_indicator(period="20231231")

    assert (
        cfg.data_dir / "fina_indicator" / "period=20231231" / "data.parquet"
    ).exists()
    pipeline._fetcher.fetch_fina_indicator.assert_called_once_with(
        "20231231", ts_codes=["000001.SZ"]
    )
