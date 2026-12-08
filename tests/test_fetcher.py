import pandas as pd
import pytest
from datetime import date
from unittest.mock import patch

from locashare.fetcher import (
    BALANCESHEET_COLS,
    CASHFLOW_COLS,
    DAILY_BASIC_COLS,
    DIVIDEND_COLS,
    FINA_INDICATOR_COLS,
    FUND_BASIC_COLS,
    FUND_DAILY_COLS,
    INCOME_COLS,
    INDEX_DAILY_COLS,
    INDEX_WEIGHT_COLS,
    MONEYFLOW_COLS,
    STK_LIMIT_COLS,
    SUSPEND_D_COLS,
    TushareFetcher,
)


BASIC_COLS = [
    "ts_code",
    "symbol",
    "name",
    "area",
    "industry",
    "fullname",
    "enname",
    "cnspell",
    "market",
    "exchange",
    "curr_type",
    "list_status",
    "list_date",
    "delist_date",
    "is_hs",
    "act_name",
    "act_ent_type",
]


def _basic_row(
    *,
    list_status: str = "L",
    list_date: str = "19910403",
    delist_date: str | None = None,
) -> dict[str, object]:
    return {
        "ts_code": "000001.SZ",
        "symbol": "000001",
        "name": "平安银行",
        "area": "深圳",
        "industry": "银行",
        "fullname": "平安银行股份有限公司",
        "enname": "Ping An Bank",
        "cnspell": "payh",
        "market": "主板",
        "exchange": "SZSE",
        "curr_type": "CNY",
        "list_status": list_status,
        "list_date": list_date,
        "delist_date": delist_date,
        "is_hs": "S",
        "act_name": "深圳市投资控股有限公司",
        "act_ent_type": "地方国企",
    }


@pytest.fixture
def mock_pro():
    with patch("tushare.pro_api") as mock:
        yield mock.return_value


def test_fetch_basic_returns_all_documented_columns(mock_pro):
    mock_pro.stock_basic.return_value = pd.DataFrame([_basic_row()])
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_basic()

    assert list(df.columns) == BASIC_COLS
    assert len(df) == 1


def test_fetch_basic_requests_all_statuses_and_fields(mock_pro):
    mock_pro.stock_basic.return_value = pd.DataFrame([_basic_row()])
    fetcher = TushareFetcher("fake_token")

    fetcher.fetch_basic()

    mock_pro.stock_basic.assert_called_once_with(
        exchange="",
        list_status="L,D,P,G",
        fields=",".join(BASIC_COLS),
    )


def test_fetch_basic_converts_only_date_fields(mock_pro):
    mock_pro.stock_basic.return_value = pd.DataFrame(
        [_basic_row(list_status="D", delist_date="20240131")]
    )
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_basic()

    assert df.iloc[0]["list_date"] == date(1991, 4, 3)
    assert df.iloc[0]["delist_date"] == date(2024, 1, 31)
    assert df.iloc[0]["fullname"] == "平安银行股份有限公司"
    assert df.iloc[0]["act_ent_type"] == "地方国企"


def test_fetch_daily_kline_returns_correct_data(mock_pro):
    mock_pro.daily.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": ["20240102"],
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
    fetcher = TushareFetcher("fake_token")
    df = fetcher.fetch_daily_kline(date(2024, 1, 2))
    assert len(df) == 1
    assert df.iloc[0]["ts_code"] == "000001.SZ"
    assert df.iloc[0]["trade_date"] == date(2024, 1, 2)


def test_fetch_daily_kline_returns_empty_on_no_data(mock_pro):
    mock_pro.daily.return_value = pd.DataFrame()
    fetcher = TushareFetcher("fake_token")
    df = fetcher.fetch_daily_kline(date(2024, 1, 1))
    assert df.empty


def test_fetch_daily_kline_returns_empty_when_none(mock_pro):
    mock_pro.daily.return_value = None
    fetcher = TushareFetcher("fake_token")
    df = fetcher.fetch_daily_kline(date(2024, 1, 1))
    assert df.empty


def test_fetch_daily_kline_range_requests_range(mock_pro):
    mock_pro.daily.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": ["20240102"],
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
    fetcher = TushareFetcher("fake_token")

    fetcher.fetch_daily_kline_range(date(2024, 1, 2), date(2024, 1, 5))

    mock_pro.daily.assert_called_once_with(
        start_date="20240102",
        end_date="20240105",
        fields=",".join([
            "ts_code", "trade_date", "open", "high", "low",
            "close", "pre_close", "change", "pct_chg", "vol", "amount"
        ]),
    )


def test_fetch_trade_cal_returns_correct_columns(mock_pro):
    mock_pro.trade_cal.return_value = pd.DataFrame({
        "exchange": ["SSE", "SSE"],
        "cal_date": ["20240102", "20240103"],
        "is_open": ["1", "0"],
        "pretrade_date": ["20231229", "20240102"],
    })
    fetcher = TushareFetcher("fake_token")
    df = fetcher.fetch_trade_cal("SSE")
    assert list(df.columns) == ["exchange", "cal_date", "is_open", "pretrade_date"]
    assert len(df) == 2


def test_fetch_trade_cal_converts_types(mock_pro):
    mock_pro.trade_cal.return_value = pd.DataFrame({
        "exchange": ["SSE", "SSE"],
        "cal_date": ["20240102", "20240103"],
        "is_open": ["1", "0"],
        "pretrade_date": ["20231229", "20240102"],
    })
    fetcher = TushareFetcher("fake_token")
    df = fetcher.fetch_trade_cal("SSE")
    assert df.iloc[0]["cal_date"] == date(2024, 1, 2)
    assert df.iloc[0]["is_open"] is True
    assert df.iloc[1]["is_open"] is False
    assert df.iloc[0]["pretrade_date"] == date(2023, 12, 29)


def test_fetch_trade_cal_returns_empty_when_none(mock_pro):
    mock_pro.trade_cal.return_value = None
    fetcher = TushareFetcher("fake_token")
    df = fetcher.fetch_trade_cal("SSE")
    assert df.empty


def test_fetch_adj_factor_range_requests_range(mock_pro):
    mock_pro.adj_factor.return_value = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "trade_date": ["20240102"],
            "adj_factor": [1.23],
        }
    )
    fetcher = TushareFetcher("fake_token")

    fetcher.fetch_adj_factor_range(date(2024, 1, 2), date(2024, 1, 5))

    mock_pro.adj_factor.assert_called_once_with(
        start_date="20240102",
        end_date="20240105",
        fields="ts_code,trade_date,adj_factor",
    )


def test_fetch_fund_basic_requests_etf_market_and_converts_dates(mock_pro):
    mock_pro.fund_basic.return_value = pd.DataFrame(
        {
            "ts_code": ["510300.SH"],
            "name": ["沪深300ETF"],
            "management": ["华泰柏瑞基金"],
            "custodian": ["工商银行"],
            "fund_type": ["股票型"],
            "found_date": ["20120504"],
            "due_date": [None],
            "list_date": ["20120528"],
            "issue_date": ["20120405"],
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
            "purc_startdate": ["20120528"],
            "redm_startdate": ["20120528"],
            "market": ["E"],
        }
    )
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_fund_basic()

    mock_pro.fund_basic.assert_called_once_with(
        market="E",
        status="L",
        fields=",".join(FUND_BASIC_COLS),
    )
    assert list(df.columns) == FUND_BASIC_COLS
    assert df.iloc[0]["found_date"] == date(2012, 5, 4)
    assert df.iloc[0]["list_date"] == date(2012, 5, 28)


def test_fetch_fund_daily_requests_single_trade_date_and_converts_trade_date(mock_pro):
    mock_pro.fund_daily.return_value = pd.DataFrame(
        {
            "ts_code": ["510300.SH"],
            "trade_date": ["20240102"],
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
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_fund_daily(date(2024, 1, 2))

    mock_pro.fund_daily.assert_called_once_with(
        trade_date="20240102",
        fields=",".join(FUND_DAILY_COLS),
    )
    assert df.iloc[0]["trade_date"] == date(2024, 1, 2)


def test_fetch_index_daily_range_requests_ts_code_range_and_converts_trade_date(mock_pro):
    mock_pro.index_daily.return_value = pd.DataFrame(
        {
            "ts_code": ["000300.SH"],
            "trade_date": ["20240102"],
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
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_index_daily_range("000300.SH", date(2024, 1, 2), date(2024, 1, 5))

    mock_pro.index_daily.assert_called_once_with(
        ts_code="000300.SH",
        start_date="20240102",
        end_date="20240105",
        fields=",".join(INDEX_DAILY_COLS),
    )
    assert df.iloc[0]["trade_date"] == date(2024, 1, 2)


def test_fetch_daily_basic_requests_single_trade_date(mock_pro):
    mock_pro.daily_basic.return_value = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20240102"], "close": [10.0]}
    )
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_daily_basic(date(2024, 1, 2))

    mock_pro.daily_basic.assert_called_once_with(
        trade_date="20240102",
        fields=",".join(DAILY_BASIC_COLS),
    )
    assert df.iloc[0]["trade_date"] == date(2024, 1, 2)


def test_fetch_trading_constraint_tables_request_trade_date(mock_pro):
    mock_pro.stk_limit.return_value = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20240102"], "up_limit": [11.0], "down_limit": [9.0]}
    )
    mock_pro.suspend_d.return_value = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20240102"], "suspend_timing": ["盘中停牌"]}
    )
    fetcher = TushareFetcher("fake_token")

    fetcher.fetch_stk_limit(date(2024, 1, 2))
    fetcher.fetch_suspend_d(date(2024, 1, 2))

    mock_pro.stk_limit.assert_called_once_with(
        trade_date="20240102",
        fields=",".join(STK_LIMIT_COLS),
    )
    mock_pro.suspend_d.assert_called_once_with(
        trade_date="20240102",
        fields=",".join(SUSPEND_D_COLS),
    )


def test_fetch_moneyflow_requests_single_trade_date(mock_pro):
    mock_pro.moneyflow.return_value = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "trade_date": ["20240102"], "net_mf_amount": [100.0]}
    )
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_moneyflow(date(2024, 1, 2))

    mock_pro.moneyflow.assert_called_once_with(
        trade_date="20240102",
        fields=",".join(MONEYFLOW_COLS),
    )
    assert df.iloc[0]["trade_date"] == date(2024, 1, 2)


def test_fetch_index_weight_requests_index_code_range(mock_pro):
    mock_pro.index_weight.return_value = pd.DataFrame(
        {"index_code": ["000300.SH"], "con_code": ["000001.SZ"], "trade_date": ["20240102"], "weight": [1.23]}
    )
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_index_weight_range("000300.SH", date(2024, 1, 2), date(2024, 1, 31))

    mock_pro.index_weight.assert_called_once_with(
        index_code="000300.SH",
        start_date="20240102",
        end_date="20240131",
        fields=",".join(INDEX_WEIGHT_COLS),
    )
    assert df.iloc[0]["trade_date"] == date(2024, 1, 2)


def test_fetch_financial_tables_request_codes_and_period(mock_pro):
    for api_name in ("income", "balancesheet", "cashflow", "fina_indicator"):
        getattr(mock_pro, api_name).return_value = pd.DataFrame(
            {"ts_code": ["000001.SZ"], "ann_date": ["20240430"], "end_date": ["20231231"]}
        )
    fetcher = TushareFetcher("fake_token")

    codes = ["000001.SZ", "600000.SH"]
    fetcher.fetch_income("20231231", codes)
    fetcher.fetch_balancesheet("20231231", codes)
    fetcher.fetch_cashflow("20231231", codes)
    fetcher.fetch_fina_indicator("20231231", codes)

    mock_pro.income.assert_called_once_with(ts_code=",".join(codes), period="20231231", fields=",".join(INCOME_COLS))
    mock_pro.balancesheet.assert_called_once_with(ts_code=",".join(codes), period="20231231", fields=",".join(BALANCESHEET_COLS))
    mock_pro.cashflow.assert_called_once_with(ts_code=",".join(codes), period="20231231", fields=",".join(CASHFLOW_COLS))
    mock_pro.fina_indicator.assert_called_once_with(ts_code=",".join(codes), period="20231231", fields=",".join(FINA_INDICATOR_COLS))


def test_fetch_dividend_requests_ann_date_range(mock_pro):
    mock_pro.dividend.return_value = pd.DataFrame(
        {"ts_code": ["000001.SZ"], "ann_date": ["20240430"], "end_date": ["20231231"], "cash_div": [1.0]}
    )
    fetcher = TushareFetcher("fake_token")

    df = fetcher.fetch_dividend_range(date(2024, 4, 1), date(2024, 4, 30))

    mock_pro.dividend.assert_called_once_with(
        ann_date="20240401",
        end_date="20240430",
        fields=",".join(DIVIDEND_COLS),
    )
    assert df.iloc[0]["ann_date"] == date(2024, 4, 30)
