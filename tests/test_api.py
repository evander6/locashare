from datetime import date

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from locashare.api import LocalPro
from locashare.storage import (
    write_adj_factor,
    write_basic,
    write_daily_kline,
    write_fund_basic,
    write_fund_daily,
    write_index_daily,
    write_dataset_by_date,
    write_dataset_by_period,
    write_dataset_full,
    write_trade_cal,
)


def test_stock_basic_filters_and_formats_dates(tmp_path):
    df = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "600000.SH"],
            "symbol": ["000001", "600000"],
            "name": ["Ping An Bank", "SPDB"],
            "area": ["Shenzhen", "Shanghai"],
            "industry": ["Bank", "Bank"],
            "fullname": ["Ping An Bank Co., Ltd.", "Shanghai Pudong Development Bank"],
            "enname": ["Ping An Bank", "SPDB"],
            "cnspell": ["payh", "pfyh"],
            "market": ["Main Board", "Main Board"],
            "exchange": ["SZSE", "SSE"],
            "curr_type": ["CNY", "CNY"],
            "list_status": ["L", "L"],
            "list_date": [date(1991, 4, 3), date(1999, 11, 10)],
            "delist_date": [None, None],
            "is_hs": ["S", "H"],
            "act_name": ["Shenzhen Investment Holdings", "Shanghai SASAC"],
            "act_ent_type": ["Local SOE", "Local SOE"],
        }
    )
    write_basic(tmp_path, df)

    pro = LocalPro(tmp_path)
    result = pro.stock_basic(
        ts_code="000001.SZ",
        fields="ts_code,name,list_date,delist_date",
    )

    assert result.to_dict("records") == [
        {
            "ts_code": "000001.SZ",
            "name": "Ping An Bank",
            "list_date": "19910403",
            "delist_date": None,
        }
    ]


def test_trade_cal_filters_open_days_and_formats_dates(tmp_path):
    df = pd.DataFrame(
        {
            "exchange": ["SSE", "SSE", "SSE"],
            "cal_date": [date(2024, 1, 1), date(2024, 1, 2), date(2024, 1, 3)],
            "is_open": [False, True, True],
            "pretrade_date": [date(2023, 12, 29), date(2023, 12, 29), date(2024, 1, 2)],
        }
    )
    write_trade_cal(tmp_path, "SSE", df)

    pro = LocalPro(tmp_path)
    result = pro.trade_cal(
        exchange="SSE",
        start_date="2024-01-02",
        end_date="20240103",
        is_open="1",
        fields=["exchange", "cal_date", "is_open", "pretrade_date"],
    )

    assert result.to_dict("records") == [
        {
            "exchange": "SSE",
            "cal_date": "20240102",
            "is_open": True,
            "pretrade_date": "20231229",
        },
        {
            "exchange": "SSE",
            "cal_date": "20240103",
            "is_open": True,
            "pretrade_date": "20240102",
        },
    ]


def test_daily_filters_multiple_codes_by_date_range_and_formats_dates(tmp_path):
    write_daily_kline(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "600000.SH"],
                "trade_date": [date(2024, 1, 2), date(2024, 1, 2)],
                "open": [10.0, 20.0],
                "high": [11.0, 21.0],
                "low": [9.0, 19.0],
                "close": [10.5, 20.5],
                "pre_close": [10.0, 20.0],
                "change": [0.5, 0.5],
                "pct_chg": [5.0, 2.5],
                "vol": [1000.0, 2000.0],
                "amount": [10000.0, 20000.0],
            }
        ),
    )
    write_daily_kline(
        tmp_path,
        date(2024, 1, 3),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "600000.SH"],
                "trade_date": [date(2024, 1, 3), date(2024, 1, 3)],
                "open": [11.0, 21.0],
                "high": [12.0, 22.0],
                "low": [10.0, 20.0],
                "close": [11.5, 21.5],
                "pre_close": [10.5, 20.5],
                "change": [1.0, 1.0],
                "pct_chg": [9.5, 4.9],
                "vol": [1100.0, 2100.0],
                "amount": [11000.0, 21000.0],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.daily(
        ts_code="600000.SH,000001.SZ",
        start_date="20240103",
        end_date="20240103",
        fields=["ts_code", "trade_date", "close"],
    )

    assert result.to_dict("records") == [
        {"ts_code": "000001.SZ", "trade_date": "20240103", "close": 11.5},
        {"ts_code": "600000.SH", "trade_date": "20240103", "close": 21.5},
    ]


def test_adj_factor_filters_trade_date_and_formats_dates(tmp_path):
    write_adj_factor(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "600000.SH"],
                "trade_date": [date(2024, 1, 2), date(2024, 1, 2)],
                "adj_factor": [100.1, 200.2],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.adj_factor(trade_date="20240102", fields="ts_code,trade_date,adj_factor")

    assert result.to_dict("records") == [
        {"ts_code": "000001.SZ", "trade_date": "20240102", "adj_factor": 100.1},
        {"ts_code": "600000.SH", "trade_date": "20240102", "adj_factor": 200.2},
    ]


def test_daily_rejects_ambiguous_trade_date_and_range(tmp_path):
    pro = LocalPro(tmp_path)

    with pytest.raises(ValueError, match="trade_date"):
        pro.daily(trade_date="20240102", start_date="20240101")


def test_query_dispatches_to_named_api(tmp_path):
    write_adj_factor(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "adj_factor": [100.1],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.query("adj_factor", ts_code="000001.SZ")

    assert result.to_dict("records") == [
        {"ts_code": "000001.SZ", "trade_date": "20240102", "adj_factor": 100.1}
    ]


def test_unknown_query_api_raises_value_error(tmp_path):
    pro = LocalPro(tmp_path)

    with pytest.raises(ValueError, match="未知接口"):
        pro.query("not_a_real_api")


def test_unknown_field_raises_value_error(tmp_path):
    write_basic(
        tmp_path,
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "symbol": ["000001"],
                "name": ["Ping An Bank"],
                "area": ["Shenzhen"],
                "industry": ["Bank"],
                "fullname": ["Ping An Bank Co., Ltd."],
                "enname": ["Ping An Bank"],
                "cnspell": ["payh"],
                "market": ["Main Board"],
                "exchange": ["SZSE"],
                "curr_type": ["CNY"],
                "list_status": ["L"],
                "list_date": [date(1991, 4, 3)],
                "delist_date": [None],
                "is_hs": ["S"],
                "act_name": ["Shenzhen Investment Holdings"],
                "act_ent_type": ["Local SOE"],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    with pytest.raises(ValueError, match="未知字段"):
        pro.stock_basic(fields="ts_code,not_a_field")


def test_missing_data_raises_file_not_found_with_sync_hint(tmp_path):
    pro = LocalPro(tmp_path)

    with pytest.raises(FileNotFoundError, match="sync --table basic"):
        pro.stock_basic()


def test_invalid_date_format_raises_value_error(tmp_path):
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE"],
                "cal_date": [date(2024, 1, 2)],
                "is_open": [True],
                "pretrade_date": [date(2023, 12, 29)],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    with pytest.raises(ValueError, match="日期格式无效"):
        pro.trade_cal(start_date="2024/01/02")


def test_invalid_date_range_raises_value_error(tmp_path):
    write_daily_kline(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "open": [10.0],
                "high": [11.0],
                "low": [9.0],
                "close": [10.5],
                "pre_close": [10.0],
                "change": [0.5],
                "pct_chg": [5.0],
                "vol": [1000.0],
                "amount": [10000.0],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    with pytest.raises(ValueError, match="start_date"):
        pro.daily(start_date="20240103", end_date="20240102")


def test_trade_cal_invalid_date_range_raises_value_error(tmp_path):
    write_trade_cal(
        tmp_path,
        "SSE",
        pd.DataFrame(
            {
                "exchange": ["SSE"],
                "cal_date": [date(2024, 1, 2)],
                "is_open": [True],
                "pretrade_date": [date(2023, 12, 29)],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    with pytest.raises(ValueError, match="start_date"):
        pro.trade_cal(start_date="20240103", end_date="20240102")


def test_pro_bar_returns_qfq_prices_using_end_date_factor(tmp_path):
    write_daily_kline(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "open": [10.0],
                "high": [12.0],
                "low": [9.0],
                "close": [11.0],
                "pre_close": [10.0],
                "change": [1.0],
                "pct_chg": [10.0],
                "vol": [1000.0],
                "amount": [11000.0],
            }
        ),
    )
    write_daily_kline(
        tmp_path,
        date(2024, 1, 3),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 3)],
                "open": [20.0],
                "high": [22.0],
                "low": [19.0],
                "close": [21.0],
                "pre_close": [11.0],
                "change": [10.0],
                "pct_chg": [90.91],
                "vol": [2000.0],
                "amount": [42000.0],
            }
        ),
    )
    write_adj_factor(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "adj_factor": [2.0],
            }
        ),
    )
    write_adj_factor(
        tmp_path,
        date(2024, 1, 3),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 3)],
                "adj_factor": [4.0],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.pro_bar(
        ts_code="000001.SZ",
        start_date="20240102",
        end_date="20240103",
        adj="qfq",
    )

    assert result[
        ["ts_code", "trade_date", "open", "high", "low", "close", "pre_close", "change", "pct_chg", "vol"]
    ].to_dict(
        "records"
    ) == [
        {
            "ts_code": "000001.SZ",
            "trade_date": "20240102",
            "open": 5.0,
            "high": 6.0,
            "low": 4.5,
            "close": 5.5,
            "pre_close": 5.0,
            "change": 0.5,
            "pct_chg": 10.0,
            "vol": 1000.0,
        },
        {
            "ts_code": "000001.SZ",
            "trade_date": "20240103",
            "open": 20.0,
            "high": 22.0,
            "low": 19.0,
            "close": 21.0,
            "pre_close": 11.0,
            "change": 10.0,
            "pct_chg": 90.91,
            "vol": 2000.0,
        },
    ]


def test_pro_bar_uses_previous_adj_factor_when_exact_date_missing(tmp_path):
    write_daily_kline(
        tmp_path,
        date(2024, 1, 3),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 3)],
                "open": [10.0],
                "high": [12.0],
                "low": [9.0],
                "close": [11.0],
                "pre_close": [10.0],
                "change": [1.0],
                "pct_chg": [10.0],
                "vol": [1000.0],
                "amount": [11000.0],
            }
        ),
    )
    write_adj_factor(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "adj_factor": [2.0],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.pro_bar(ts_code="000001.SZ", trade_date="20240103", adj="hfq")

    assert result[["trade_date", "open", "high", "low", "close", "pre_close"]].to_dict("records") == [
        {"trade_date": "20240103", "open": 20.0, "high": 24.0, "low": 18.0, "close": 22.0, "pre_close": 20.0}
    ]


def test_pro_bar_returns_hfq_prices(tmp_path):
    write_daily_kline(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "open": [10.0],
                "high": [12.0],
                "low": [9.0],
                "close": [11.0],
                "pre_close": [10.0],
                "change": [1.0],
                "pct_chg": [10.0],
                "vol": [1000.0],
                "amount": [11000.0],
            }
        ),
    )
    write_adj_factor(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "adj_factor": [2.0],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.pro_bar(ts_code="000001.SZ", trade_date="20240102", adj="hfq")

    assert result[["open", "high", "low", "close", "pre_close"]].to_dict("records") == [
        {"open": 20.0, "high": 24.0, "low": 18.0, "close": 22.0, "pre_close": 20.0}
    ]


def test_pro_bar_rounds_adjusted_prices_to_two_decimals(tmp_path):
    write_daily_kline(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "open": [10.0],
                "high": [10.0],
                "low": [10.0],
                "close": [10.0],
                "pre_close": [10.0],
                "change": [0.0],
                "pct_chg": [0.0],
                "vol": [1000.0],
                "amount": [10000.0],
            }
        ),
    )
    write_adj_factor(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": [date(2024, 1, 2)],
                "adj_factor": [1.234],
            }
        ),
    )

    pro = LocalPro(tmp_path)
    result = pro.pro_bar(ts_code="000001.SZ", trade_date="20240102", adj="hfq")

    assert result.iloc[0]["close"] == 12.34


def test_pro_bar_rejects_unsupported_asset_and_freq(tmp_path):
    pro = LocalPro(tmp_path)

    with pytest.raises(NotImplementedError, match="asset='E'"):
        pro.pro_bar(ts_code="000001.SZ", asset="I")

    with pytest.raises(NotImplementedError, match="freq='D'"):
        pro.pro_bar(ts_code="000001.SZ", freq="W")


def test_fund_basic_filters_etf_market_and_formats_dates(tmp_path):
    write_fund_basic(
        tmp_path,
        pd.DataFrame(
            {
                "ts_code": ["510300.SH", "161725.SZ"],
                "name": ["沪深300ETF", "白酒LOF"],
                "management": ["华泰柏瑞基金", "招商基金"],
                "custodian": ["工商银行", "中国银行"],
                "fund_type": ["股票型", "股票型"],
                "found_date": [date(2012, 5, 4), date(2015, 5, 27)],
                "due_date": [None, None],
                "list_date": [date(2012, 5, 28), date(2015, 6, 12)],
                "issue_date": [date(2012, 4, 5), date(2015, 5, 12)],
                "delist_date": [None, None],
                "issue_amount": [329.69, 20.0],
                "m_fee": [0.5, 1.0],
                "c_fee": [0.1, 0.2],
                "duration_year": [None, None],
                "p_value": [1.0, 1.0],
                "min_amount": [100.0, 100.0],
                "exp_return": [None, None],
                "benchmark": ["沪深300指数", "中证白酒指数"],
                "status": ["L", "L"],
                "invest_type": ["被动指数型", "被动指数型"],
                "type": ["契约型开放式", "契约型开放式"],
                "trustee": [None, None],
                "purc_startdate": [date(2012, 5, 28), date(2015, 6, 12)],
                "redm_startdate": [date(2012, 5, 28), date(2015, 6, 12)],
                "market": ["E", "L"],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    result = pro.fund_basic(market="E", fields="ts_code,name,list_date,market")

    assert result.to_dict("records") == [
        {
            "ts_code": "510300.SH",
            "name": "沪深300ETF",
            "list_date": "20120528",
            "market": "E",
        }
    ]


def test_fund_daily_filters_by_code_and_date_range(tmp_path):
    write_fund_daily(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["510300.SH", "159915.SZ"],
                "trade_date": [date(2024, 1, 2), date(2024, 1, 2)],
                "open": [3.5, 1.8],
                "high": [3.6, 1.9],
                "low": [3.4, 1.7],
                "close": [3.55, 1.85],
                "pre_close": [3.48, 1.82],
                "change": [0.07, 0.03],
                "pct_chg": [2.01, 1.65],
                "vol": [1000000.0, 2000000.0],
                "amount": [355000.0, 370000.0],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    result = pro.fund_daily(
        ts_code="510300.SH",
        start_date="20240102",
        end_date="20240102",
        fields=["ts_code", "trade_date", "close"],
    )

    assert result.to_dict("records") == [
        {"ts_code": "510300.SH", "trade_date": "20240102", "close": 3.55}
    ]


def test_index_daily_filters_by_code_and_dispatches_query(tmp_path):
    write_index_daily(
        tmp_path,
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000300.SH", "000905.SH"],
                "trade_date": [date(2024, 1, 2), date(2024, 1, 2)],
                "open": [3400.0, 5600.0],
                "high": [3450.0, 5650.0],
                "low": [3380.0, 5550.0],
                "close": [3420.0, 5620.0],
                "pre_close": [3390.0, 5580.0],
                "change": [30.0, 40.0],
                "pct_chg": [0.88, 0.72],
                "vol": [100000000.0, 120000000.0],
                "amount": [200000000.0, 220000000.0],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    result = pro.query("index_daily", ts_code="000300.SH", fields="ts_code,trade_date,close")

    assert result.to_dict("records") == [
        {"ts_code": "000300.SH", "trade_date": "20240102", "close": 3420.0}
    ]


def test_research_daily_dataset_query_filters_by_code_and_date(tmp_path):
    write_dataset_by_date(
        tmp_path,
        "daily_basic",
        date(2024, 1, 2),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000002.SZ"],
                "trade_date": [date(2024, 1, 2), date(2024, 1, 2)],
                "close": [10.0, 20.0],
                "total_mv": [1000.0, 2000.0],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    result = pro.daily_basic(
        ts_code="000001.SZ",
        start_date="20240102",
        end_date="20240102",
        fields="ts_code,trade_date,total_mv",
    )

    assert result.to_dict("records") == [
        {"ts_code": "000001.SZ", "trade_date": "20240102", "total_mv": 1000.0}
    ]


def test_full_dataset_query_filters_by_code_and_period(tmp_path):
    write_dataset_full(
        tmp_path,
        "fina_indicator",
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000002.SZ"],
                "ann_date": [date(2024, 4, 30), date(2024, 4, 30)],
                "end_date": [date(2023, 12, 31), date(2023, 12, 31)],
                "roe": [12.3, 8.8],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    result = pro.fina_indicator(
        ts_code="000001.SZ",
        period="20231231",
        fields="ts_code,end_date,roe",
    )

    assert result.to_dict("records") == [
        {"ts_code": "000001.SZ", "end_date": "20231231", "roe": 12.3}
    ]


def test_full_dataset_query_reads_period_partitions(tmp_path):
    write_dataset_by_period(
        tmp_path,
        "fina_indicator",
        date(2023, 12, 31),
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000002.SZ"],
                "ann_date": [date(2024, 4, 30), date(2024, 4, 30)],
                "end_date": [date(2023, 12, 31), date(2023, 12, 31)],
                "roe": [12.3, 8.8],
            }
        ),
    )
    pro = LocalPro(tmp_path)

    result = pro.fina_indicator(
        ts_code="000002.SZ",
        period="20231231",
        fields="ts_code,end_date,roe",
    )

    assert result.to_dict("records") == [
        {"ts_code": "000002.SZ", "end_date": "20231231", "roe": 8.8}
    ]


def test_minute_kline_reads_stock_parquet_and_filters_time(tmp_path):
    stock_dir = tmp_path / "stock_1m"
    path = stock_dir / "SZ" / "000001.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "symbol": ["000001", "000001"],
                    "exchange": ["SZ", "SZ"],
                    "timestamp": pd.to_datetime(
                        ["2024-01-02 09:30:00", "2024-01-02 09:31:00"]
                    ),
                    "open": [10.0, 10.1],
                    "high": [10.1, 10.2],
                    "low": [9.9, 10.0],
                    "close": [10.05, 10.15],
                    "volume": [100, 200],
                    "turnover": [1005.0, 2030.0],
                }
            ),
            preserve_index=False,
        ),
        path,
    )
    pro = LocalPro(tmp_path / "data", minute_stock_dir=stock_dir)

    result = pro.minute_kline(
        "000001.SZ",
        start_time="2024-01-02 09:31:00",
        fields="ts_code,trade_time,close,vol,amount",
    )

    assert result.to_dict("records") == [
        {
            "ts_code": "000001.SZ",
            "trade_time": pd.Timestamp("2024-01-02 09:31:00"),
            "close": 10.15,
            "vol": 200,
            "amount": 2030.0,
        }
    ]


def test_minute_kline_reads_etf_parquet(tmp_path):
    etf_dir = tmp_path / "ETF data_1min"
    path = etf_dir / "SH" / "510300.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "symbol": ["510300"],
                    "exchange": ["SH"],
                    "timestamp": pd.to_datetime(["2024-01-02 09:30:00"]),
                    "open": [3.5],
                    "high": [3.51],
                    "low": [3.49],
                    "close": [3.505],
                    "volume": [1000],
                    "turnover": [3505.0],
                }
            ),
            preserve_index=False,
        ),
        path,
    )
    pro = LocalPro(tmp_path / "data", minute_etf_dir=etf_dir)

    result = pro.minute("510300.SH", asset="etf")

    assert result.iloc[0]["ts_code"] == "510300.SH"
    assert result.iloc[0]["vol"] == 1000


def test_minute_kline_supports_arrow_and_parquet_output(tmp_path):
    stock_dir = tmp_path / "stock_1m"
    path = stock_dir / "SZ" / "000001.parquet"
    path.parent.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pandas(
            pd.DataFrame(
                {
                    "symbol": ["000001"],
                    "exchange": ["SZ"],
                    "timestamp": pd.to_datetime(["2024-01-02 09:30:00"]),
                    "open": [10.0],
                    "high": [10.1],
                    "low": [9.9],
                    "close": [10.05],
                    "volume": [100],
                    "turnover": [1005.0],
                }
            ),
            preserve_index=False,
        ),
        path,
    )
    pro = LocalPro(tmp_path / "data", minute_stock_dir=stock_dir)

    arrow_result = pro.minute_kline(
        "000001.SZ",
        output="arrow",
        fields="ts_code,trade_time,close,vol",
    )
    output_path = tmp_path / "exports" / "minute.parquet"
    returned_path = pro.minute_kline(
        "000001.SZ",
        out=output_path,
        fields="ts_code,trade_time,close,vol",
    )

    assert arrow_result.column_names == ["ts_code", "trade_time", "close", "vol"]
    assert returned_path == output_path
    assert pq.read_table(output_path).num_rows == 1


def test_minute_kline_batch_reads_multiple_files_once(tmp_path):
    stock_dir = tmp_path / "stock_1m"
    frame = pd.DataFrame(
        {
            "symbol": ["000001", "000002"],
            "exchange": ["SZ", "SZ"],
            "timestamp": pd.to_datetime(
                ["2024-01-02 09:30:00", "2024-01-02 09:30:00"]
            ),
            "open": [10.0, 20.0],
            "high": [10.1, 20.1],
            "low": [9.9, 19.9],
            "close": [10.05, 20.05],
            "volume": [100, 200],
            "turnover": [1005.0, 4005.0],
        }
    )
    for symbol in ("000001", "000002"):
        path = stock_dir / "SZ" / f"{symbol}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(
                frame[frame["symbol"] == symbol], preserve_index=False
            ),
            path,
        )
    pro = LocalPro(tmp_path / "data", minute_stock_dir=stock_dir)
    assert pro.refresh_minute_catalog() == 2

    result = pro.minute_kline_batch(
        ["000001.SZ", "000002.SZ"],
        fields="ts_code,close,vol",
    )

    assert result["ts_code"].tolist() == ["000001.SZ", "000002.SZ"]
    assert result["vol"].tolist() == [100, 200]
