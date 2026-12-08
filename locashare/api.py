from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa

from locashare.config import load_config
from locashare.fetcher import (
    ADJ_FACTOR_COLS,
    BALANCESHEET_COLS,
    BASIC_COLS,
    CASHFLOW_COLS,
    DAILY_COLS,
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
    TRADE_CAL_COLS,
)
from locashare.minute_catalog import (
    build_minute_catalog,
    read_minute_catalog,
)


FUND_BASIC_DATE_COLS = [
    "found_date",
    "due_date",
    "list_date",
    "issue_date",
    "delist_date",
    "purc_startdate",
    "redm_startdate",
]
FINANCIAL_DATE_COLS = ["ann_date", "f_ann_date", "end_date"]
DIVIDEND_DATE_COLS = [
    "end_date",
    "ann_date",
    "record_date",
    "ex_date",
    "pay_date",
    "div_listdate",
    "imp_ann_date",
]
MINUTE_COLS = [
    "ts_code",
    "trade_time",
    "open",
    "high",
    "low",
    "close",
    "vol",
    "amount",
]
MINUTE_FIELD_SQL = {
    "ts_code": "symbol || '.' || exchange AS ts_code",
    "trade_time": "timestamp AS trade_time",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "vol": "volume AS vol",
    "amount": "turnover AS amount",
}


class LocalPro:
    def __init__(
        self,
        data_dir: str | Path,
        minute_stock_dir: str | Path | None = None,
        minute_etf_dir: str | Path | None = None,
        minute_catalog_path: str | Path | None = None,
    ):
        self._data_dir = Path(data_dir)
        base_dir = self._data_dir.resolve().parent.parent
        self._minute_stock_dir = Path(minute_stock_dir) if minute_stock_dir else (
            base_dir / "Ashare data_1min" / "data" / "stock_1m"
        )
        self._minute_etf_dir = Path(minute_etf_dir) if minute_etf_dir else (
            base_dir / "ETF data_1min"
        )
        self._minute_catalog_path = Path(minute_catalog_path) if minute_catalog_path else (
            self._data_dir.resolve().parent / "db" / "minute_catalog.parquet"
        )
        self._minute_catalog: pd.DataFrame | None = None
        self._minute_catalog_by_path: dict[str, dict[str, object]] = {}
        self._conn = None
        self._minute_path_cache: dict[tuple[str, str | None, str], Path] = {}

    def _connection(self):
        if self._conn is None:
            self._conn = duckdb.connect()
        return self._conn

    def _execute_df(self, sql: str, params: list[object]) -> pd.DataFrame:
        return self._connection().execute(sql, params).fetchdf()

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def refresh_minute_catalog(self) -> int:
        """Build a metadata-only catalog for local minute Parquet files."""
        self._minute_catalog = build_minute_catalog(
            self._minute_stock_dir,
            self._minute_etf_dir,
            self._minute_catalog_path,
        )
        self._minute_catalog_by_path = {
            str(row["path"]): row
            for row in self._minute_catalog.to_dict("records")
        }
        return len(self._minute_catalog)

    def __enter__(self) -> "LocalPro":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def stock_basic(
        self,
        ts_code: str | None = None,
        name: str | None = None,
        market: str | None = None,
        list_status: str | None = "L",
        exchange: str | None = None,
        is_hs: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        path = self._data_dir / "basic" / "data.parquet"
        if not path.exists():
            raise FileNotFoundError("缺少股票基础信息数据，请先运行 `python main.py sync --table basic`")

        columns = _parse_fields(fields, BASIC_COLS)
        where = []
        params = []
        if ts_code is not None:
            where.append("ts_code = ?")
            params.append(ts_code)
        if name is not None:
            where.append("name = ?")
            params.append(name)
        if market is not None:
            where.append("market = ?")
            params.append(market)
        if list_status is not None:
            where.append("list_status = ?")
            params.append(list_status)
        if exchange is not None:
            where.append("exchange = ?")
            params.append(exchange)
        if is_hs is not None:
            where.append("is_hs = ?")
            params.append(is_hs)

        sql = f"SELECT {', '.join(columns)} FROM read_parquet(?)"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY ts_code"

        df = self._execute_df(sql, [str(path), *params])
        return _format_date_columns(df, ["list_date", "delist_date"])

    def trade_cal(
        self,
        exchange: str = "SSE",
        start_date: str | None = None,
        end_date: str | None = None,
        is_open: str | int | bool | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        trade_cal_dir = self._data_dir / "trade_cal"
        if not trade_cal_dir.exists():
            raise FileNotFoundError(
                "缺少交易日历数据，请先运行 `python main.py sync --table trade_cal`"
            )

        columns = _parse_fields(fields, TRADE_CAL_COLS)
        where = ["exchange = ?"]
        params = [exchange]
        parsed_start = _parse_date(start_date) if start_date is not None else None
        parsed_end = _parse_date(end_date) if end_date is not None else None
        if parsed_start is not None and parsed_end is not None and parsed_end < parsed_start:
            raise ValueError("end_date 必须晚于或等于 start_date")
        if parsed_start is not None:
            where.append("cal_date >= ?")
            params.append(parsed_start)
        if parsed_end is not None:
            where.append("cal_date <= ?")
            params.append(parsed_end)
        if is_open is not None:
            where.append("is_open = ?")
            params.append(_parse_is_open(is_open))

        pattern = trade_cal_dir / "exchange=*" / "data.parquet"
        sql = (
            f"SELECT {', '.join(columns)} FROM read_parquet(?, hive_partitioning=true) "
            f"WHERE {' AND '.join(where)} ORDER BY exchange, cal_date"
        )
        df = self._execute_df(sql, [str(pattern), *params])
        return _format_date_columns(df, ["cal_date", "pretrade_date"])

    def fund_basic(
        self,
        ts_code: str | None = None,
        name: str | None = None,
        market: str | None = "E",
        status: str | None = "L",
        fund_type: str | None = None,
        invest_type: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        path = self._data_dir / "fund_basic" / "data.parquet"
        if not path.exists():
            raise FileNotFoundError("缺少 ETF 基础信息数据，请先运行 `python main.py sync --table fund_basic`")

        columns = _parse_fields(fields, FUND_BASIC_COLS)
        where = []
        params = []
        if ts_code is not None:
            where.append("ts_code = ?")
            params.append(ts_code)
        if name is not None:
            where.append("name = ?")
            params.append(name)
        if market is not None:
            where.append("market = ?")
            params.append(market)
        if status is not None:
            where.append("status = ?")
            params.append(status)
        if fund_type is not None:
            where.append("fund_type = ?")
            params.append(fund_type)
        if invest_type is not None:
            where.append("invest_type = ?")
            params.append(invest_type)

        sql = f"SELECT {', '.join(columns)} FROM read_parquet(?)"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY ts_code"

        df = self._execute_df(sql, [str(path), *params])
        return _format_date_columns(df, FUND_BASIC_DATE_COLS)

    def minute_kline(
        self,
        ts_code: str,
        start_time: str | datetime | None = None,
        end_time: str | datetime | None = None,
        asset: str = "auto",
        fields: str | list[str] | None = None,
        exchange: str | None = None,
        output: str = "pandas",
        out: str | Path | None = None,
    ) -> pd.DataFrame:
        """Read local 1-minute OHLCV data for an A-share or ETF symbol."""
        if asset not in ("auto", "stock", "etf"):
            raise ValueError("asset 只能是 'auto'、'stock' 或 'etf'")

        symbol, exchange_code = _parse_minute_code(ts_code, exchange)
        path = self._resolve_minute_path(symbol, exchange_code, asset)
        if path is None:
            raise FileNotFoundError(
                f"找不到 {ts_code} 的分钟数据，请检查 minute_stock_dir/minute_etf_dir 配置"
            )

        parsed_start = _parse_datetime(start_time) if start_time is not None else None
        parsed_end = _parse_datetime(end_time) if end_time is not None else None
        paths = self._filter_minute_paths([path], parsed_start, parsed_end)
        return self._query_minute_paths(
            paths, parsed_start, parsed_end, fields, output=output, out=out
        )

    def minute_kline_batch(
        self,
        ts_codes: str | list[str],
        start_time: str | datetime | None = None,
        end_time: str | datetime | None = None,
        asset: str = "auto",
        fields: str | list[str] | None = None,
        output: str = "pandas",
        out: str | Path | None = None,
    ) -> pd.DataFrame:
        """Read multiple local 1-minute files in one DuckDB query."""
        if asset not in ("auto", "stock", "etf"):
            raise ValueError("asset 只能是 'auto'、'stock' 或 'etf'")
        codes = (
            [code.strip() for code in ts_codes.split(",") if code.strip()]
            if isinstance(ts_codes, str)
            else [code.strip() for code in ts_codes if code.strip()]
        )
        if not codes:
            raise ValueError("ts_codes 不能为空")

        paths = []
        for ts_code in codes:
            symbol, exchange_code = _parse_minute_code(ts_code)
            path = self._resolve_minute_path(symbol, exchange_code, asset)
            if path is None:
                raise FileNotFoundError(
                    f"找不到 {ts_code} 的分钟数据，请检查分钟数据目录配置"
                )
            paths.append(path)

        parsed_start = _parse_datetime(start_time) if start_time is not None else None
        parsed_end = _parse_datetime(end_time) if end_time is not None else None
        paths = self._filter_minute_paths(paths, parsed_start, parsed_end)
        return self._query_minute_paths(
            paths,
            parsed_start,
            parsed_end,
            fields,
            output=output,
            out=out,
        )

    def minute_batch(self, **kwargs) -> pd.DataFrame:
        """Alias for minute_kline_batch."""
        return self.minute_kline_batch(**kwargs)

    def _query_minute_paths(
        self,
        paths: list[Path],
        start_time: datetime | None,
        end_time: datetime | None,
        fields: str | list[str] | None,
        output: str = "pandas",
        out: str | Path | None = None,
    ) -> object:
        if start_time is not None and end_time is not None and end_time < start_time:
            raise ValueError("end_time 必须晚于或等于 start_time")

        if output not in {"pandas", "arrow", "parquet"}:
            raise ValueError("output 只能是 'pandas'、'arrow' 或 'parquet'")
        if output == "parquet" and out is None:
            raise ValueError("output='parquet' 时必须提供 out 文件路径")
        if out is not None:
            if output != "pandas":
                raise ValueError("out 不能和 output='arrow'/'parquet' 同时使用")
            output = "parquet"

        selected = _parse_fields(fields, MINUTE_COLS)
        if not paths:
            empty = pd.DataFrame(columns=selected)
            if output == "arrow":
                return pa.Table.from_pandas(empty, preserve_index=False)
            if output == "parquet":
                output_path = Path(out)
                output_path.parent.mkdir(parents=True, exist_ok=True)
                empty.to_parquet(output_path, index=False)
                return output_path
            return empty
        expressions = [MINUTE_FIELD_SQL[column] for column in selected]
        where = []
        params: list[object] = [[str(path) for path in paths]]
        if start_time is not None:
            where.append("timestamp >= ?")
            params.append(start_time)
        if end_time is not None:
            where.append("timestamp <= ?")
            params.append(end_time)

        sql = f"SELECT {', '.join(expressions)} FROM read_parquet(?)"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY symbol, exchange, timestamp"

        if output == "parquet":
            output_path = Path(out)
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_sql_path = str(output_path).replace("'", "''")
            self._connection().execute(
                f"COPY ({sql}) TO '{output_sql_path}' (FORMAT PARQUET, COMPRESSION ZSTD)",
                params,
            )
            return output_path
        if output == "arrow":
            return self._connection().execute(sql, params).to_arrow_table()
        return self._execute_df(sql, params)

    def _load_minute_catalog(self) -> pd.DataFrame:
        if self._minute_catalog is None:
            self._minute_catalog = read_minute_catalog(self._minute_catalog_path)
            self._minute_catalog_by_path = {
                str(row["path"]): row
                for row in self._minute_catalog.to_dict("records")
            }
        return self._minute_catalog

    def _filter_minute_paths(
        self,
        paths: list[Path],
        start_time: datetime | None,
        end_time: datetime | None,
    ) -> list[Path]:
        if start_time is None and end_time is None:
            return paths
        catalog = self._load_minute_catalog()
        if catalog.empty:
            return paths

        filtered: list[Path] = []
        for path in paths:
            path_key = str(path.resolve())
            row = self._minute_catalog_by_path.get(path_key)
            if row is None:
                filtered.append(path)
                continue
            stat = path.stat()
            if (
                int(row["file_size"]) != stat.st_size
                or int(row["file_mtime_ns"]) != stat.st_mtime_ns
            ):
                filtered.append(path)
                continue
            min_timestamp = row["min_timestamp"]
            max_timestamp = row["max_timestamp"]
            if start_time is not None and pd.notna(max_timestamp) and max_timestamp < start_time:
                continue
            if end_time is not None and pd.notna(min_timestamp) and min_timestamp > end_time:
                continue
            filtered.append(path)
        return filtered

    def minute(self, ts_code: str, **kwargs) -> pd.DataFrame:
        """Alias for minute_kline, kept for concise local query usage."""
        return self.minute_kline(ts_code, **kwargs)

    def _resolve_minute_path(
        self,
        symbol: str,
        exchange: str | None,
        asset: str,
    ) -> Path | None:
        roots = []
        if asset in ("auto", "stock"):
            roots.append(self._minute_stock_dir)
        if asset in ("auto", "etf"):
            roots.append(self._minute_etf_dir)

        cache_key = (symbol, exchange, asset)
        cached = self._minute_path_cache.get(cache_key)
        if cached is not None and cached.exists():
            return cached

        exchanges = [exchange] if exchange else ["SH", "SZ", "BJ"]
        for root in roots:
            for exchange_code in exchanges:
                path = root / exchange_code / f"{symbol}.parquet"
                if path.exists():
                    self._minute_path_cache[cache_key] = path
                    return path
        return None

    def daily(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="daily_kline",
            sync_table="daily_kline",
            columns=DAILY_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def adj_factor(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="adj_factor",
            sync_table="adj_factor",
            columns=ADJ_FACTOR_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def fund_daily(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="fund_daily",
            sync_table="fund_daily",
            columns=FUND_DAILY_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def index_daily(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="index_daily",
            sync_table="index_daily",
            columns=INDEX_DAILY_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def daily_basic(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="daily_basic",
            sync_table="daily_basic",
            columns=DAILY_BASIC_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def stk_limit(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="stk_limit",
            sync_table="stk_limit",
            columns=STK_LIMIT_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def suspend_d(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="suspend_d",
            sync_table="suspend_d",
            columns=SUSPEND_D_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def moneyflow(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="moneyflow",
            sync_table="moneyflow",
            columns=MONEYFLOW_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
        )

    def index_weight(
        self,
        ts_code: str | None = None,
        trade_date: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_daily_partitioned(
            table_name="index_weight",
            sync_table="index_weight",
            columns=INDEX_WEIGHT_COLS,
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
            fields=fields,
            code_column="index_code",
        )

    def income(
        self,
        ts_code: str | None = None,
        period: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_full_dataset("income", INCOME_COLS, ts_code, period, fields)

    def balancesheet(
        self,
        ts_code: str | None = None,
        period: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_full_dataset("balancesheet", BALANCESHEET_COLS, ts_code, period, fields)

    def cashflow(
        self,
        ts_code: str | None = None,
        period: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_full_dataset("cashflow", CASHFLOW_COLS, ts_code, period, fields)

    def fina_indicator(
        self,
        ts_code: str | None = None,
        period: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_full_dataset("fina_indicator", FINA_INDICATOR_COLS, ts_code, period, fields)

    def dividend(
        self,
        ts_code: str | None = None,
        period: str | None = None,
        fields: str | list[str] | None = None,
    ) -> pd.DataFrame:
        return self._query_full_dataset("dividend", DIVIDEND_COLS, ts_code, period, fields, DIVIDEND_DATE_COLS)

    def pro_bar(
        self,
        ts_code: str,
        start_date: str | None = None,
        end_date: str | None = None,
        asset: str = "E",
        adj: str | None = None,
        freq: str = "D",
        trade_date: str | None = None,
        ma: list[int] | None = None,
    ) -> pd.DataFrame:
        if asset != "E":
            raise NotImplementedError("本地 pro_bar 目前只支持 asset='E'")
        if freq != "D":
            raise NotImplementedError("本地 pro_bar 目前只支持 freq='D'")
        if ma:
            raise NotImplementedError("本地 pro_bar 暂不支持 ma 均线参数")
        if adj not in (None, "qfq", "hfq"):
            raise ValueError("adj 只能是 None、'qfq' 或 'hfq'")

        daily = self.daily(
            ts_code=ts_code,
            trade_date=trade_date,
            start_date=start_date,
            end_date=end_date,
        )
        if adj is None or daily.empty:
            return daily

        factor_end_date = trade_date or end_date
        factors = self.adj_factor(
            ts_code=ts_code,
            start_date=None,
            end_date=factor_end_date,
        )
        if factors.empty:
            return daily.iloc[0:0].copy()

        daily = daily.copy()
        factors = factors.copy()
        daily["_trade_dt"] = pd.to_datetime(daily["trade_date"], format="%Y%m%d")
        factors["_trade_dt"] = pd.to_datetime(factors["trade_date"], format="%Y%m%d")
        daily = daily.sort_values(["ts_code", "_trade_dt"])
        factors = factors.sort_values(["ts_code", "_trade_dt"])
        result = pd.merge_asof(
            daily,
            factors[["ts_code", "_trade_dt", "adj_factor"]],
            on="_trade_dt",
            by="ts_code",
            direction="backward",
        )
        result = result.dropna(subset=["adj_factor"])
        if result.empty:
            return result.iloc[0:0].drop(columns=["_trade_dt"], errors="ignore")
        result["trade_date"] = result["_trade_dt"].dt.strftime("%Y%m%d")
        result = result.drop(columns=["_trade_dt"])

        price_columns = ["open", "high", "low", "close", "pre_close"]
        if adj == "qfq":
            base_factor = result.groupby("ts_code")["adj_factor"].transform("last")
            multiplier = result["adj_factor"] / base_factor
        else:
            multiplier = result["adj_factor"]

        for column in price_columns:
            result[column] = (result[column] * multiplier).round(2)

        result["change"] = (result["close"] - result["pre_close"]).round(2)
        result["pct_chg"] = (result["change"] / result["pre_close"] * 100).round(2)

        return result.drop(columns=["adj_factor"])

    def query(self, api_name: str, **kwargs) -> pd.DataFrame:
        dispatch = {
            "stock_basic": self.stock_basic,
            "trade_cal": self.trade_cal,
            "daily": self.daily,
            "adj_factor": self.adj_factor,
            "fund_basic": self.fund_basic,
            "minute": self.minute,
            "minute_kline": self.minute_kline,
            "minute_batch": self.minute_batch,
            "minute_kline_batch": self.minute_kline_batch,
            "fund_daily": self.fund_daily,
            "index_daily": self.index_daily,
            "daily_basic": self.daily_basic,
            "stk_limit": self.stk_limit,
            "suspend_d": self.suspend_d,
            "moneyflow": self.moneyflow,
            "index_weight": self.index_weight,
            "income": self.income,
            "balancesheet": self.balancesheet,
            "cashflow": self.cashflow,
            "fina_indicator": self.fina_indicator,
            "dividend": self.dividend,
            "pro_bar": self.pro_bar,
        }
        try:
            method = dispatch[api_name]
        except KeyError as e:
            raise ValueError(f"未知接口: {api_name}") from e
        return method(**kwargs)

    def _query_daily_partitioned(
        self,
        table_name: str,
        sync_table: str,
        columns: list[str],
        ts_code: str | None,
        trade_date: str | None,
        start_date: str | None,
        end_date: str | None,
        fields: str | list[str] | None,
        code_column: str = "ts_code",
    ) -> pd.DataFrame:
        if trade_date is not None and (start_date is not None or end_date is not None):
            raise ValueError("trade_date 不能和 start_date/end_date 同时使用")
        parsed_start = _parse_date(start_date) if start_date is not None else None
        parsed_end = _parse_date(end_date) if end_date is not None else None
        if parsed_start is not None and parsed_end is not None and parsed_end < parsed_start:
            raise ValueError("end_date 必须晚于或等于 start_date")

        table_dir = self._data_dir / table_name
        if not table_dir.exists():
            raise FileNotFoundError(
                f"缺少 {sync_table} 数据，请先运行 `python main.py sync --table {sync_table}`"
            )

        selected = _parse_fields(fields, columns)
        where = []
        params = []
        if ts_code is not None:
            codes = [code.strip() for code in ts_code.split(",") if code.strip()]
            placeholders = ", ".join("?" for _ in codes)
            where.append(f"{code_column} IN ({placeholders})")
            params.extend(codes)
        if trade_date is not None:
            where.append("trade_date = ?")
            params.append(_parse_date(trade_date))
        if parsed_start is not None:
            where.append("trade_date >= ?")
            params.append(parsed_start)
        if parsed_end is not None:
            where.append("trade_date <= ?")
            params.append(parsed_end)

        pattern = table_dir / "date=*" / "data.parquet"
        sql = f"SELECT {', '.join(selected)} FROM read_parquet(?, hive_partitioning=true)"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY ts_code, trade_date"

        df = self._execute_df(sql, [str(pattern), *params])
        return _format_date_columns(df, ["trade_date"])

    def _query_full_dataset(
        self,
        table_name: str,
        columns: list[str],
        ts_code: str | None,
        period: str | None,
        fields: str | list[str] | None,
        date_columns: list[str] | None = None,
    ) -> pd.DataFrame:
        table_dir = self._data_dir / table_name
        legacy_path = table_dir / "data.parquet"
        period_pattern = table_dir / "period=*" / "data.parquet"
        has_period_partitions = any(table_dir.glob("period=*/data.parquet"))
        if not legacy_path.exists() and not has_period_partitions:
            raise FileNotFoundError(
                f"缺少 {table_name} 数据，请先运行 `python main.py sync --table {table_name}`"
            )

        selected = _parse_fields(fields, columns)
        where = []
        params = []
        if ts_code is not None:
            codes = [code.strip() for code in ts_code.split(",") if code.strip()]
            placeholders = ", ".join("?" for _ in codes)
            where.append(f"ts_code IN ({placeholders})")
            params.extend(codes)
        parsed_period = _parse_date(period) if period is not None else None
        if parsed_period is not None:
            where.append("end_date = ?")
            params.append(parsed_period)

        if has_period_partitions and parsed_period is not None:
            source = table_dir / f"period={parsed_period:%Y%m%d}" / "data.parquet"
            if not source.exists():
                return pd.DataFrame(columns=selected)
            read_expr = "read_parquet(?)"
        elif has_period_partitions:
            source = period_pattern
            read_expr = "read_parquet(?, hive_partitioning=true)"
        else:
            source = legacy_path
            read_expr = "read_parquet(?)"

        sql = f"SELECT {', '.join(selected)} FROM {read_expr}"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY ts_code, end_date"

        df = self._execute_df(sql, [str(source), *params])
        return _format_date_columns(df, date_columns or FINANCIAL_DATE_COLS)


def pro_api(config_path: str | Path = "config/settings.toml") -> LocalPro:
    cfg = load_config(Path(config_path))
    return LocalPro(
        cfg.data_dir,
        minute_stock_dir=cfg.minute_stock_dir,
        minute_etf_dir=cfg.minute_etf_dir,
        minute_catalog_path=cfg.db_path.with_name("minute_catalog.parquet"),
    )


def _parse_fields(fields: str | list[str] | None, default_columns: list[str]) -> list[str]:
    if fields is None:
        return list(default_columns)
    if isinstance(fields, str):
        parsed = [field.strip() for field in fields.split(",") if field.strip()]
    else:
        parsed = list(fields)
    unknown = [field for field in parsed if field not in default_columns]
    if unknown:
        raise ValueError(f"未知字段: {', '.join(unknown)}")
    return parsed


def _parse_date(value: str):
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"日期格式无效: {value}")


def _parse_datetime(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value
    try:
        parsed = pd.to_datetime(value)
    except (TypeError, ValueError) as e:
        raise ValueError(f"时间格式无效: {value}") from e
    if pd.isna(parsed):
        raise ValueError(f"时间格式无效: {value}")
    if getattr(parsed, "tzinfo", None) is not None:
        parsed = parsed.tz_localize(None)
    return parsed.to_pydatetime()


def _parse_minute_code(
    ts_code: str,
    exchange: str | None = None,
) -> tuple[str, str | None]:
    value = ts_code.strip()
    if not value:
        raise ValueError("ts_code 不能为空")
    if "." in value:
        symbol, suffix = value.split(".", 1)
        exchange = suffix
    else:
        symbol = value
    aliases = {
        "SSE": "SH",
        "SZSE": "SZ",
        "BSE": "BJ",
    }
    normalized_exchange = aliases.get(exchange.upper(), exchange.upper()) if exchange else None
    if normalized_exchange is not None and normalized_exchange not in {"SH", "SZ", "BJ"}:
        raise ValueError("exchange 只能是 SH、SZ、BJ、SSE、SZSE 或 BSE")
    return symbol, normalized_exchange


def _parse_is_open(value: str | int | bool) -> bool:
    if isinstance(value, bool):
        return value
    if value in (1, "1"):
        return True
    if value in (0, "0"):
        return False
    raise ValueError("is_open 只能是 True、False、1、0、'1' 或 '0'")


def _format_date_columns(df: pd.DataFrame, date_columns: list[str]) -> pd.DataFrame:
    for column in date_columns:
        if column not in df.columns:
            continue
        formatted = pd.to_datetime(df[column], errors="coerce").dt.strftime("%Y%m%d")
        df[column] = formatted.astype(object)
        df.loc[formatted.isna(), column] = None
    return df
