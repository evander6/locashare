from datetime import date
from typing import Sequence

import pandas as pd
import tushare as ts
from loguru import logger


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
DAILY_COLS = [
    "ts_code",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "change",
    "pct_chg",
    "vol",
    "amount",
]
TRADE_CAL_COLS = ["exchange", "cal_date", "is_open", "pretrade_date"]
ADJ_FACTOR_COLS = ["ts_code", "trade_date", "adj_factor"]
FUND_BASIC_COLS = [
    "ts_code",
    "name",
    "management",
    "custodian",
    "fund_type",
    "found_date",
    "due_date",
    "list_date",
    "issue_date",
    "delist_date",
    "issue_amount",
    "m_fee",
    "c_fee",
    "duration_year",
    "p_value",
    "min_amount",
    "exp_return",
    "benchmark",
    "status",
    "invest_type",
    "type",
    "trustee",
    "purc_startdate",
    "redm_startdate",
    "market",
]
FUND_DAILY_COLS = [
    "ts_code",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "change",
    "pct_chg",
    "vol",
    "amount",
]
INDEX_DAILY_COLS = [
    "ts_code",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "change",
    "pct_chg",
    "vol",
    "amount",
]
DAILY_BASIC_COLS = [
    "ts_code",
    "trade_date",
    "close",
    "turnover_rate",
    "turnover_rate_f",
    "volume_ratio",
    "pe",
    "pe_ttm",
    "pb",
    "ps",
    "ps_ttm",
    "dv_ratio",
    "dv_ttm",
    "total_share",
    "float_share",
    "free_share",
    "total_mv",
    "circ_mv",
]
STK_LIMIT_COLS = ["trade_date", "ts_code", "up_limit", "down_limit"]
SUSPEND_D_COLS = ["ts_code", "trade_date", "suspend_timing"]
MONEYFLOW_COLS = [
    "ts_code",
    "trade_date",
    "buy_sm_vol",
    "buy_sm_amount",
    "sell_sm_vol",
    "sell_sm_amount",
    "buy_md_vol",
    "buy_md_amount",
    "sell_md_vol",
    "sell_md_amount",
    "buy_lg_vol",
    "buy_lg_amount",
    "sell_lg_vol",
    "sell_lg_amount",
    "buy_elg_vol",
    "buy_elg_amount",
    "sell_elg_vol",
    "sell_elg_amount",
    "net_mf_vol",
    "net_mf_amount",
]
INDEX_WEIGHT_COLS = ["index_code", "con_code", "trade_date", "weight"]
INCOME_COLS = [
    "ts_code",
    "ann_date",
    "f_ann_date",
    "end_date",
    "report_type",
    "comp_type",
    "basic_eps",
    "diluted_eps",
    "total_revenue",
    "revenue",
    "operate_profit",
    "total_profit",
    "n_income",
    "n_income_attr_p",
    "update_flag",
]
BALANCESHEET_COLS = [
    "ts_code",
    "ann_date",
    "f_ann_date",
    "end_date",
    "report_type",
    "comp_type",
    "total_assets",
    "total_liab",
    "total_hldr_eqy_exc_min_int",
    "total_hldr_eqy_inc_min_int",
    "total_share",
    "update_flag",
]
CASHFLOW_COLS = [
    "ts_code",
    "ann_date",
    "f_ann_date",
    "end_date",
    "comp_type",
    "net_profit",
    "c_fr_sale_sg",
    "n_cashflow_act",
    "n_cashflow_inv_act",
    "n_cash_flows_fnc_act",
    "free_cashflow",
    "update_flag",
]
FINA_INDICATOR_COLS = [
    "ts_code",
    "ann_date",
    "end_date",
    "eps",
    "dt_eps",
    "total_revenue_ps",
    "revenue_ps",
    "capital_rese_ps",
    "surplus_rese_ps",
    "undist_profit_ps",
    "extra_item",
    "profit_dedt",
    "gross_margin",
    "roe",
    "roe_dt",
    "roa",
    "npta",
    "debt_to_assets",
    "assets_turn",
    "update_flag",
]
DIVIDEND_COLS = [
    "ts_code",
    "end_date",
    "ann_date",
    "div_proc",
    "stk_div",
    "stk_bo_rate",
    "stk_co_rate",
    "cash_div",
    "cash_div_tax",
    "record_date",
    "ex_date",
    "pay_date",
    "div_listdate",
    "imp_ann_date",
]
FUT_BASIC_COLS = [
    "ts_code", "symbol", "exchange", "name", "fut_code", "multiplier",
    "trade_unit", "per_unit", "quote_unit", "quote_unit_desc", "d_mode_desc",
    "list_date", "delist_date", "last_ddate", "trade_time_desc",
]
FUT_DAILY_COLS = [
    "ts_code", "trade_date", "pre_close", "pre_settle", "open", "high", "low",
    "close", "settle", "change1", "change2", "vol", "amount", "oi", "oi_chg",
    "delv_settle",
]
FUT_HOLDING_COLS = ["trade_date", "symbol", "broker", "vol", "vol_chg", "long_hld", "long_chg", "short_hld", "short_chg", "exchange"]
FUT_WSR_COLS = ["trade_date", "symbol", "fut_name", "warehouse", "wh_id", "pre_vol", "vol", "vol_chg", "area", "year", "grade", "brand", "place", "pd", "is_ct", "unit", "exchange"]
FUT_SETTLE_COLS = ["ts_code", "trade_date", "settle", "trading_fee_rate", "trading_fee", "delivery_fee", "b_hedging_margin_rate", "s_hedging_margin_rate", "long_margin_rate", "short_margin_rate", "offset_today_fee", "exchange", "fee_unit", "fee_type"]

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

# Tushare 财务接口要求 ts_code；将多个代码合并到一次请求，避免逐只请求。
FINANCIAL_CODE_BATCH_SIZE = 100


def _convert_date_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    for column in columns:
        if column not in df.columns:
            continue
        df[column] = pd.to_datetime(
            df[column], format="%Y%m%d", errors="coerce"
        ).apply(lambda x: x.date() if not pd.isnull(x) else None)
    return df


def _ensure_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    for column in columns:
        if column not in df.columns:
            df[column] = None
    return df[columns]


class TushareFetcher:
    def __init__(self, token: str):
        self._pro = ts.pro_api(token)

    def fetch_basic(self) -> pd.DataFrame:
        logger.info("拉取股票基础信息")
        df = self._pro.stock_basic(
            exchange="",
            list_status="L,D,P,G",
            fields=",".join(BASIC_COLS),
        )
        df["list_date"] = pd.to_datetime(
            df["list_date"], format="%Y%m%d", errors="coerce"
        ).dt.date
        df["delist_date"] = pd.to_datetime(
            df["delist_date"], format="%Y%m%d", errors="coerce"
        ).apply(lambda x: x.date() if not pd.isnull(x) else None)
        return df[BASIC_COLS]

    def fetch_fund_basic(self) -> pd.DataFrame:
        logger.info("拉取 ETF 基础信息")
        df = self._pro.fund_basic(
            market="E",
            status="L",
            fields=",".join(FUND_BASIC_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=FUND_BASIC_COLS)
        for column in FUND_BASIC_DATE_COLS:
            df[column] = pd.to_datetime(
                df[column], format="%Y%m%d", errors="coerce"
            ).apply(lambda x: x.date() if not pd.isnull(x) else None)
        return df[FUND_BASIC_COLS]

    def fetch_fut_basic(self, exchange: str | None = None) -> pd.DataFrame:
        logger.info(f"拉取期货合约基础信息: {exchange or '全部交易所'}")
        kwargs = {"fields": ",".join(FUT_BASIC_COLS)}
        if exchange:
            kwargs["exchange"] = exchange
        df = self._pro.fut_basic(**kwargs)
        if df is None or df.empty:
            return pd.DataFrame(columns=FUT_BASIC_COLS)
        df = _convert_date_columns(df, ["list_date", "delist_date", "last_ddate"])
        return _ensure_columns(df, FUT_BASIC_COLS)

    def fetch_fut_daily(
        self, trade_date: date, exchange: str
    ) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        logger.info(f"拉取期货日线 {exchange}: {trade_date_str}")
        df = self._pro.fut_daily(
            trade_date=trade_date_str,
            exchange=exchange,
            fields=",".join(FUT_DAILY_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=FUT_DAILY_COLS)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, FUT_DAILY_COLS)

    def _fetch_fut_report(self, api_name: str, columns: list[str], trade_date: date, exchange: str) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        df = getattr(self._pro, api_name)(
            trade_date=trade_date_str, exchange=exchange, fields=",".join(columns)
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=columns)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, columns)

    def fetch_fut_holding(self, trade_date: date, exchange: str) -> pd.DataFrame:
        logger.info(f"拉取期货成交持仓排名 {exchange}: {trade_date:%Y%m%d}")
        return self._fetch_fut_report("fut_holding", FUT_HOLDING_COLS, trade_date, exchange)

    def fetch_fut_wsr(self, trade_date: date, exchange: str) -> pd.DataFrame:
        logger.info(f"拉取期货仓单日报 {exchange}: {trade_date:%Y%m%d}")
        return self._fetch_fut_report("fut_wsr", FUT_WSR_COLS, trade_date, exchange)

    def fetch_fut_settle(self, trade_date: date, exchange: str) -> pd.DataFrame:
        logger.info(f"拉取期货结算参数 {exchange}: {trade_date:%Y%m%d}")
        return self._fetch_fut_report("fut_settle", FUT_SETTLE_COLS, trade_date, exchange)

    def fetch_daily_kline(self, trade_date: date) -> pd.DataFrame:
        return self.fetch_daily_kline_range(trade_date, trade_date)

    def fetch_daily_kline_range(self, start_date: date, end_date: date) -> pd.DataFrame:
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        logger.info(f"拉取日线行情: {start_str} - {end_str}")
        df = self._pro.daily(
            start_date=start_str,
            end_date=end_str,
            fields=",".join(DAILY_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=DAILY_COLS)
        df["trade_date"] = pd.to_datetime(
            df["trade_date"], format="%Y%m%d"
        ).dt.date
        return df[DAILY_COLS]

    def fetch_fund_daily(self, trade_date: date) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        logger.info(f"拉取 ETF 日行情: {trade_date_str}")
        df = self._pro.fund_daily(
            trade_date=trade_date_str,
            fields=",".join(FUND_DAILY_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=FUND_DAILY_COLS)
        df["trade_date"] = pd.to_datetime(
            df["trade_date"], format="%Y%m%d"
        ).dt.date
        return df[FUND_DAILY_COLS]

    def fetch_index_daily(self, ts_code: str, trade_date: date) -> pd.DataFrame:
        return self.fetch_index_daily_range(ts_code, trade_date, trade_date)

    def fetch_index_daily_range(
        self,
        ts_code: str,
        start_date: date,
        end_date: date,
    ) -> pd.DataFrame:
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        logger.info(f"拉取指数日行情 {ts_code}: {start_str} - {end_str}")
        df = self._pro.index_daily(
            ts_code=ts_code,
            start_date=start_str,
            end_date=end_str,
            fields=",".join(INDEX_DAILY_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=INDEX_DAILY_COLS)
        df["trade_date"] = pd.to_datetime(
            df["trade_date"], format="%Y%m%d"
        ).dt.date
        return df[INDEX_DAILY_COLS]

    def fetch_daily_basic(self, trade_date: date) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        logger.info(f"拉取每日指标: {trade_date_str}")
        df = self._pro.daily_basic(
            trade_date=trade_date_str,
            fields=",".join(DAILY_BASIC_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=DAILY_BASIC_COLS)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, DAILY_BASIC_COLS)

    def fetch_stk_limit(self, trade_date: date) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        logger.info(f"拉取涨跌停价格: {trade_date_str}")
        df = self._pro.stk_limit(
            trade_date=trade_date_str,
            fields=",".join(STK_LIMIT_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=STK_LIMIT_COLS)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, STK_LIMIT_COLS)

    def fetch_suspend_d(self, trade_date: date) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        logger.info(f"拉取停复牌: {trade_date_str}")
        df = self._pro.suspend_d(
            trade_date=trade_date_str,
            fields=",".join(SUSPEND_D_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=SUSPEND_D_COLS)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, SUSPEND_D_COLS)

    def fetch_moneyflow(self, trade_date: date) -> pd.DataFrame:
        trade_date_str = trade_date.strftime("%Y%m%d")
        logger.info(f"拉取资金流向: {trade_date_str}")
        df = self._pro.moneyflow(
            trade_date=trade_date_str,
            fields=",".join(MONEYFLOW_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=MONEYFLOW_COLS)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, MONEYFLOW_COLS)

    def fetch_index_weight_range(
        self,
        index_code: str,
        start_date: date,
        end_date: date,
    ) -> pd.DataFrame:
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        logger.info(f"拉取指数权重 {index_code}: {start_str} - {end_str}")
        df = self._pro.index_weight(
            index_code=index_code,
            start_date=start_str,
            end_date=end_str,
            fields=",".join(INDEX_WEIGHT_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=INDEX_WEIGHT_COLS)
        df = _convert_date_columns(df, ["trade_date"])
        return _ensure_columns(df, INDEX_WEIGHT_COLS)

    def fetch_income(
        self, period: str, ts_codes: Sequence[str] | None = None
    ) -> pd.DataFrame:
        return self._fetch_financial("income", period, INCOME_COLS, ts_codes)

    def fetch_balancesheet(
        self, period: str, ts_codes: Sequence[str] | None = None
    ) -> pd.DataFrame:
        return self._fetch_financial("balancesheet", period, BALANCESHEET_COLS, ts_codes)

    def fetch_cashflow(
        self, period: str, ts_codes: Sequence[str] | None = None
    ) -> pd.DataFrame:
        return self._fetch_financial("cashflow", period, CASHFLOW_COLS, ts_codes)

    def fetch_fina_indicator(
        self, period: str, ts_codes: Sequence[str] | None = None
    ) -> pd.DataFrame:
        return self._fetch_financial("fina_indicator", period, FINA_INDICATOR_COLS, ts_codes)

    def _fetch_financial(
        self,
        api_name: str,
        period: str,
        columns: list[str],
        ts_codes: Sequence[str] | None = None,
    ) -> pd.DataFrame:
        logger.info(f"拉取财务数据 {api_name}: {period}")
        if not ts_codes:
            raise ValueError("财务接口必须提供至少一个 ts_code，请先同步 basic 表")

        codes = list(dict.fromkeys(str(code).strip() for code in ts_codes if str(code).strip()))
        frames: list[pd.DataFrame] = []
        api = getattr(self._pro, api_name)
        for start in range(0, len(codes), FINANCIAL_CODE_BATCH_SIZE):
            code_batch = codes[start : start + FINANCIAL_CODE_BATCH_SIZE]
            df = api(
                ts_code=",".join(code_batch),
                period=period,
                fields=",".join(columns),
            )
            if df is None or df.empty:
                continue
            df = _convert_date_columns(df, FINANCIAL_DATE_COLS)
            frames.append(_ensure_columns(df, columns))

        if not frames:
            return pd.DataFrame(columns=columns)
        return pd.concat(frames, ignore_index=True)

    def fetch_dividend_range(self, start_date: date, end_date: date) -> pd.DataFrame:
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        logger.info(f"拉取分红送股: {start_str} - {end_str}")
        df = self._pro.dividend(
            ann_date=start_str,
            end_date=end_str,
            fields=",".join(DIVIDEND_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=DIVIDEND_COLS)
        df = _convert_date_columns(df, DIVIDEND_DATE_COLS)
        return _ensure_columns(df, DIVIDEND_COLS)

    def fetch_adj_factor(self, trade_date: date) -> pd.DataFrame:
        return self.fetch_adj_factor_range(trade_date, trade_date)

    def fetch_adj_factor_range(self, start_date: date, end_date: date) -> pd.DataFrame:
        start_str = start_date.strftime("%Y%m%d")
        end_str = end_date.strftime("%Y%m%d")
        logger.info(f"拉取复权因子: {start_str} - {end_str}")
        df = self._pro.adj_factor(
            start_date=start_str,
            end_date=end_str,
            fields=",".join(ADJ_FACTOR_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=ADJ_FACTOR_COLS)
        df["trade_date"] = pd.to_datetime(
            df["trade_date"], format="%Y%m%d"
        ).dt.date
        return df[ADJ_FACTOR_COLS]

    def fetch_trade_cal(self, exchange: str) -> pd.DataFrame:
        today = date.today().strftime("%Y%m%d")
        logger.info(f"拉取交易日历: {exchange}")
        df = self._pro.trade_cal(
            exchange=exchange,
            start_date="19900101",
            end_date=today,
            fields=",".join(TRADE_CAL_COLS),
        )
        if df is None or df.empty:
            return pd.DataFrame(columns=TRADE_CAL_COLS)
        df["cal_date"] = pd.to_datetime(
            df["cal_date"], format="%Y%m%d", errors="coerce"
        ).dt.date
        df["pretrade_date"] = pd.to_datetime(
            df["pretrade_date"], format="%Y%m%d", errors="coerce"
        ).apply(lambda x: x.date() if not pd.isnull(x) else None)
        df["is_open"] = df["is_open"].astype(str).map({"1": True, "0": False}).astype(object)
        return df[TRADE_CAL_COLS]
