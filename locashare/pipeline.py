import datetime as dt
from datetime import date, timedelta
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed
import random
import threading
import time
from typing import Callable

import pandas as pd
from loguru import logger

from locashare.config import Config
from locashare.fetcher import FUT_DAILY_COLS, FUND_DAILY_COLS, TushareFetcher
from locashare.notifier import Notifier
from locashare.storage import (
    MetaStore,
    adj_factor_partition_exists,
    daily_kline_partition_exists,
    dataset_date_partition_exists,
    fund_daily_partition_exists,
    fut_daily_partition_exists,
    index_daily_partition_exists,
    migrate_dataset_full_to_periods,
    read_basic,
    read_dataset_by_period,
    write_adj_factor,
    write_basic,
    write_daily_kline,
    write_dataset_by_date,
    write_dataset_by_period,
    write_fund_basic,
    write_fund_daily,
    write_fut_basic,
    write_fut_daily,
    write_fut_report,
    write_index_daily,
    write_trade_cal,
)


FIRST_DATE = date(2000, 1, 1)
BATCH_TRADING_DAYS = 60
REQUEST_PAUSE_SECONDS = 0.2
DIVIDEND_REFRESH_OVERLAP_DAYS = 30
EXCHANGES = ["SSE", "SZSE", "CFFEX", "SHFE", "CZCE", "DCE", "INE"]
TABLE_LABELS = {
    "trade_cal": "交易日历",
    "basic": "股票基础信息",
    "daily_kline": "日线行情",
    "adj_factor": "复权因子",
    "fund_basic": "ETF 基础信息",
    "fund_daily": "ETF 日行情",
    "fut_basic": "期货合约基础信息",
    "fut_daily": "期货日行情",
    "fut_holding": "期货成交持仓排名",
    "fut_wsr": "期货仓单日报",
    "fut_settle": "期货结算参数",
    "index_daily": "指数日行情",
    "daily_basic": "每日指标",
    "stk_limit": "涨跌停价格",
    "suspend_d": "停复牌",
    "moneyflow": "资金流向",
    "index_weight": "指数成分权重",
    "income": "利润表",
    "balancesheet": "资产负债表",
    "cashflow": "现金流量表",
    "fina_indicator": "财务指标",
    "dividend": "分红送股",
}


def _chunked(values: list[date], size: int) -> list[list[date]]:
    return [values[i : i + size] for i in range(0, len(values), size)]


@dataclass
class _SyncStats:
    added_days: int = 0
    split_count: int = 0
    missing_days: int = 0


@dataclass
class _FundDailyTaskResult:
    trade_date: date
    attempts: int
    wrote: bool


class _RequestLimiter:
    def __init__(self, requests_per_second: float):
        if requests_per_second <= 0:
            raise ValueError("requests_per_second 必须大于 0")
        self._min_interval = 1.0 / requests_per_second
        self._next_allowed_at = 0.0
        self._lock = threading.Lock()

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()
            scheduled_at = max(self._next_allowed_at, now)
            self._next_allowed_at = scheduled_at + self._min_interval

        wait_seconds = scheduled_at - now
        if wait_seconds > 0:
            time.sleep(wait_seconds)


class Pipeline:
    def __init__(self, cfg: Config, fetcher: TushareFetcher, notifier: Notifier):
        self._cfg = cfg
        self._fetcher = fetcher
        self._notifier = notifier
        self._meta = MetaStore(cfg.db_path)

    def sync_basic(self) -> None:
        today = date.today()
        try:
            df = self._fetcher.fetch_basic()
            write_basic(self._cfg.data_dir, df)
            self._meta.update_last_date("basic", today)
            logger.info(f"股票基础信息同步完成: {len(df)} 条")
        except Exception as e:
            logger.error(f"basic 同步失败: {e}")
            self._notifier.send(f"basic 同步失败: {e}")
            raise

    def sync_fund_basic(self) -> None:
        today = date.today()
        try:
            df = self._fetcher.fetch_fund_basic()
            write_fund_basic(self._cfg.data_dir, df)
            self._meta.update_last_date("fund_basic", today)
            logger.info(f"ETF 基础信息同步完成: {len(df)} 条")
        except Exception as e:
            logger.error(f"fund_basic 同步失败: {e}")
            self._notifier.send(f"fund_basic 同步失败: {e}")
            raise

    def sync_fut_basic(self) -> None:
        today = date.today()
        try:
            df = self._fetcher.fetch_fut_basic()
            write_fut_basic(self._cfg.data_dir, df)
            self._meta.update_last_date("fut_basic", today)
            logger.info(f"期货合约基础信息同步完成: {len(df)} 条")
        except Exception as e:
            logger.error(f"fut_basic 同步失败: {e}")
            self._notifier.send(f"fut_basic 同步失败: {e}")
            raise

    def sync_fut_daily(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        self._sync_named_partitioned_by_day(
            table_name="fut_daily",
            start_date=start_date,
            end_date=end_date,
            fetch_day=lambda trade_date: pd.concat(
                [
                    self._fetcher.fetch_fut_daily(trade_date, exchange)
                    for exchange in ("CFFEX", "DCE", "CZCE", "SHFE", "INE", "GFEX")
                ],
                ignore_index=True,
            ),
        )

    def _sync_fut_report(self, table_name: str, fetch_method: str, start_date: date | None, end_date: date | None) -> None:
        exchanges = ("CFFEX", "DCE", "CZCE", "SHFE", "INE", "GFEX")
        self._sync_named_partitioned_by_day(
            table_name=table_name,
            start_date=start_date,
            end_date=end_date,
            fetch_day=lambda trade_date: pd.concat(
                [getattr(self._fetcher, fetch_method)(trade_date, exchange) for exchange in exchanges],
                ignore_index=True,
            ),
        )

    def sync_fut_holding(self, start_date: date | None = None, end_date: date | None = None) -> None:
        self._sync_fut_report("fut_holding", "fetch_fut_holding", start_date, end_date)

    def sync_fut_wsr(self, start_date: date | None = None, end_date: date | None = None) -> None:
        self._sync_fut_report("fut_wsr", "fetch_fut_wsr", start_date, end_date)

    def sync_fut_settle(self, start_date: date | None = None, end_date: date | None = None) -> None:
        self._sync_fut_report("fut_settle", "fetch_fut_settle", start_date, end_date)

    def sync_trade_cal(self) -> None:
        try:
            for exchange in EXCHANGES:
                df = self._fetcher.fetch_trade_cal(exchange)
                write_trade_cal(self._cfg.data_dir, exchange, df)
                logger.info(f"交易日历 {exchange} 写入完成: {len(df)} 条")
            self._meta.load_trade_cal_from_parquet(self._cfg.data_dir)
            self._meta.update_last_date("trade_cal", date.today())
            logger.info("交易日历全部同步完成")
        except Exception as e:
            logger.error(f"trade_cal 同步失败: {e}")
            self._notifier.send(f"trade_cal 同步失败: {e}")
            raise

    def _sync_partitioned_series(
        self,
        *,
        table_name: str,
        start_date: date | None,
        end_date: date | None,
        fetch_range: Callable[[date, date], pd.DataFrame],
        partition_exists: Callable[[object, date], bool],
        write_partition: Callable[[object, date, pd.DataFrame], None],
        single_day_missing_mode: str = "skip",
    ) -> None:
        today = date.today()
        last = self._meta.get_last_date(table_name)
        table_label = TABLE_LABELS.get(table_name, table_name)

        if start_date is None:
            start = (last + timedelta(days=1)) if last else FIRST_DATE
            end = today
        else:
            start = start_date
            end = end_date or today

        if start_date is None and start > end:
            logger.info(f"{table_label}已是最新，无需同步")
            return

        if start > end:
            raise ValueError("start_date 必须早于或等于 end_date")

        trading_days = self._meta.get_trading_days("SSE", start, end)
        if not trading_days and self._meta.get_last_date("trade_cal") is None:
            raise RuntimeError(
                "DuckDB 中没有 SSE 交易日历数据，请先运行 "
                "python main.py sync --table trade_cal"
            )

        if not trading_days:
            logger.info("指定范围内没有交易日，无需同步")
            return

        pending_days = [
            trade_date
            for trade_date in trading_days
            if not partition_exists(self._cfg.data_dir, trade_date)
        ]
        skipped_existing = len(trading_days) - len(pending_days)
        if not pending_days:
            logger.info(f"{table_label}在指定范围内没有需要同步的数据")
            return

        stats = _SyncStats()

        try:
            for batch in _chunked(pending_days, BATCH_TRADING_DAYS):
                self._sync_days_recursively(
                    table_name=table_name,
                    table_label=table_label,
                    pending_days=batch,
                    fetch_range=fetch_range,
                    partition_exists=partition_exists,
                    write_partition=write_partition,
                    single_day_missing_mode=single_day_missing_mode,
                    sleep_after_fetch=True,
                    stats=stats,
                    frontier_ref=lambda trade_date: self._update_frontier(table_name, trade_date),
                )
        except Exception as e:
            logger.error(f"{table_label}同步失败: {e}")
            self._notifier.send(f"{table_name} 同步失败: {e}")
            raise

        msg = (
            f"{table_label}同步完成: 新增 {stats.added_days} 个交易日, "
            f"递归拆分 {stats.split_count} 次, "
            f"不可恢复缺口 {stats.missing_days} 个, "
            f"跳过已存在 {skipped_existing} 个交易日, 范围内共 {len(trading_days)} 个交易日"
        )
        logger.info(msg)
        self._notifier.send(msg)

    def _normalize_trade_date(self, value: object) -> date:
        if isinstance(value, dt.date):
            return value
        return pd.Timestamp(value).date()

    def _extract_trade_dates(self, df: pd.DataFrame) -> set[date]:
        if df is None or df.empty or "trade_date" not in df.columns:
            return set()
        return {
            self._normalize_trade_date(value)
            for value in df["trade_date"].tolist()
            if not pd.isna(value)
        }

    def _write_grouped_rows(
        self,
        *,
        table_name: str,
        pending_days: list[date],
        df: pd.DataFrame,
        partition_exists: Callable[[object, date], bool],
        write_partition: Callable[[object, date, pd.DataFrame], None],
        stats: _SyncStats,
        frontier_ref: Callable[[date], None],
    ) -> None:
        if df is None or df.empty or "trade_date" not in df.columns:
            return
        pending_set = set(pending_days)
        for trade_date, day_df in df.groupby("trade_date", sort=True):
            normalized = self._normalize_trade_date(trade_date)
            if normalized not in pending_set or day_df.empty:
                continue
            if partition_exists(self._cfg.data_dir, normalized):
                continue
            write_partition(self._cfg.data_dir, normalized, day_df)
            stats.added_days += 1
            frontier_ref(normalized)

    def _sync_days_recursively(
        self,
        *,
        table_name: str,
        table_label: str,
        pending_days: list[date],
        fetch_range: Callable[[date, date], pd.DataFrame],
        partition_exists: Callable[[object, date], bool],
        write_partition: Callable[[object, date, pd.DataFrame], None],
        single_day_missing_mode: str,
        sleep_after_fetch: bool,
        stats: _SyncStats,
        frontier_ref: Callable[[date], None],
    ) -> None:
        if not pending_days:
            return

        batch_start = pending_days[0]
        batch_end = pending_days[-1]
        try:
            df = fetch_range(batch_start, batch_end)
            if sleep_after_fetch:
                time.sleep(REQUEST_PAUSE_SECONDS)
        except Exception as e:
            logger.error(f"{table_label} {batch_start} - {batch_end} 同步失败: {e}")
            raise

        if df is None:
            df = pd.DataFrame()

        self._write_grouped_rows(
            table_name=table_name,
            pending_days=pending_days,
            df=df,
            partition_exists=partition_exists,
            write_partition=write_partition,
            stats=stats,
            frontier_ref=frontier_ref,
        )

        actual_days = self._extract_trade_dates(df)
        missing_days = [trade_date for trade_date in pending_days if trade_date not in actual_days]
        if not missing_days:
            return

        if len(pending_days) == 1:
            trade_date = pending_days[0]
            if single_day_missing_mode == "write_empty":
                if partition_exists(self._cfg.data_dir, trade_date):
                    return
                empty_df = df.iloc[0:0].copy() if isinstance(df, pd.DataFrame) else pd.DataFrame()
                write_partition(self._cfg.data_dir, trade_date, empty_df)
                stats.added_days += 1
                frontier_ref(trade_date)
                return
            if single_day_missing_mode == "skip":
                return

            stats.missing_days += 1
            raise RuntimeError(f"{table_name} {trade_date} 同步失败: 单日数据缺失")

        stats.split_count += 1
        midpoint = max(1, len(missing_days) // 2)
        self._sync_days_recursively(
            table_name=table_name,
            table_label=table_label,
            pending_days=missing_days[:midpoint],
            fetch_range=fetch_range,
            partition_exists=partition_exists,
            write_partition=write_partition,
            single_day_missing_mode=single_day_missing_mode,
            sleep_after_fetch=False,
            stats=stats,
            frontier_ref=frontier_ref,
        )
        self._sync_days_recursively(
            table_name=table_name,
            table_label=table_label,
            pending_days=missing_days[midpoint:],
            fetch_range=fetch_range,
            partition_exists=partition_exists,
            write_partition=write_partition,
            single_day_missing_mode=single_day_missing_mode,
            sleep_after_fetch=False,
            stats=stats,
            frontier_ref=frontier_ref,
        )

    def _update_frontier(self, table_name: str, trade_date: date) -> None:
        current = self._meta.get_last_date(table_name)
        if current is None or trade_date > current:
            self._meta.update_last_date(table_name, trade_date)

    def sync_daily_kline(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        single_day_missing_mode = "fail" if start_date is not None and end_date is not None and start_date == end_date else "skip"
        self._sync_partitioned_series(
            table_name="daily_kline",
            start_date=start_date,
            end_date=end_date,
            fetch_range=self._fetcher.fetch_daily_kline_range,
            partition_exists=daily_kline_partition_exists,
            write_partition=write_daily_kline,
            single_day_missing_mode=single_day_missing_mode,
        )

    def sync_adj_factor(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        single_day_missing_mode = "fail" if start_date is not None and end_date is not None and start_date == end_date else "skip"
        self._sync_partitioned_series(
            table_name="adj_factor",
            start_date=start_date,
            end_date=end_date,
            fetch_range=self._fetcher.fetch_adj_factor_range,
            partition_exists=adj_factor_partition_exists,
            write_partition=write_adj_factor,
            single_day_missing_mode=single_day_missing_mode,
        )

    def sync_fund_daily(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
        workers: int | None = None,
        requests_per_second: float | None = None,
        max_retries: int | None = None,
        initial_backoff_seconds: float | None = None,
    ) -> None:
        worker_count = int(workers if workers is not None else self._cfg.fund_daily_workers)
        per_second = (
            float(requests_per_second)
            if requests_per_second is not None
            else self._cfg.fund_daily_requests_per_second
        )
        retry_count = int(max_retries if max_retries is not None else self._cfg.fund_daily_max_retries)
        backoff_seconds = (
            float(initial_backoff_seconds)
            if initial_backoff_seconds is not None
            else self._cfg.fund_daily_initial_backoff_seconds
        )
        if worker_count <= 0:
            raise ValueError("workers 必须大于 0")
        if retry_count <= 0:
            raise ValueError("max_retries 必须大于 0")
        if backoff_seconds < 0:
            raise ValueError("initial_backoff_seconds 不能小于 0")

        today = date.today()
        last = self._meta.get_last_date("fund_daily")
        if start_date is None:
            start = (last + timedelta(days=1)) if last is not None else FIRST_DATE
        else:
            start = start_date
        end = end_date or today
        if start > end:
            raise ValueError("start_date 必须早于或等于 end_date")

        trading_days = self._meta.get_trading_days("SSE", start, end)
        if not trading_days and self._meta.get_last_date("trade_cal") is None:
            raise RuntimeError(
                "DuckDB 中没有 SSE 交易日历数据，请先运行 "
                "python main.py sync --table trade_cal"
            )
        if not trading_days:
            logger.info("指定范围内没有交易日，无需同步")
            return

        pending_days = [
            trade_date
            for trade_date in trading_days
            if not fund_daily_partition_exists(self._cfg.data_dir, trade_date)
        ]
        skipped_existing = len(trading_days) - len(pending_days)
        if not pending_days:
            logger.info("ETF 日行情在指定范围内没有需要同步的数据")
            return

        limiter = _RequestLimiter(per_second)
        stats = _SyncStats()
        failures: list[tuple[date, Exception]] = []
        started_at = time.perf_counter()

        try:
            with ThreadPoolExecutor(max_workers=worker_count) as executor:
                batch_size = max(worker_count * 4, worker_count)
                for day_batch in _chunked(pending_days, batch_size):
                    futures = {
                        executor.submit(
                            self._sync_fund_daily_single_day,
                            trade_date,
                            limiter,
                            retry_count,
                            backoff_seconds,
                        ): trade_date
                        for trade_date in day_batch
                    }
                    for future in as_completed(futures):
                        trade_date = futures[future]
                        try:
                            result = future.result()
                        except Exception as exc:
                            failures.append((trade_date, exc))
                            continue
                        if result.wrote:
                            stats.added_days += 1
                            self._update_frontier("fund_daily", result.trade_date)
        except Exception as e:
            logger.error(f"ETF 日行情同步失败: {e}")
            self._notifier.send(f"fund_daily 同步失败: {e}")
            raise

        elapsed = time.perf_counter() - started_at
        if failures:
            failed_days = ", ".join(day.strftime("%Y-%m-%d") for day, _ in failures)
            msg = (
                f"ETF 日行情同步失败: 失败 {len(failures)} 个交易日 [{failed_days}], "
                f"新增 {stats.added_days} 个交易日, "
                f"跳过已存在 {skipped_existing} 个交易日, "
                f"总耗时 {elapsed:.2f}s"
            )
            logger.error(msg)
            self._notifier.send(f"fund_daily 同步失败: {msg}")
            raise RuntimeError(msg)

        msg = (
            f"ETF 日行情同步完成: 新增 {stats.added_days} 个交易日, "
            f"跳过已存在 {skipped_existing} 个交易日, "
            f"总耗时 {elapsed:.2f}s"
        )
        logger.info(msg)
        self._notifier.send(msg)

    def _normalize_fund_daily_frame(self, trade_date: date, df: pd.DataFrame | None) -> pd.DataFrame:
        if df is None or df.empty:
            return pd.DataFrame(columns=FUND_DAILY_COLS)
        if "trade_date" in df.columns:
            df = df[df["trade_date"] == trade_date]
        missing_cols = [column for column in FUND_DAILY_COLS if column not in df.columns]
        for column in missing_cols:
            df[column] = None
        return df[FUND_DAILY_COLS]

    def _fund_daily_retry_delay(
        self,
        attempt: int,
        initial_backoff_seconds: float,
    ) -> float:
        if initial_backoff_seconds <= 0:
            return 0.0
        base = initial_backoff_seconds * (2 ** (attempt - 1))
        jitter = random.uniform(0, initial_backoff_seconds)
        return base + jitter

    def _sync_fund_daily_single_day(
        self,
        trade_date: date,
        limiter: _RequestLimiter,
        max_retries: int,
        initial_backoff_seconds: float,
    ) -> _FundDailyTaskResult:
        last_error: Exception | None = None
        for attempt in range(1, max_retries + 1):
            limiter.acquire()
            try:
                logger.info(f"拉取 ETF 日行情: {trade_date.strftime('%Y%m%d')} (attempt {attempt}/{max_retries})")
                df = self._fetcher.fetch_fund_daily(trade_date)
                normalized = self._normalize_fund_daily_frame(trade_date, df)
                write_fund_daily(self._cfg.data_dir, trade_date, normalized)
                return _FundDailyTaskResult(trade_date=trade_date, attempts=attempt, wrote=True)
            except Exception as exc:
                last_error = exc
                if attempt >= max_retries:
                    logger.error(f"ETF 日行情 {trade_date:%Y%m%d} 失败，已达到最大重试次数: {exc}")
                    raise
                delay = self._fund_daily_retry_delay(attempt, initial_backoff_seconds)
                logger.warning(
                    f"ETF 日行情 {trade_date:%Y%m%d} 第 {attempt} 次失败，"
                    f"{delay:.2f}s 后重试: {exc}"
                )
                if delay > 0:
                    time.sleep(delay)
        raise last_error or RuntimeError(f"ETF 日行情 {trade_date} 同步失败")

    def sync_index_daily(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        index_codes = self._cfg.index_daily_ts_codes
        if not index_codes:
            raise ValueError("配置项 index.daily_ts_codes 不能为空")

        def fetch_index_range(batch_start: date, batch_end: date) -> pd.DataFrame:
            frames = [
                self._fetcher.fetch_index_daily_range(ts_code, batch_start, batch_end)
                for ts_code in index_codes
            ]
            frames = [df for df in frames if df is not None and not df.empty]
            if not frames:
                return pd.DataFrame(columns=[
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
                ])
            return pd.concat(frames, ignore_index=True)

        self._sync_partitioned_series(
            table_name="index_daily",
            start_date=start_date,
            end_date=end_date,
            fetch_range=fetch_index_range,
            partition_exists=index_daily_partition_exists,
            write_partition=write_index_daily,
            single_day_missing_mode="write_empty",
        )

    def sync_daily_basic(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        self._sync_named_partitioned_by_day(
            table_name="daily_basic",
            start_date=start_date,
            end_date=end_date,
            fetch_day=self._fetcher.fetch_daily_basic,
        )

    def sync_stk_limit(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        self._sync_named_partitioned_by_day(
            table_name="stk_limit",
            start_date=start_date,
            end_date=end_date,
            fetch_day=self._fetcher.fetch_stk_limit,
        )

    def sync_suspend_d(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        self._sync_named_partitioned_by_day(
            table_name="suspend_d",
            start_date=start_date,
            end_date=end_date,
            fetch_day=self._fetcher.fetch_suspend_d,
        )

    def sync_moneyflow(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        self._sync_named_partitioned_by_day(
            table_name="moneyflow",
            start_date=start_date,
            end_date=end_date,
            fetch_day=self._fetcher.fetch_moneyflow,
        )

    def sync_index_weight(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        index_codes = self._cfg.index_daily_ts_codes
        if not index_codes:
            raise ValueError("配置项 index.daily_ts_codes 不能为空")

        def fetch_index_weight_range(batch_start: date, batch_end: date) -> pd.DataFrame:
            frames = [
                self._fetcher.fetch_index_weight_range(index_code, batch_start, batch_end)
                for index_code in index_codes
            ]
            frames = [df for df in frames if df is not None and not df.empty]
            if not frames:
                return pd.DataFrame(columns=["index_code", "con_code", "trade_date", "weight"])
            return pd.concat(frames, ignore_index=True)

        today = date.today()
        last = self._meta.get_last_date("index_weight")
        if start_date is None:
            start = (last + timedelta(days=1)) if last is not None else FIRST_DATE
        else:
            start = start_date
        end = end_date or today
        if start > end:
            logger.info("指数成分权重已是最新，无需同步")
            return

        trading_days = self._meta.get_trading_days("SSE", start, end)
        if not trading_days and self._meta.get_last_date("trade_cal") is None:
            raise RuntimeError(
                "DuckDB 中没有 SSE 交易日历数据，请先运行 "
                "python main.py sync --table trade_cal"
            )
        if not trading_days:
            logger.info("指定范围内没有交易日，无需同步")
            return

        added_days = 0
        batches = _chunked(trading_days, BATCH_TRADING_DAYS)
        try:
            for batch_index, batch in enumerate(batches):
                batch_start, batch_end = batch[0], batch[-1]
                df = fetch_index_weight_range(batch_start, batch_end)
                actual_days = set()
                if df is not None and not df.empty and "trade_date" in df.columns:
                    pending_set = set(batch)
                    for trade_date, day_df in df.groupby("trade_date", sort=True):
                        normalized = self._normalize_trade_date(trade_date)
                        if normalized not in pending_set:
                            continue
                        actual_days.add(normalized)
                        if dataset_date_partition_exists(
                            self._cfg.data_dir, "index_weight", normalized
                        ):
                            continue
                        write_dataset_by_date(
                            self._cfg.data_dir,
                            "index_weight",
                            normalized,
                            day_df,
                        )
                        added_days += 1

                # index_weight is sparse: a missing trade date is not a failed request.
                self._update_frontier("index_weight", batch_end)
                if batch_index < len(batches) - 1:
                    time.sleep(REQUEST_PAUSE_SECONDS)
                logger.info(
                    f"指数成分权重批次完成: {batch_start} - {batch_end}, "
                    f"返回 {len(actual_days)} 个报告日"
                )
        except Exception as e:
            logger.error(f"index_weight 同步失败: {e}")
            self._notifier.send(f"index_weight 同步失败: {e}")
            raise

        msg = f"指数成分权重同步完成: 新增 {added_days} 个报告日"
        logger.info(msg)
        self._notifier.send(msg)

    def sync_income(self, period: str) -> None:
        self._sync_full_dataset("income", period, self._fetcher.fetch_income)

    def sync_balancesheet(self, period: str) -> None:
        self._sync_full_dataset("balancesheet", period, self._fetcher.fetch_balancesheet)

    def sync_cashflow(self, period: str) -> None:
        self._sync_full_dataset("cashflow", period, self._fetcher.fetch_cashflow)

    def sync_fina_indicator(self, period: str) -> None:
        self._sync_full_dataset("fina_indicator", period, self._fetcher.fetch_fina_indicator)

    def sync_dividend(
        self,
        start_date: date | None = None,
        end_date: date | None = None,
    ) -> None:
        today = date.today()
        last = self._meta.get_last_date("dividend")
        if start_date is not None:
            start = start_date
        elif last is not None:
            start = max(FIRST_DATE, last - timedelta(days=DIVIDEND_REFRESH_OVERLAP_DAYS))
        else:
            start = date(today.year, 1, 1)
        end = end_date or today
        if start > end:
            raise ValueError("start_date 必须早于或等于 end_date")
        df = self._fetcher.fetch_dividend_range(start, end)
        self._merge_period_dataset("dividend", df, ["ts_code", "ann_date", "end_date"])
        self._update_frontier("dividend", end)
        logger.info(f"分红送股同步完成: {len(df)} 条")

    def _sync_partitioned_by_day(
        self,
        *,
        table_name: str,
        start_date: date | None,
        end_date: date | None,
        fetch_day: Callable[[date], pd.DataFrame],
        partition_exists: Callable[[object, date], bool],
        write_partition: Callable[[object, date, pd.DataFrame], None],
    ) -> None:
        def fetch_range(batch_start: date, batch_end: date) -> pd.DataFrame:
            frames = []
            for trade_date in self._meta.get_trading_days("SSE", batch_start, batch_end):
                if partition_exists(self._cfg.data_dir, trade_date):
                    continue
                df = fetch_day(trade_date)
                time.sleep(REQUEST_PAUSE_SECONDS)
                if df is None:
                    continue
                if df.empty:
                    write_partition(self._cfg.data_dir, trade_date, df)
                    continue
                frames.append(df)
            if not frames:
                return pd.DataFrame()
            return pd.concat(frames, ignore_index=True)

        self._sync_partitioned_series(
            table_name=table_name,
            start_date=start_date,
            end_date=end_date,
            fetch_range=fetch_range,
            partition_exists=partition_exists,
            write_partition=write_partition,
        )

    def _sync_named_partitioned_by_day(
        self,
        *,
        table_name: str,
        start_date: date | None,
        end_date: date | None,
        fetch_day: Callable[[date], pd.DataFrame],
    ) -> None:
        self._sync_partitioned_by_day(
            table_name=table_name,
            start_date=start_date,
            end_date=end_date,
            fetch_day=fetch_day,
            partition_exists=lambda data_dir, trade_date: dataset_date_partition_exists(
                data_dir,
                table_name,
                trade_date,
            ),
            write_partition=lambda data_dir, trade_date, df: write_dataset_by_date(
                data_dir,
                table_name,
                trade_date,
                df,
            ),
        )

    def _sync_full_dataset(
        self,
        table_name: str,
        period: str,
        fetch_period: Callable[[str], pd.DataFrame],
    ) -> None:
        period_date = date(
            int(period[0:4]),
            int(period[4:6]),
            int(period[6:8]),
        )
        ts_codes = self._load_basic_ts_codes()
        df = fetch_period(period, ts_codes=ts_codes)
        self._merge_period_dataset(table_name, df, ["ts_code", "end_date"])
        self._update_frontier(table_name, period_date)
        logger.info(f"{TABLE_LABELS.get(table_name, table_name)}同步完成: {len(df)} 条")

    def _load_basic_ts_codes(self) -> list[str]:
        basic = read_basic(self._cfg.data_dir)
        if basic.empty or "ts_code" not in basic.columns:
            raise RuntimeError(
                "财务数据同步需要本地 basic 表，请先运行："
                "uv run python main.py sync --table basic"
            )
        codes = basic["ts_code"].dropna().astype(str).str.strip()
        codes = [code for code in dict.fromkeys(codes.tolist()) if code]
        if not codes:
            raise RuntimeError("本地 basic 表没有可用的 ts_code，请先更新 basic 表")
        return codes

    def _merge_period_dataset(
        self,
        table_name: str,
        df: pd.DataFrame,
        keys: list[str],
    ) -> None:
        migrate_dataset_full_to_periods(self._cfg.data_dir, table_name)
        if df is None or df.empty:
            return
        if "end_date" not in df.columns:
            raise ValueError(f"{table_name} 数据缺少 end_date 字段，无法按报告期分区")

        for period_value, period_df in df.groupby("end_date", dropna=False):
            partition = "unknown" if pd.isna(period_value) else period_value
            existing = read_dataset_by_period(
                self._cfg.data_dir,
                table_name,
                partition,
            )
            if existing.empty:
                merged = period_df
            else:
                merged = pd.concat([existing, period_df], ignore_index=True)
                merged = merged.drop_duplicates(subset=keys, keep="last")
            write_dataset_by_period(
                self._cfg.data_dir,
                table_name,
                partition,
                merged,
            )

    def close(self) -> None:
        self._meta.close()

    def __enter__(self) -> "Pipeline":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False
