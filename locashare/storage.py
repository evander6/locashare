import os
import tempfile

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import date, datetime, timezone
from pathlib import Path


class MetaStore:
    def __init__(self, db_path: Path, read_only: bool = False):
        if not read_only:
            db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = duckdb.connect(str(db_path), read_only=read_only)
        if not read_only:
            self._init_schema()

    def _init_schema(self):
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS sync_meta (
                table_name  VARCHAR PRIMARY KEY,
                last_date   DATE,
                updated_at  TIMESTAMP
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS trade_cal (
                exchange      VARCHAR,
                cal_date      DATE,
                is_open       BOOLEAN,
                pretrade_date DATE,
                PRIMARY KEY (exchange, cal_date)
            )
        """)

    def get_last_date(self, table_name: str) -> date | None:
        row = self._conn.execute(
            "SELECT last_date FROM sync_meta WHERE table_name = ?",
            [table_name]
        ).fetchone()
        return row[0] if row else None

    def update_last_date(self, table_name: str, last_date: date):
        self._conn.execute("""
            INSERT INTO sync_meta (table_name, last_date, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT (table_name) DO UPDATE SET
                last_date = excluded.last_date,
                updated_at = excluded.updated_at
        """, [table_name, last_date, datetime.now(timezone.utc)])

    def __enter__(self) -> "MetaStore":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self.close()
        return False

    def load_trade_cal_from_parquet(self, data_dir: Path) -> None:
        trade_cal_dir = data_dir / "trade_cal"
        if not trade_cal_dir.exists():
            return
        self._conn.execute("BEGIN")
        try:
            self._conn.execute("DELETE FROM trade_cal")
            for exchange_dir in sorted(trade_cal_dir.iterdir()):
                if not exchange_dir.is_dir():
                    continue
                parquet_path = exchange_dir / "data.parquet"
                if not parquet_path.exists():
                    continue
                self._conn.execute(
                    "INSERT INTO trade_cal SELECT * FROM read_parquet(?)",
                    [str(parquet_path)]
                )
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    def get_trading_days(
        self, exchange: str, start: date, end: date
    ) -> list[date]:
        rows = self._conn.execute(
            """
            SELECT cal_date FROM trade_cal
            WHERE exchange = ?
              AND cal_date >= ?
              AND cal_date <= ?
              AND is_open = TRUE
            ORDER BY cal_date
            """,
            [exchange, start, end]
        ).fetchall()
        return [row[0] for row in rows]

    def close(self):
        self._conn.close()


DATA_FILE = "data.parquet"


def _date_partition_path(
    data_dir: Path, dataset_name: str, trade_date: date
) -> Path:
    date_str = trade_date.strftime("%Y%m%d")
    return data_dir / dataset_name / f"date={date_str}" / DATA_FILE


def _full_dataset_path(data_dir: Path, dataset_name: str) -> Path:
    return data_dir / dataset_name / DATA_FILE


def _period_partition_path(
    data_dir: Path, dataset_name: str, period: date | str
) -> Path:
    if isinstance(period, date):
        period_value = period.strftime("%Y%m%d")
    else:
        period_value = str(period)
    return data_dir / dataset_name / f"period={period_value}" / DATA_FILE


def _write_parquet(path: Path, df: pd.DataFrame) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{path.stem}.", suffix=".tmp", dir=path.parent
    )
    os.close(fd)
    temp_path = Path(temp_name)
    try:
        pq.write_table(table, temp_path)
        os.replace(temp_path, path)
    finally:
        temp_path.unlink(missing_ok=True)


def _read_parquet(path: Path, *, schema: pa.Schema | None = None) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    kwargs = {"schema": schema} if schema is not None else {}
    return pq.read_table(path, **kwargs).to_pandas()


def write_dataset_by_date(
    data_dir: Path,
    dataset_name: str,
    trade_date: date,
    df: pd.DataFrame,
) -> None:
    _write_parquet(_date_partition_path(data_dir, dataset_name, trade_date), df)


def dataset_date_partition_exists(
    data_dir: Path,
    dataset_name: str,
    trade_date: date,
) -> bool:
    return _date_partition_path(data_dir, dataset_name, trade_date).exists()


def read_dataset_by_date(
    data_dir: Path,
    dataset_name: str,
    trade_date: date,
) -> pd.DataFrame:
    return _read_parquet(_date_partition_path(data_dir, dataset_name, trade_date))


def write_dataset_full(data_dir: Path, dataset_name: str, df: pd.DataFrame) -> None:
    _write_parquet(_full_dataset_path(data_dir, dataset_name), df)


def read_dataset_full(data_dir: Path, dataset_name: str) -> pd.DataFrame:
    return _read_parquet(_full_dataset_path(data_dir, dataset_name))


def write_dataset_by_period(
    data_dir: Path,
    dataset_name: str,
    period: date | str,
    df: pd.DataFrame,
) -> None:
    _write_parquet(_period_partition_path(data_dir, dataset_name, period), df)


def read_dataset_by_period(
    data_dir: Path,
    dataset_name: str,
    period: date | str,
) -> pd.DataFrame:
    return _read_parquet(_period_partition_path(data_dir, dataset_name, period))


def dataset_period_partition_exists(data_dir: Path, dataset_name: str) -> bool:
    dataset_dir = data_dir / dataset_name
    return any(dataset_dir.glob("period=*/data.parquet"))


def migrate_dataset_full_to_periods(
    data_dir: Path,
    dataset_name: str,
    period_column: str = "end_date",
) -> int:
    """Migrate a legacy full dataset into report-period partitions once."""
    legacy_path = _full_dataset_path(data_dir, dataset_name)
    if not legacy_path.exists():
        return 0

    df = _read_parquet(legacy_path)
    if df.empty or period_column not in df.columns:
        return 0

    written = 0
    for period_value, period_df in df.groupby(period_column, dropna=False):
        partition = "unknown" if pd.isna(period_value) else period_value
        existing = read_dataset_by_period(data_dir, dataset_name, partition)
        if existing.empty:
            merged = period_df
        else:
            merged = pd.concat([existing, period_df], ignore_index=True).drop_duplicates()
        write_dataset_by_period(data_dir, dataset_name, partition, merged)
        written += 1

    legacy_backup = legacy_path.with_name("data.legacy.parquet")
    os.replace(legacy_path, legacy_backup)
    return written


def write_daily_kline(data_dir: Path, trade_date: date, df: pd.DataFrame) -> None:
    write_dataset_by_date(data_dir, "daily_kline", trade_date, df)


def daily_kline_partition_exists(data_dir: Path, trade_date: date) -> bool:
    return dataset_date_partition_exists(data_dir, "daily_kline", trade_date)


def read_daily_kline(data_dir: Path, trade_date: date) -> pd.DataFrame:
    return read_dataset_by_date(data_dir, "daily_kline", trade_date)


def write_fund_daily(data_dir: Path, trade_date: date, df: pd.DataFrame) -> None:
    write_dataset_by_date(data_dir, "fund_daily", trade_date, df)


def fund_daily_partition_exists(data_dir: Path, trade_date: date) -> bool:
    return dataset_date_partition_exists(data_dir, "fund_daily", trade_date)


def read_fund_daily(data_dir: Path, trade_date: date) -> pd.DataFrame:
    return read_dataset_by_date(data_dir, "fund_daily", trade_date)


def write_index_daily(data_dir: Path, trade_date: date, df: pd.DataFrame) -> None:
    write_dataset_by_date(data_dir, "index_daily", trade_date, df)


def index_daily_partition_exists(data_dir: Path, trade_date: date) -> bool:
    return dataset_date_partition_exists(data_dir, "index_daily", trade_date)


def read_index_daily(data_dir: Path, trade_date: date) -> pd.DataFrame:
    return read_dataset_by_date(data_dir, "index_daily", trade_date)


def write_adj_factor(data_dir: Path, trade_date: date, df: pd.DataFrame) -> None:
    write_dataset_by_date(data_dir, "adj_factor", trade_date, df)


def adj_factor_partition_exists(data_dir: Path, trade_date: date) -> bool:
    return dataset_date_partition_exists(data_dir, "adj_factor", trade_date)


def write_basic(data_dir: Path, df: pd.DataFrame) -> None:
    write_dataset_full(data_dir, "basic", df)


def read_basic(data_dir: Path) -> pd.DataFrame:
    return read_dataset_full(data_dir, "basic")


def write_fund_basic(data_dir: Path, df: pd.DataFrame) -> None:
    write_dataset_full(data_dir, "fund_basic", df)


def read_fund_basic(data_dir: Path) -> pd.DataFrame:
    return read_dataset_full(data_dir, "fund_basic")


def write_fut_basic(data_dir: Path, df: pd.DataFrame) -> None:
    write_dataset_full(data_dir, "fut_basic", df)


def read_fut_basic(data_dir: Path) -> pd.DataFrame:
    return read_dataset_full(data_dir, "fut_basic")


def write_fut_daily(data_dir: Path, trade_date: date, df: pd.DataFrame) -> None:
    write_dataset_by_date(data_dir, "fut_daily", trade_date, df)


def fut_daily_partition_exists(data_dir: Path, trade_date: date) -> bool:
    return dataset_date_partition_exists(data_dir, "fut_daily", trade_date)


def read_fut_daily(data_dir: Path, trade_date: date) -> pd.DataFrame:
    return read_dataset_by_date(data_dir, "fut_daily", trade_date)


def write_fut_report(data_dir: Path, dataset_name: str, trade_date: date, df: pd.DataFrame) -> None:
    write_dataset_by_date(data_dir, dataset_name, trade_date, df)


def fut_report_partition_exists(data_dir: Path, dataset_name: str, trade_date: date) -> bool:
    return dataset_date_partition_exists(data_dir, dataset_name, trade_date)


def write_trade_cal(data_dir: Path, exchange: str, df: pd.DataFrame) -> None:
    path = data_dir / "trade_cal" / f"exchange={exchange}" / DATA_FILE
    _write_parquet(path, df)


def read_trade_cal(data_dir: Path, exchange: str) -> pd.DataFrame:
    path = data_dir / "trade_cal" / f"exchange={exchange}" / DATA_FILE
    return _read_parquet(path, schema=pq.read_schema(path) if path.exists() else None)
