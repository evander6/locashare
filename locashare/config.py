from dataclasses import dataclass
from pathlib import Path
import tomllib


DEFAULT_INDEX_DAILY_TS_CODES = [
    "000001.SH",
    "000300.SH",
    "000905.SH",
    "000852.SH",
    "399001.SZ",
    "399006.SZ",
]
DEFAULT_FUND_DAILY_WORKERS = 8
DEFAULT_FUND_DAILY_REQUESTS_PER_SECOND = 3.0
DEFAULT_FUND_DAILY_MAX_RETRIES = 3
DEFAULT_FUND_DAILY_INITIAL_BACKOFF_SECONDS = 0.5


@dataclass(frozen=True)
class Config:
    tushare_token: str
    data_dir: Path
    db_path: Path
    log_path: Path
    scheduler_daily_kline_hour: int
    scheduler_daily_kline_minute: int
    scheduler_basic_hour: int
    scheduler_adj_factor_hour: int
    scheduler_adj_factor_minute: int
    fund_daily_workers: int
    fund_daily_requests_per_second: float
    fund_daily_max_retries: int
    fund_daily_initial_backoff_seconds: float
    wecom_webhook_url: str
    notifier_enabled: bool
    index_daily_ts_codes: list[str]
    minute_stock_dir: Path | None = None
    minute_etf_dir: Path | None = None


def load_config(path: Path = Path("config/settings.toml")) -> Config:
    if not path.exists():
        raise FileNotFoundError(f"配置文件不存在: {path}")
    try:
        with open(path, "rb") as f:
            raw = tomllib.load(f)
    except tomllib.TOMLDecodeError as e:
        raise ValueError(f"配置文件格式错误: {e}") from e
    try:
        return Config(
            tushare_token=raw["tushare"]["token"],
            data_dir=Path(raw["paths"]["data_dir"]),
            db_path=Path(raw["paths"]["db_path"]),
            log_path=Path(raw["paths"]["log_path"]),
            scheduler_daily_kline_hour=raw["scheduler"]["daily_kline_hour"],
            scheduler_daily_kline_minute=raw["scheduler"]["daily_kline_minute"],
            scheduler_basic_hour=raw["scheduler"]["basic_hour"],
            scheduler_adj_factor_hour=raw["scheduler"]["adj_factor_hour"],
            scheduler_adj_factor_minute=raw["scheduler"]["adj_factor_minute"],
            fund_daily_workers=raw.get("fund_daily", {}).get(
                "workers", DEFAULT_FUND_DAILY_WORKERS
            ),
            fund_daily_requests_per_second=raw.get("fund_daily", {}).get(
                "requests_per_second", DEFAULT_FUND_DAILY_REQUESTS_PER_SECOND
            ),
            fund_daily_max_retries=raw.get("fund_daily", {}).get(
                "max_retries", DEFAULT_FUND_DAILY_MAX_RETRIES
            ),
            fund_daily_initial_backoff_seconds=raw.get("fund_daily", {}).get(
                "initial_backoff_seconds",
                DEFAULT_FUND_DAILY_INITIAL_BACKOFF_SECONDS,
            ),
            wecom_webhook_url=raw["notifier"]["wecom_webhook_url"],
            notifier_enabled=raw["notifier"]["enabled"],
            index_daily_ts_codes=raw.get("index", {}).get(
                "daily_ts_codes",
                DEFAULT_INDEX_DAILY_TS_CODES,
            ),
            minute_stock_dir=(
                Path(raw["paths"]["minute_stock_dir"])
                if raw["paths"].get("minute_stock_dir")
                else None
            ),
            minute_etf_dir=(
                Path(raw["paths"]["minute_etf_dir"])
                if raw["paths"].get("minute_etf_dir")
                else None
            ),
        )
    except KeyError as e:
        raise KeyError(f"配置文件缺少必要字段: {e}") from e
