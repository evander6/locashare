from datetime import datetime
from calendar import monthrange
from pathlib import Path

import click
from loguru import logger

from locashare.config import load_config
from locashare.api import LocalPro
from locashare.fetcher import TushareFetcher
from locashare.notifier import Notifier
from locashare.pipeline import Pipeline
from locashare.storage import MetaStore


_logger_initialized = False
TABLE_LABELS = {
    "trade_cal": "交易日历",
    "basic": "股票基础信息",
    "daily_kline": "日线行情",
    "adj_factor": "复权因子",
    "fund_basic": "ETF 基础信息",
    "fut_basic": "期货合约基础信息",
    "fut_daily": "期货日行情",
    "fut_holding": "期货成交持仓排名",
    "fut_wsr": "期货仓单日报",
    "fut_settle": "期货结算参数",
    "fund_daily": "ETF 日行情",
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
FINANCIAL_TABLES = ("income", "balancesheet", "cashflow", "fina_indicator")


def _financial_periods(period: str | None, start_year: int | None = None) -> list[str]:
    """将年份/月份/完整报告期统一展开为 Tushare 报告期。"""
    if start_year is not None:
        if period is not None:
            raise click.UsageError("--start-year 不能和 --period 同时使用")
        if start_year < 1990 or start_year > datetime.now().year:
            raise click.UsageError("--start-year 必须是有效的起始年份")
        latest = _financial_periods(None)[0]
        latest_year = int(latest[:4])
        periods = []
        for year in range(start_year, latest_year + 1):
            for month in (3, 6, 9, 12):
                candidate = f"{year:04d}{month:02d}{monthrange(year, month)[1]:02d}"
                if candidate <= latest:
                    periods.append(candidate)
        return periods
    if period is None:
        today = datetime.now().date()
        quarter = (today.month - 1) // 3
        if quarter == 0:
            year, month = today.year - 1, 12
        else:
            year, month = today.year, quarter * 3
        return [f"{year:04d}{month:02d}{monthrange(year, month)[1]:02d}"]
    if len(period) == 4 and period.isdigit():
        year = int(period)
        return [f"{year:04d}{month:02d}{monthrange(year, month)[1]:02d}" for month in (3, 6, 9, 12)]
    if len(period) == 6 and period.isdigit():
        year, month = int(period[:4]), int(period[4:])
        if month not in (3, 6, 9, 12):
            raise click.UsageError("财务报告月份只能是 03、06、09 或 12")
        return [f"{year:04d}{month:02d}{monthrange(year, month)[1]:02d}"]
    if len(period) == 8 and period.isdigit():
        return [period]
    raise click.UsageError("--period 支持 YYYY、YYYYMM 或 YYYYMMDD")


def _init_logger(log_path: Path) -> None:
    global _logger_initialized
    if not _logger_initialized:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        logger.add(log_path, rotation="10 MB", retention="30 days")
        _logger_initialized = True


def _make_pipeline(config_path: str = "config/settings.toml") -> Pipeline:
    cfg = load_config(Path(config_path))
    _init_logger(cfg.log_path)
    fetcher = TushareFetcher(cfg.tushare_token)
    notifier = Notifier(cfg.wecom_webhook_url, cfg.notifier_enabled)
    return Pipeline(cfg, fetcher, notifier)


@click.group()
def cli():
    """locashare 本地数据同步与查询辅助命令。"""
    pass


@cli.command()
@click.option(
    "--table",
    type=click.Choice([
        "daily_kline",
        "basic",
        "trade_cal",
        "adj_factor",
        "fund_basic",
        "fut_basic",
        "fut_daily",
        "fut_holding",
        "fut_wsr",
        "fut_settle",
        "fund_daily",
        "index_daily",
        "daily_basic",
        "stk_limit",
        "suspend_d",
        "moneyflow",
        "index_weight",
        "income",
        "balancesheet",
        "cashflow",
        "fina_indicator",
        "financial",
        "dividend",
    ]),
    default=None,
    help=(
        "要同步的数据表: trade_cal=交易日历, basic=股票基础信息, "
        "daily_kline=日线行情, adj_factor=复权因子, fund_basic=ETF 基础信息, "
        "fund_daily=ETF 日行情, fut_basic/fut_daily/fut_holding/fut_wsr/fut_settle=期货数据, index_daily=指数日行情, daily_basic=每日指标, "
        "stk_limit=涨跌停价格, suspend_d=停复牌, moneyflow=资金流向, "
        "index_weight=指数成分权重, financial=四张财务表, income/balancesheet/cashflow/fina_indicator=单张财务表, "
        "dividend=分红送股"
    ),
)
@click.option("--all", "sync_all", is_flag=True, default=False, help="按顺序同步全部数据")
@click.option("--start-date", type=click.DateTime(formats=["%Y-%m-%d"]), default=None, help="开始日期，格式 YYYY-MM-DD")
@click.option("--end-date", type=click.DateTime(formats=["%Y-%m-%d"]), default=None, help="结束日期，格式 YYYY-MM-DD")
@click.option("--period", type=str, default=None, help="财务报告期，可填 YYYY、YYYYMM 或 YYYYMMDD；省略则取最近完成季度")
@click.option("--start-year", type=int, default=None, help="财务数据起始年份，例如 2014；同步至最近完成季度")
@click.option("--fund-daily-workers", type=int, default=None, help="ETF 日行情并发 worker 数")
@click.option("--fund-daily-rps", type=float, default=None, help="ETF 日行情每秒最大请求数")
@click.option("--fund-daily-retries", type=int, default=None, help="ETF 日行情单日请求重试次数")
@click.option("--fund-daily-backoff", type=float, default=None, help="ETF 日行情重试初始退避秒数")
def sync(
    table: str | None,
    sync_all: bool,
    start_date: datetime | None,
    end_date: datetime | None,
    period: str | None,
    start_year: int | None,
    fund_daily_workers: int | None,
    fund_daily_rps: float | None,
    fund_daily_retries: int | None,
    fund_daily_backoff: float | None,
) -> None:
    """同步本地数据。"""
    if end_date is not None and start_date is None:
        raise click.UsageError("--end-date 需要同时提供 --start-date")
    ranged_tables = (
        "daily_kline",
        "adj_factor",
        "fund_daily",
        "fut_daily",
        "fut_holding",
        "fut_wsr",
        "fut_settle",
        "index_daily",
        "daily_basic",
        "stk_limit",
        "suspend_d",
        "moneyflow",
        "index_weight",
        "dividend",
    )
    if (start_date is not None or end_date is not None) and table not in ranged_tables:
        raise click.UsageError("日期范围参数只支持日频或公告日数据表")
    period_tables = FINANCIAL_TABLES + ("financial",)
    if period is not None and table not in period_tables:
        raise click.UsageError("--period 只支持 financial 或四张财务表")
    if start_year is not None and table not in period_tables:
        raise click.UsageError("--start-year 只支持 financial 或四张财务表")
    financial_periods = (
        _financial_periods(period, start_year) if table in period_tables else []
    )

    parsed_start_date = start_date.date() if start_date is not None else None
    parsed_end_date = end_date.date() if end_date is not None else None
    if (
        parsed_start_date is not None
        and parsed_end_date is not None
        and parsed_end_date < parsed_start_date
    ):
        raise click.UsageError("--end-date 必须晚于或等于 --start-date")

    with _make_pipeline() as pipeline:
        fund_daily_kwargs = {
            "workers": fund_daily_workers,
            "requests_per_second": fund_daily_rps,
            "max_retries": fund_daily_retries,
            "initial_backoff_seconds": fund_daily_backoff,
        }
        fund_daily_kwargs = {
            key: value for key, value in fund_daily_kwargs.items() if value is not None
        }
        if sync_all or table == "trade_cal":
            pipeline.sync_trade_cal()
        if sync_all or table == "basic":
            pipeline.sync_basic()
        if sync_all or table == "fund_basic":
            pipeline.sync_fund_basic()
        if table == "fut_basic":
            pipeline.sync_fut_basic()
        if sync_all or table == "daily_kline":
            pipeline.sync_daily_kline(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "adj_factor":
            pipeline.sync_adj_factor(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "fund_daily":
            pipeline.sync_fund_daily(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
                **fund_daily_kwargs,
            )
        if table == "fut_daily":
            pipeline.sync_fut_daily(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if table == "fut_holding":
            pipeline.sync_fut_holding(start_date=parsed_start_date, end_date=parsed_end_date)
        if table == "fut_wsr":
            pipeline.sync_fut_wsr(start_date=parsed_start_date, end_date=parsed_end_date)
        if table == "fut_settle":
            pipeline.sync_fut_settle(start_date=parsed_start_date, end_date=parsed_end_date)
        if sync_all or table == "index_daily":
            pipeline.sync_index_daily(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "daily_basic":
            pipeline.sync_daily_basic(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "stk_limit":
            pipeline.sync_stk_limit(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "suspend_d":
            pipeline.sync_suspend_d(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "moneyflow":
            pipeline.sync_moneyflow(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "index_weight":
            pipeline.sync_index_weight(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        if sync_all or table == "dividend":
            pipeline.sync_dividend(
                start_date=parsed_start_date,
                end_date=parsed_end_date,
            )
        financial_syncers = {
            "income": pipeline.sync_income,
            "balancesheet": pipeline.sync_balancesheet,
            "cashflow": pipeline.sync_cashflow,
            "fina_indicator": pipeline.sync_fina_indicator,
        }
        if table == "financial":
            for financial_period in financial_periods:
                for syncer in financial_syncers.values():
                    syncer(period=financial_period)
        elif table in financial_syncers:
            for financial_period in financial_periods:
                financial_syncers[table](period=financial_period)


@cli.command()
def status() -> None:
    """显示各类数据的最后同步日期。"""
    cfg = load_config(Path("config/settings.toml"))
    if not cfg.db_path.exists():
        for table in TABLE_LABELS:
            click.echo(f"{TABLE_LABELS[table]} ({table}): 从未同步")
        return
    try:
        store_context = MetaStore(cfg.db_path, read_only=True)
    except Exception as exc:
        click.echo(
            f"元数据库当前无法读取，可能正被其他进程占用: {exc}",
            err=True,
        )
        for table in TABLE_LABELS:
            click.echo(f"{TABLE_LABELS[table]} ({table}): 暂不可用")
        return
    with store_context as store:
        for table in [
            "trade_cal",
            "daily_kline",
            "adj_factor",
            "basic",
            "fund_basic",
            "fut_basic",
            "fut_daily",
            "fut_holding",
            "fut_wsr",
            "fut_settle",
            "fund_daily",
            "index_daily",
            "daily_basic",
            "stk_limit",
            "suspend_d",
            "moneyflow",
            "index_weight",
            "income",
            "balancesheet",
            "cashflow",
            "fina_indicator",
            "dividend",
        ]:
            label = TABLE_LABELS.get(table, table)
            last = store.get_last_date(table)
            click.echo(f"{label} ({table}): {last or '从未同步'}")


@cli.command("scheduler")
@click.argument("action", type=click.Choice(["start"]))
def scheduler_cmd(action: str) -> None:
    """启动定时同步调度器。"""
    from locashare.scheduler import start_scheduler

    start_scheduler()


@cli.group("catalog")
def catalog_cmd() -> None:
    """管理本地分钟数据元数据索引。"""
    pass


@catalog_cmd.command("refresh")
def catalog_refresh() -> None:
    """扫描分钟 Parquet 元数据并刷新查询索引。"""
    cfg = load_config(Path("config/settings.toml"))
    pro = LocalPro(
        cfg.data_dir,
        minute_stock_dir=cfg.minute_stock_dir,
        minute_etf_dir=cfg.minute_etf_dir,
        minute_catalog_path=cfg.db_path.with_name("minute_catalog.parquet"),
    )
    try:
        count = pro.refresh_minute_catalog()
    finally:
        pro.close()
    click.echo(f"分钟数据目录索引已刷新: {count} 个文件")
