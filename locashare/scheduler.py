from pathlib import Path

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.cron import CronTrigger
from loguru import logger

from locashare.config import load_config
from locashare.fetcher import TushareFetcher
from locashare.notifier import Notifier
from locashare.pipeline import Pipeline


_logger_initialized = False


def _init_logger(log_path: Path) -> None:
    global _logger_initialized
    if not _logger_initialized:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        logger.add(log_path, rotation="10 MB", retention="30 days")
        _logger_initialized = True


def start_scheduler(config_path: str = "config/settings.toml") -> None:
    cfg = load_config(Path(config_path))
    _init_logger(cfg.log_path)

    fetcher = TushareFetcher(cfg.tushare_token)
    notifier = Notifier(cfg.wecom_webhook_url, cfg.notifier_enabled)

    with Pipeline(cfg, fetcher, notifier) as pipeline:
        scheduler = BlockingScheduler()
        scheduler.add_job(
            pipeline.sync_daily_kline,
            CronTrigger(
                hour=cfg.scheduler_daily_kline_hour,
                minute=cfg.scheduler_daily_kline_minute,
            ),
            id="daily_kline",
        )
        scheduler.add_job(
            pipeline.sync_basic,
            CronTrigger(hour=cfg.scheduler_basic_hour),
            id="basic",
        )
        scheduler.add_job(
            pipeline.sync_adj_factor,
            CronTrigger(
                hour=cfg.scheduler_adj_factor_hour,
                minute=cfg.scheduler_adj_factor_minute,
            ),
            id="adj_factor",
        )
        logger.info(
            f"调度器已启动: 日线行情每天 "
            f"{cfg.scheduler_daily_kline_hour}:{cfg.scheduler_daily_kline_minute:02d}, "
            f"复权因子每天 "
            f"{cfg.scheduler_adj_factor_hour}:{cfg.scheduler_adj_factor_minute:02d}, "
            f"股票基础信息每天 {cfg.scheduler_basic_hour}:00"
        )
        scheduler.start()
