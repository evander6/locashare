# locashare

A 股数据本地化管道。项目基于 [Tushare Pro](https://tushare.pro) 拉取数据，使用 Parquet 分区文件存储，使用 DuckDB 做本地查询和元数据管理，适合量化研究、因子计算、回测和本地数据缓存。

## 功能

- **数据同步**：支持交易日历、股票基础信息、日线行情、复权因子、ETF 基础信息、ETF 日行情、指数日行情、每日指标、交易约束、资金流向、指数成分权重、财务数据、分红送股。
- **本地存储**：数据写入 `data/` 下的 Parquet 文件，不需要额外数据库服务。
- **本地查询**：提供类似 Tushare Pro 的 `pro_api()`，查询只读本地文件，不消耗 Tushare 积分。
- **复权行情**：本地 `pro_bar()` 支持不复权、前复权 `qfq`、后复权 `hfq`。
- **定时同步**：使用 APScheduler 定时同步，支持企业微信失败通知。

## 快速开始

> 本仓库不包含个人本地数据库、Tushare 拉取结果或完整分钟数据。每位使用者都应复制配置模板，填写自己的 Tushare Token，然后在本地执行同步命令建立数据目录。

### 首次同步

推荐先分步执行，方便观察进度和排查问题：

```bash
uv run python main.py sync --table trade_cal
uv run python main.py sync --table basic
uv run python main.py sync --table fund_basic
uv run python main.py sync --table daily_kline --start-date 2000-01-01
uv run python main.py sync --table adj_factor --start-date 2000-01-01
uv run python main.py sync --table fund_daily --start-date 2000-01-01
uv run python main.py sync --table index_daily --start-date 2000-01-01
uv run python main.py sync --table daily_basic --start-date 2000-01-01
uv run python main.py sync --table stk_limit --start-date 2000-01-01
uv run python main.py sync --table suspend_d --start-date 2000-01-01
uv run python main.py sync --table moneyflow --start-date 2010-01-01
uv run python main.py sync --table index_weight --start-date 2005-01-01
uv run python main.py sync --table dividend --start-date 2000-01-01
uv run python main.py sync --table income --period 20231231
uv run python main.py sync --table balancesheet --period 20231231
uv run python main.py sync --table cashflow --period 20231231
uv run python main.py sync --table fina_indicator --period 20231231
```

也可以一键同步全部：

```bash
uv run python main.py sync --all
```

执行顺序不要颠倒：所有按交易日增量同步的数据都依赖 `trade_cal`。

### 4. 查看同步状态

```bash
uv run python main.py status
```

示例输出：

```text
交易日历 (trade_cal): 2026-05-14
日线行情 (daily_kline): 2026-05-14
复权因子 (adj_factor): 2026-05-14
股票基础信息 (basic): 2026-05-14
ETF 基础信息 (fund_basic): 2026-05-14
ETF 日行情 (fund_daily): 2026-05-14
指数日行情 (index_daily): 2026-05-14
每日指标 (daily_basic): 2026-05-14
涨跌停价格 (stk_limit): 2026-05-14
停复牌 (suspend_d): 2026-05-14
资金流向 (moneyflow): 2026-05-14
指数成分权重 (index_weight): 2026-05-14
财务指标 (fina_indicator): 2023-12-31
分红送股 (dividend): 2026-05-14
```

### 5. 启动定时同步

```bash
uv run python main.py scheduler start
```

## 本地查询 API

同步完成后，可以在研究代码中直接读取本地数据：

```python
from locashare import pro_api

pro = pro_api()

basic = pro.stock_basic(list_status="L")
cal = pro.trade_cal(exchange="SSE", start_date="20240101", end_date="20240131")
daily = pro.daily(ts_code="000001.SZ", start_date="20240101", end_date="20240331")
adj = pro.adj_factor(ts_code="000001.SZ", start_date="20240101", end_date="20240331")
funds = pro.fund_basic(market="E")
fund_daily = pro.fund_daily(ts_code="510300.SH", start_date="20240101", end_date="20240331")
index_daily = pro.index_daily(ts_code="000300.SH", start_date="20240101", end_date="20240331")
daily_basic = pro.daily_basic(ts_code="000001.SZ", start_date="20240101", end_date="20240331")
moneyflow = pro.moneyflow(ts_code="000001.SZ", start_date="20240101", end_date="20240331")
fina = pro.fina_indicator(ts_code="000001.SZ", period="20231231")

minute = pro.minute_kline(
    ts_code="000001.SZ",
    start_time="2024-01-02 09:30:00",
    end_time="2024-01-02 10:00:00",
    fields="ts_code,trade_time,open,high,low,close,vol,amount",
)

etf_minute = pro.minute_kline(
    ts_code="510300.SH",
    asset="etf",
    start_time="2024-01-02 09:30:00",
    end_time="2024-01-02 10:00:00",
)

panel = pro.minute_kline_batch(
    ["000001.SZ", "600000.SH", "510300.SH"],
    start_time="2024-01-02 09:30:00",
    end_time="2024-01-02 10:00:00",
    fields="ts_code,trade_time,close,vol,amount",
)

# 长区间研究可避免转换成 Pandas：
arrow_panel = pro.minute_kline_batch(
    ["000001.SZ", "600000.SH"],
    start_time="2024-01-02 09:30:00",
    end_time="2024-01-31 15:00:00",
    output="arrow",
)

# 由 DuckDB 直接写 Parquet，返回输出路径：
pro.minute_kline_batch(
    ["000001.SZ", "600000.SH"],
    start_time="2024-01-02 09:30:00",
    end_time="2024-01-31 15:00:00",
    out="output/minute_panel.parquet",
)

qfq = pro.pro_bar(
    ts_code="000001.SZ",
    start_date="20240101",
    end_date="20240331",
    adj="qfq",
)
```

支持的方法：

| 方法 | 说明 |
|---|---|
| `stock_basic` | 查询已同步的股票基础信息 |
| `trade_cal` | 查询已同步的交易日历 |
| `daily` | 查询已同步的 A 股日线行情 |
| `adj_factor` | 查询已同步的复权因子 |
| `fund_basic` | 查询已同步的 ETF 基础信息 |
| `fund_daily` | 查询已同步的 ETF 日行情 |
| `index_daily` | 查询已同步的指数日行情 |
| `daily_basic` | 查询每日指标，如市值、估值、换手率 |
| `stk_limit` | 查询涨跌停价格 |
| `suspend_d` | 查询停复牌信息 |
| `moneyflow` | 查询个股资金流向 |
| `index_weight` | 查询指数成分权重 |
| `income` | 查询利润表 |
| `balancesheet` | 查询资产负债表 |
| `cashflow` | 查询现金流量表 |
| `fina_indicator` | 查询财务指标 |
| `dividend` | 查询分红送股 |
| `minute_kline` / `minute` | 查询本地 A 股或 ETF 1 分钟行情 |
| `minute_kline_batch` / `minute_batch` | 单次查询多个 A 股或 ETF 标的 |

分钟查询默认返回 Pandas DataFrame；长区间查询可使用 `output="arrow"` 返回
`pyarrow.Table`，或使用 `out="路径.parquet"` 让 DuckDB 直接输出 Parquet，减少中间数据拷贝和内存占用。
| `pro_bar` | 查询本地 A 股日线行情，支持不复权、前复权、后复权 |
| `query` | 按接口名分发，例如 `pro.query("daily", ...)` |

运行示例：

```bash
uv run python examples/local_query_api_smoke.py
```

如果示例里的 `pro_bar` 返回空，通常说明当前查询区间内日线行情和复权因子没有同一天的数据。换一个已同步且两类数据都有覆盖的日期即可，例如：

```bash
uv run python examples/local_query_api_smoke.py --start-date 20000403 --end-date 20000403 --trade-date 20000403
```

## 数据目录

### 分钟数据来源

本项目不复制大型分钟级 Parquet 数据到 GitHub 仓库，而是直接使用作者公开发布的数据集：

- [A 股 1 分钟 OHLCV](https://huggingface.co/datasets/neigezhu/china-a-share-1min-ohlcv)
- [ETF 1 分钟 OHLCV](https://huggingface.co/datasets/neigezhu/china-etf-1min-ohlcv)

感谢数据集作者 `neigezhu` 的公开发布。数据集许可证、字段定义、覆盖范围和引用方式请以原始页面为准，详细说明见 [docs/DATA_SOURCES.md](docs/DATA_SOURCES.md)。

完整分钟数据需要先下载到本地，再通过 `config/settings.toml` 的 `[minute_data]` 配置路径。GitHub 仓库只包含代码、文档和测试样例，不包含完整分钟数据文件。

```text
data/
  trade_cal/
    exchange=SSE/data.parquet
    exchange=SZSE/data.parquet
    ...
  basic/
    data.parquet
  daily_kline/
    date=20000104/data.parquet
    date=20000105/data.parquet
    ...
  adj_factor/
    date=20000403/data.parquet
    date=20000404/data.parquet
    ...
  fund_basic/
    data.parquet
  fund_daily/
    date=20000104/data.parquet
    date=20000105/data.parquet
    ...
  index_daily/
    date=20000104/data.parquet
    date=20000105/data.parquet
    ...
  daily_basic/
    date=20000104/data.parquet
    ...
  stk_limit/
    date=20000104/data.parquet
    ...
  suspend_d/
    date=20000104/data.parquet
    ...
  moneyflow/
    date=20100104/data.parquet
    ...
  index_weight/
    date=20050104/data.parquet
    ...
  income/
    period=20231231/data.parquet
    period=20241231/data.parquet
  balancesheet/
    period=20231231/data.parquet
  cashflow/
    period=20231231/data.parquet
  fina_indicator/
    period=20231231/data.parquet
  dividend/
    period=20231231/data.parquet
db/
  meta.duckdb
```

财务数据和分红数据按报告期写入 `period=YYYYMMDD` 分区。旧版本的
`data.parquet` 会在下一次同步对应数据表时自动迁移，并保留为
`data.legacy.parquet` 备份。

## CLI 命令

| 命令 | 说明 |
|---|---|
| `sync --table trade_cal` | 同步交易日历 |
| `sync --table basic` | 同步股票基础信息 |
| `sync --table daily_kline` | 增量同步日线行情 |
| `sync --table adj_factor` | 增量同步复权因子 |
| `sync --table fund_basic` | 同步 ETF 基础信息 |
| `sync --table fund_daily` | 增量同步 ETF 日行情 |
| `sync --table index_daily` | 增量同步指数日行情 |
| `sync --table daily_basic` | 增量同步每日指标 |
| `sync --table stk_limit` | 增量同步涨跌停价格 |
| `sync --table suspend_d` | 增量同步停复牌信息 |
| `sync --table moneyflow` | 增量同步资金流向 |
| `sync --table index_weight` | 增量同步指数成分权重 |
| `sync --table dividend` | 按公告日期范围同步分红送股 |
| `sync --table income --period 20231231` | 同步指定报告期利润表 |
| `sync --table balancesheet --period 20231231` | 同步指定报告期资产负债表 |
| `sync --table cashflow --period 20231231` | 同步指定报告期现金流量表 |
| `sync --table fina_indicator --period 20231231` | 同步指定报告期财务指标 |
| `sync --all` | 按顺序同步全部数据 |
| `catalog refresh` | 刷新 A 股和 ETF 分钟数据元数据索引 |
| `status` | 查看各类数据最后同步日期 |
| `scheduler start` | 启动定时同步调度器 |

## 配置说明

```toml
[tushare]
token = "your_tushare_token_here"

[paths]
data_dir = "data"
db_path = "db/meta.duckdb"
log_path = "logs/pipeline.log"
minute_stock_dir = "../Ashare data_1min/data/stock_1m"
minute_etf_dir = "../ETF data_1min"

[scheduler]
daily_kline_hour = 18
daily_kline_minute = 0
basic_hour = 8
adj_factor_hour = 18
adj_factor_minute = 5

[index]
daily_ts_codes = [
  "000001.SH",  # 上证指数
  "000300.SH",  # 沪深300
  "000905.SH",  # 中证500
  "000852.SH",  # 中证1000
  "399001.SZ",  # 深证成指
  "399006.SZ",  # 创业板指
]

[notifier]
wecom_webhook_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=YOUR_KEY"
enabled = false
```

`index.daily_ts_codes` 控制 `index_daily` 同步哪些指数。Tushare 的指数日行情接口要求传入指数代码，所以这里不是全市场自动同步。

## 开发

```bash
uv sync --dev
uv run pytest --basetemp .pytest_tmp
```

项目结构：

```text
locashare/
  api.py        # 本地 Tushare-like 查询 API
  cli.py        # Click 命令行入口
  config.py     # 配置加载
  fetcher.py    # Tushare API 封装
  notifier.py   # 企业微信通知
  pipeline.py   # 同步流程
  scheduler.py  # 定时任务
  storage.py    # Parquet 读写和 DuckDB 元数据
tests/
examples/
config/
```
