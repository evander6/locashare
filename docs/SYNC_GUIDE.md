# 数据同步指南

## 前置条件

### 1. 安装依赖

```bash
uv sync --dev
```

### 2. 配置文件

复制示例配置并填写真实参数：

```bash
cp config/settings.example.toml config/settings.toml
```

编辑 `config/settings.toml`：

```toml
[tushare]
token = "你的 Tushare Pro Token"

[paths]
data_dir = "data"
db_path = "db/meta.duckdb"
log_path = "logs/pipeline.log"

[scheduler]
daily_kline_hour = 18
daily_kline_minute = 0
basic_hour = 8
adj_factor_hour = 18
adj_factor_minute = 5

[notifier]
wecom_webhook_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=YOUR_KEY"
enabled = false
```

> Tushare Token 在 [tushare.pro](https://tushare.pro) 注册后获取，需要积分 >= 2000 才能调用 `daily` 接口。

---

## 首次同步

### 步骤一：同步交易日历

交易日历是其他同步的前置依赖，**必须最先执行**。

```bash
uv run python main.py sync --table trade_cal
```

此命令会：
- 拉取 SSE、SZSE、CFFEX、SHFE、CZCE、DCE、INE 共 7 个交易所从 1990-01-01 至今的全量日历
- 写入 `data/trade_cal/exchange=XXX/data.parquet`
- 加载到 DuckDB 供后续查询

预计耗时：1～3 分钟（受网络和 Tushare 限速影响）。

### 步骤二：同步股票基础信息

```bash
uv run python main.py sync --table basic
```

此命令会：
- 拉取全市场所有状态（上市 L、退市 D、暂停 P、精选层 G）的股票基础信息
- 写入 `data/basic/data.parquet`

### 步骤三：同步日线行情

```bash
uv run python main.py sync --table daily_kline
```

此命令会：
- 以 SSE 交易日历为基准，只对真实交易日拉取数据（跳过周末和节假日）
- 从 2016-01-01 起增量同步到今天
- 每个交易日写入 `data/daily_kline/date=YYYYMMDD/data.parquet`

> **注意**：首次同步历史数据量较大（约 10 年 × 3800 只股票），耗时可能在 1～2 小时，受 Tushare 每分钟调用频次限制影响。

### 步骤四：同步复权因子

```bash
uv run python main.py sync --table adj_factor
```

此命令会：
- 以 SSE 交易日历为基准，拉取每个交易日全市场的前复权因子
- 从 2016-01-01 起增量同步到今天
- 每个交易日写入 `data/adj_factor/date=YYYYMMDD/data.parquet`

字段：`ts_code`（股票代码）、`trade_date`（交易日）、`adj_factor`（复权因子值）。

---

## 一键同步全部

以上四步可合并为一条命令，顺序固定为 trade_cal → basic → daily_kline → adj_factor：

```bash
uv run python main.py sync --all
```

---

## 查看同步状态

```bash
uv run python main.py status
```

输出示例：

```
trade_cal    last sync: 2026-04-17
basic        last sync: 2026-04-17
daily_kline  last sync: 2026-04-17
adj_factor   last sync: 2026-04-17
```

---

## 增量更新

再次运行任意 `sync` 命令时，pipeline 会自动从上次同步的日期之后继续拉取，无需重新全量同步。

```bash
# 每个交易日收盘后更新日线行情
uv run python main.py sync --table daily_kline
```

### 各数据表更新命令

下面这些命令都支持断点增量更新；如果只想更新某一张表，直接执行对应命令即可：

```bash
# 基础信息
uv run python main.py sync --table trade_cal
uv run python main.py sync --table basic
uv run python main.py sync --table fund_basic

# 行情与复权
uv run python main.py sync --table daily_kline
uv run python main.py sync --table adj_factor
uv run python main.py sync --table fund_daily
uv run python main.py sync --table index_daily

# 每日指标与交易状态
uv run python main.py sync --table daily_basic
uv run python main.py sync --table stk_limit
uv run python main.py sync --table suspend_d

# 资金流向和指数权重
uv run python main.py sync --table moneyflow
uv run python main.py sync --table index_weight

# 分红送股
uv run python main.py sync --table dividend
```

需要指定日期范围时，日期格式为 `YYYY-MM-DD`：

```bash
uv run python main.py sync --table daily_kline --start-date 2024-01-01 --end-date 2024-12-31
uv run python main.py sync --table fund_daily --start-date 2024-01-01 --end-date 2024-12-31
uv run python main.py sync --table moneyflow --start-date 2024-01-01 --end-date 2024-12-31
```

财务数据按报告期同步，`--period` 格式为 `YYYYMMDD`：

财务接口需要股票代码。系统会从本地 `basic` 表读取代码并按批次请求，因此首次同步财务数据前请先执行：

```bash
uv run python main.py sync --table basic
```

```bash
uv run python main.py sync --table income --period 20231231
uv run python main.py sync --table balancesheet --period 20231231
uv run python main.py sync --table cashflow --period 20231231
uv run python main.py sync --table fina_indicator --period 20231231
```

期货数据目前支持合约基础信息和日行情。期货接口需要 Tushare 相应积分权限，日行情按交易日分区保存：

```bash
uv run python main.py sync --table fut_basic
uv run python main.py sync --table fut_daily --start-date 2024-01-01 --end-date 2024-12-31
uv run python main.py sync --table fut_holding --start-date 2024-01-01 --end-date 2024-12-31
uv run python main.py sync --table fut_wsr --start-date 2024-01-01 --end-date 2024-12-31
uv run python main.py sync --table fut_settle --start-date 2024-01-01 --end-date 2024-12-31
```

期货数据不会被包含在 `sync --all` 中，需要显式指定期货表，避免意外启动大规模历史期货同步。三张新增报表分别保存成交持仓排名、仓单变化和手续费/保证金参数。

## Hugging Face 期货 Tick 流式聚合

无需下载完整的原始 Tick 数据。命令每次只下载一个交易日的 ZIP，聚合完成后自动删除临时文件：

```powershell
uv sync
uv run python scripts/build_futures_minute.py --date 2025-07-01 --symbol rb
```

品种参数可以留空以处理当天全部合约，也可以用逗号指定多个品种：

```powershell
uv run python scripts/build_futures_minute.py --date 2025-07-01 --symbol rb,cu,IF
```

结果写入 `data/fut_minute/date=YYYYMMDD/data.parquet`。如果配置了 Hugging Face Token，还可以直接上传到自己的 Dataset：

```powershell
$env:HF_TOKEN = "你的 Hugging Face Token"
uv run python scripts/build_futures_minute.py --date 2025-07-01 --symbol rb --upload-dataset Evander666/cn-futures-1min
```

也可以使用统一入口一次同步四张财务表。省略参数时默认同步最近一个已结束季度；使用 `--start-year` 时会从指定年份同步到最近一个已结束季度：

```bash
uv run python main.py sync --table financial
uv run python main.py sync --table financial --start-year 2014
```

如果只想同步某一年的四个季度，仍可使用 `--period 2023`。

一次同步全部表：

```bash
uv run python main.py sync --all
```

查看每张表的最新同步位置：

```bash
uv run python main.py status
```

---

## 自动化调度

启动后台定时任务，按配置自动在收盘后同步：

```bash
uv run python main.py scheduler start
```

默认调度时间（可在 `settings.toml` 修改）：

| 任务 | 触发时间 | 说明 |
|------|----------|------|
| daily_kline | 每天 18:00 | 仅交易日写入数据，非交易日自动跳过 |
| adj_factor | 每天 18:05 | 仅交易日写入数据，非交易日自动跳过 |
| basic | 每天 08:00 | 每日全量刷新 |

> 调度器需保持进程运行。生产环境建议配合 `systemd` 或 `supervisor` 管理进程。

---

## 数据目录结构

同步完成后，本地数据布局如下：

```
data/
├── trade_cal/
│   ├── exchange=SSE/data.parquet
│   ├── exchange=SZSE/data.parquet
│   ├── exchange=CFFEX/data.parquet
│   ├── exchange=SHFE/data.parquet
│   ├── exchange=CZCE/data.parquet
│   ├── exchange=DCE/data.parquet
│   └── exchange=INE/data.parquet
├── basic/
│   └── data.parquet
├── daily_kline/
│   ├── date=20160104/data.parquet
│   ├── date=20160105/data.parquet
│   └── ...
└── adj_factor/
    ├── date=20160104/data.parquet
    ├── date=20160105/data.parquet
    └── ...
db/
└── meta.duckdb
logs/
└── pipeline.log
```

财务数据（`income`、`balancesheet`、`cashflow`、`fina_indicator`）和分红数据按报告期分区保存，例如：

```text
data/income/period=20231231/data.parquet
data/income/period=20241231/data.parquet
```

旧版本的 `data/income/data.parquet` 等文件会在对应数据表下一次同步时自动迁移，并保留为 `data.legacy.parquet` 备份。
