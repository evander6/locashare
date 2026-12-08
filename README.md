# locashare

面向量化研究的本地 A 股与 ETF 数据系统。

基于 Parquet 和 DuckDB，支持 Tushare 数据同步、本地行情查询、A 股/ETF 1 分钟 OHLCV、因子研究和静态 Factor Lib 展示。

![因子回测四联图](assets/factor-backtest-preview.png)

示例图：趋势资金净支撑量因子回测结果。

## 特性

- 本地 Parquet 分区存储和 DuckDB 元数据管理
- A 股、ETF、指数、财务和资金流向数据同步
- A 股与 ETF 1 分钟行情查询
- 前复权、后复权日线查询
- Factor Research / Factor Pool skill
- 静态 Factor Lib 因子研究页面

## 快速开始

```bash
uv sync
Copy-Item config/settings.example.toml config/settings.toml
```

在 `config/settings.toml` 中填写自己的 Tushare Token，然后按需同步：

```bash
uv run python main.py sync --table trade_cal
uv run python main.py sync --table basic
uv run python main.py sync --table daily_kline --start-date 2000-01-01
uv run python main.py status
```

本仓库不包含个人数据库、Tushare 数据快照、日志或真实配置。数据由使用者在本地自行同步。

各数据表的单独更新命令见 [docs/SYNC_GUIDE.md](docs/SYNC_GUIDE.md)。

## 分钟数据

分钟数据直接引用公开数据集：

- [A 股 1 分钟 OHLCV](https://huggingface.co/datasets/neigezhu/china-a-share-1min-ohlcv)
- [ETF 1 分钟 OHLCV](https://huggingface.co/datasets/neigezhu/china-etf-1min-ohlcv)

配置本地路径后即可通过 `minute_kline()` 和 `minute_kline_batch()` 查询。

详细来源和引用方式见 [docs/DATA_SOURCES.md](docs/DATA_SOURCES.md)。

## Factor Lib

生成静态因子页面：

```bash
uv run python scripts/build_factor_dashboard.py --pool "path/to/factor-pool/pool" --output dashboard/index.html
```

打开 [dashboard/index.html](dashboard/index.html) 查看因子定义、出处、指标、验收记录和回测图。

## 文档

- [数据来源与致谢](docs/DATA_SOURCES.md)
- [Factor Lib 看板](docs/FACTOR_DASHBOARD.md)
- [同步指南](docs/SYNC_GUIDE.md)
- [Factor Pool skill](skills/factor-pool/SKILL.md)
- [Factor Research skill](skills/factor-research/SKILL.md)

## License

代码许可证和第三方数据集许可证请分别以仓库文件及原始数据集页面为准。
