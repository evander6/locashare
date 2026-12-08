# 数据来源与致谢

`locashare` 的本地 1 分钟行情查询支持读取公开发布的 A 股和 ETF 分钟数据。项目不在 Git 仓库中复制这些大型 Parquet 文件，而是直接引用原始数据集。

## A 股 1 分钟 OHLCV

- 数据集：[China A-Share Equities 1-Minute OHLCV](https://huggingface.co/datasets/neigezhu/china-a-share-1min-ohlcv)
- 数据集作者：[@neigezhu](https://huggingface.co/neigezhu)
- 许可证：Apache License 2.0
- 代码仓库读取的字段：`symbol`、`exchange`、`timestamp`、`open`、`high`、`low`、`close`、`volume`、`turnover`

## ETF 1 分钟 OHLCV

- 数据集：[China Exchange-Traded Funds 1-Minute OHLCV](https://huggingface.co/datasets/neigezhu/china-etf-1min-ohlcv)
- 数据集作者：[@neigezhu](https://huggingface.co/neigezhu)
- 许可证：Apache License 2.0
- 数据字段与 A 股分钟数据兼容，可通过 `asset="etf"` 查询

## 使用说明

公开数据集的完整文件体积较大，因此不建议把它们提交到 GitHub 源码仓库。使用者应从上面的 Hugging Face 页面下载数据，并在 `config/settings.toml` 中配置本地路径：

```toml
[paths]
minute_stock_dir = "D:/data/Ashare data_1min/data/stock_1m"
minute_etf_dir = "D:/data/ETF data_1min"
```

严格复现实验时，请固定 Hugging Face 数据集的 commit SHA，并记录下载时间、数据集版本和本地文件校验值。分钟数据是不复权 OHLCV 快照，使用前应查看原数据集提供的覆盖率和缺失区间报告。

## 日线和财务数据库

GitHub 仓库也不包含 `data/`、`db/` 或同步日志。使用者需要：

1. 复制 `config/settings.example.toml` 为 `config/settings.toml`；
2. 填入自己的 Tushare Token；
3. 先同步交易日历，再按需同步其他数据表。

例如：

```bash
uv run python main.py sync --table trade_cal
uv run python main.py sync --table basic
uv run python main.py sync --table daily_kline --start-date 2000-01-01
uv run python main.py status
```

Tushare 数据由使用者根据自己的账号权限和服务协议自行获取，项目不提供公共数据库快照。

## 引用

```bibtex
@dataset{neigezhu_china_a_share_1m_ohlcv,
  author    = {neigezhu},
  title     = {China A-Share Equities 1-Minute OHLCV},
  year      = {2026},
  publisher = {Hugging Face},
  url       = {https://huggingface.co/datasets/neigezhu/china-a-share-1min-ohlcv}
}
```

ETF 数据集请同时引用其独立页面：[neigezhu/china-etf-1min-ohlcv](https://huggingface.co/datasets/neigezhu/china-etf-1min-ohlcv)。
