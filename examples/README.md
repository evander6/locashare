# 示例

这些示例需要在项目根目录运行，并且要先完成对应数据同步。

```bash
uv run python examples/local_query_api_smoke.py
```

指定股票和日期范围：

```bash
uv run python examples/local_query_api_smoke.py --ts-code 600000.SH --start-date 20240101 --end-date 20240331
```

指定 ETF 和指数代码：

```bash
uv run python examples/local_query_api_smoke.py --fund-code 510300.SH --index-code 000300.SH --start-date 20240101 --end-date 20240331
```

示例会调用本地 Tushare-like API：

- `pro.stock_basic`
- `pro.trade_cal`
- `pro.daily`
- `pro.adj_factor`
- `pro.fund_basic`
- `pro.fund_daily`
- `pro.index_daily`
- `pro.daily_basic`
- `pro.moneyflow`
- `pro.fina_indicator`
- `pro.pro_bar`
- `pro.query`

脚本只读取本地 Parquet 文件，不会访问 Tushare，也不会消耗积分。
