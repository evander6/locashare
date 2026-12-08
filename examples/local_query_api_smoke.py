from __future__ import annotations

import argparse
import sys

from locashare import pro_api


def _print_frame(title: str, df, rows: int = 5) -> None:
    print(f"\n## {title}")
    print(f"行数: {len(df)}")
    if df.empty:
        print("(空)")
        return
    print(df.head(rows).to_string(index=False))


def run_examples(
    ts_code: str,
    fund_code: str,
    index_code: str,
    start_date: str,
    end_date: str,
    trade_date: str,
) -> None:
    pro = pro_api()

    basic = pro.stock_basic(
        ts_code=ts_code,
        fields="ts_code,symbol,name,market,exchange,list_status,list_date,delist_date",
    )
    _print_frame("股票基础信息 stock_basic", basic)

    trade_cal = pro.trade_cal(
        exchange="SSE",
        start_date=start_date,
        end_date=end_date,
        is_open="1",
        fields="exchange,cal_date,is_open,pretrade_date",
    )
    _print_frame("交易日历 trade_cal", trade_cal)

    daily = pro.daily(
        ts_code=ts_code,
        start_date=start_date,
        end_date=end_date,
        fields="ts_code,trade_date,open,high,low,close,vol,amount",
    )
    _print_frame("日线行情 daily", daily)
    query_trade_date = daily.iloc[-1]["trade_date"] if not daily.empty else trade_date

    adj_factor = pro.adj_factor(
        ts_code=ts_code,
        start_date=start_date,
        end_date=end_date,
        fields="ts_code,trade_date,adj_factor",
    )
    _print_frame("复权因子 adj_factor", adj_factor)

    fund_basic = pro.fund_basic(
        ts_code=fund_code,
        fields="ts_code,name,fund_type,invest_type,status,list_date,market,benchmark",
    )
    _print_frame("ETF 基础信息 fund_basic", fund_basic)

    fund_daily = pro.fund_daily(
        ts_code=fund_code,
        start_date=start_date,
        end_date=end_date,
        fields="ts_code,trade_date,open,high,low,close,vol,amount",
    )
    _print_frame("ETF 日行情 fund_daily", fund_daily)

    index_daily = pro.index_daily(
        ts_code=index_code,
        start_date=start_date,
        end_date=end_date,
        fields="ts_code,trade_date,open,high,low,close,vol,amount",
    )
    _print_frame("指数日行情 index_daily", index_daily)

    qfq = pro.pro_bar(
        ts_code=ts_code,
        start_date=start_date,
        end_date=end_date,
        adj="qfq",
    )
    _print_frame("前复权行情 pro_bar(adj=qfq)", qfq)

    hfq = pro.pro_bar(
        ts_code=ts_code,
        start_date=start_date,
        end_date=end_date,
        adj="hfq",
    )
    _print_frame("后复权行情 pro_bar(adj=hfq)", hfq)

    by_query = pro.query(
        "pro_bar",
        ts_code=ts_code,
        trade_date=query_trade_date,
        adj="qfq",
    )
    _print_frame(f"按接口名查询前复权 query('pro_bar', trade_date={query_trade_date})", by_query)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="使用本地 Parquet 数据快速验证 Tushare-like 查询 API。"
    )
    parser.add_argument("--ts-code", default="000001.SZ", help="股票代码，例如 000001.SZ")
    parser.add_argument("--fund-code", default="510300.SH", help="ETF 代码，例如 510300.SH")
    parser.add_argument("--index-code", default="000300.SH", help="指数代码，例如 000300.SH")
    parser.add_argument("--start-date", default="20240101", help="开始日期，格式 YYYYMMDD")
    parser.add_argument("--end-date", default="20240331", help="结束日期，格式 YYYYMMDD")
    parser.add_argument("--trade-date", default="20240102", help="单个交易日，格式 YYYYMMDD")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        run_examples(
            ts_code=args.ts_code,
            fund_code=args.fund_code,
            index_code=args.index_code,
            start_date=args.start_date,
            end_date=args.end_date,
            trade_date=args.trade_date,
        )
    except FileNotFoundError as exc:
        print(f"缺少本地数据: {exc}", file=sys.stderr)
        print("请先运行对应的同步命令，例如:", file=sys.stderr)
        print("  uv run python main.py sync --all", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
