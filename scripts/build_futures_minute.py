"""Stream one day of HF futures ticks into local 1-minute Parquet bars."""

from __future__ import annotations

import argparse
import os
import tempfile
import zipfile
from io import BytesIO
from pathlib import Path

import pandas as pd


SOURCE_DATASET = "siesta-lab/cn-futures-tick"
DEFAULT_OUTPUT = Path("data/fut_minute")
REQUIRED = [
    "InstrumentID", "UpdateTime", "UpdateMillisec", "LastPrice", "Volume",
    "Turnover", "OpenInterest", "BidPrice1", "BidVolume1", "AskPrice1", "AskVolume1",
]


def _remote_path(day: str) -> str:
    return f"raw/daily/{day[:6]}/{day}.zip"


def _zip_name(info: zipfile.ZipInfo) -> str:
    return info.filename if info.flag_bits & 0x800 else info.filename.encode("cp437").decode("gbk", errors="replace")


def aggregate_ticks(raw: bytes, day: str, symbols: list[str]) -> pd.DataFrame:
    df = pd.read_csv(BytesIO(raw), encoding="utf-8")
    missing = [column for column in REQUIRED if column not in df.columns]
    if missing:
        raise ValueError(f"Tick 文件缺少字段: {missing}")
    if symbols:
        normalized = df["InstrumentID"].astype(str).str.lower()
        mask = pd.Series(False, index=df.index)
        for symbol in symbols:
            mask |= normalized.eq(symbol.lower()) | normalized.str.startswith(symbol.lower())
        df = df[mask]
    if df.empty:
        return pd.DataFrame()

    base_day = pd.Timestamp(day).strftime("%Y-%m-%d")
    df["trade_time"] = pd.to_datetime(
        base_day + " " + df["UpdateTime"].astype(str), errors="coerce"
    ) + pd.to_timedelta(pd.to_numeric(df["UpdateMillisec"], errors="coerce").fillna(0), unit="ms")
    df = df.dropna(subset=["trade_time"]).sort_values(["InstrumentID", "trade_time"])
    numeric = ["LastPrice", "Volume", "Turnover", "OpenInterest", "BidPrice1", "BidVolume1", "AskPrice1", "AskVolume1"]
    for column in numeric:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    frames = []
    for ts_code, contract in df.groupby("InstrumentID", sort=False):
        grouped = contract.set_index("trade_time").resample("1min", origin="start_day")
        out = grouped.agg(
            open=("LastPrice", "first"), high=("LastPrice", "max"),
            low=("LastPrice", "min"), close=("LastPrice", "last"),
            volume=("Volume", "last"), amount=("Turnover", "last"),
            open_interest=("OpenInterest", "last"),
            bid_price1=("BidPrice1", "last"), bid_volume1=("BidVolume1", "last"),
            ask_price1=("AskPrice1", "last"), ask_volume1=("AskVolume1", "last"),
        ).dropna(subset=["close"])
        if out.empty:
            continue
        out["volume"] = out["volume"].diff().fillna(out["volume"]).clip(lower=0)
        out["amount"] = out["amount"].diff().fillna(out["amount"]).clip(lower=0)
        out = out.reset_index().rename(columns={"trade_time": "timestamp"})
        out.insert(0, "ts_code", str(ts_code))
        out.insert(1, "trade_date", pd.Timestamp(day).date())
        frames.append(out)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def process_day(day: str, output_dir: Path, symbols: list[str], upload_repo: str | None) -> Path:
    try:
        from huggingface_hub import HfApi, hf_hub_download
    except ImportError as exc:
        raise RuntimeError(
            "缺少 huggingface-hub，请先运行 `uv sync` 后再执行本命令"
        ) from exc
    day = pd.Timestamp(day).strftime("%Y%m%d")
    with tempfile.TemporaryDirectory(prefix="locashare-fut-") as temp_dir:
        zip_path = hf_hub_download(
            repo_id=SOURCE_DATASET,
            repo_type="dataset",
            filename=_remote_path(day),
            local_dir=temp_dir,
            token=os.getenv("HF_TOKEN") or None,
        )
        frames = []
        with zipfile.ZipFile(zip_path) as archive:
            for info in archive.infolist():
                name = _zip_name(info)
                if info.is_dir() or not name.lower().endswith(".csv"):
                    continue
                with archive.open(info) as handle:
                    frame = aggregate_ticks(handle.read(), day, symbols)
                if not frame.empty:
                    frames.append(frame)
        if not frames:
            raise RuntimeError(f"{day} 没有生成任何分钟数据，请检查日期或品种")
        result = pd.concat(frames, ignore_index=True).sort_values(["ts_code", "timestamp"])
        target = output_dir / f"date={day}" / "data.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        result.to_parquet(target, index=False)

    if upload_repo:
        token = os.getenv("HF_TOKEN")
        if not token:
            raise RuntimeError("上传到 Hugging Face 需要设置环境变量 HF_TOKEN")
        HfApi(token=token).upload_file(
            path_or_fileobj=str(target),
            path_in_repo=f"fut_1min/date={day}/data.parquet",
            repo_id=upload_repo,
            repo_type="dataset",
            commit_message=f"add futures 1min data {day}",
        )
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description="按日流式聚合 Hugging Face 中国期货 Tick 数据")
    parser.add_argument("--date", required=True, help="交易日，例如 2025-07-01")
    parser.add_argument("--symbol", default="", help="品种或合约，多个用逗号分隔；留空表示全部")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--upload-dataset", default=None, help="可选，例如 Evander666/cn-futures-1min")
    args = parser.parse_args()
    symbols = [item.strip() for item in args.symbol.split(",") if item.strip()]
    path = process_day(args.date, args.output_dir, symbols, args.upload_dataset)
    print(f"完成: {path}")


if __name__ == "__main__":
    main()
