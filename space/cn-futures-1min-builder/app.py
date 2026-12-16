from __future__ import annotations

import os
import re
import tempfile
import zipfile
from pathlib import Path

import gradio as gr
import pandas as pd
from huggingface_hub import HfApi, hf_hub_download


SOURCE_DATASET = "siesta-lab/cn-futures-tick"
TARGET_DATASET = "Evander666/cn-futures-1min"


def _zip_path(trade_date: str) -> str:
    day = pd.Timestamp(trade_date).strftime("%Y%m%d")
    return f"raw/daily/{day[:6]}/{day}.zip"


def _member_name(info: zipfile.ZipInfo) -> str:
    if info.flag_bits & 0x800:
        return info.filename
    return info.filename.encode("cp437").decode("gbk", errors="replace")


def _aggregate_csv(raw: bytes, trade_date: str, symbol: str) -> pd.DataFrame:
    from io import BytesIO

    df = pd.read_csv(BytesIO(raw), encoding="utf-8")
    if symbol.strip():
        wanted = symbol.strip().lower()
        df = df[df["InstrumentID"].astype(str).str.lower().eq(wanted)]
    if df.empty:
        return pd.DataFrame()

    day = pd.Timestamp(trade_date).strftime("%Y-%m-%d")
    df["timestamp"] = pd.to_datetime(
        day + " " + df["UpdateTime"].astype(str), errors="coerce"
    ) + pd.to_timedelta(pd.to_numeric(df["UpdateMillisec"], errors="coerce").fillna(0), unit="ms")
    df = df.dropna(subset=["timestamp"]).sort_values("timestamp")
    numeric = ["LastPrice", "Volume", "Turnover", "OpenInterest", "BidPrice1", "BidVolume1", "AskPrice1", "AskVolume1"]
    for column in numeric:
        df[column] = pd.to_numeric(df[column], errors="coerce")
    grouped = df.set_index("timestamp").resample("1min", origin="start_day")
    out = grouped.agg(
        ts_code=("InstrumentID", "last"),
        open=("LastPrice", "first"),
        high=("LastPrice", "max"),
        low=("LastPrice", "min"),
        close=("LastPrice", "last"),
        volume=("Volume", "last"),
        amount=("Turnover", "last"),
        open_interest=("OpenInterest", "last"),
        bid_price1=("BidPrice1", "last"),
        bid_volume1=("BidVolume1", "last"),
        ask_price1=("AskPrice1", "last"),
        ask_volume1=("AskVolume1", "last"),
    ).dropna(subset=["close"])
    out["volume"] = out["volume"].diff().fillna(out["volume"]).clip(lower=0)
    out["amount"] = out["amount"].diff().fillna(out["amount"]).clip(lower=0)
    out = out.reset_index(names="trade_time")
    out.insert(0, "trade_date", pd.Timestamp(trade_date).date())
    return out


def build_one_day(trade_date: str, symbol: str, progress=gr.Progress()) -> str:
    token = os.environ.get("HF_TOKEN")
    if not token:
        raise gr.Error("请先在 Space Settings → Secrets 中设置 HF_TOKEN")
    parsed = pd.Timestamp(trade_date)
    if pd.isna(parsed):
        raise gr.Error("日期格式应为 YYYY-MM-DD")
    day = parsed.strftime("%Y%m%d")
    path = _zip_path(day)
    progress(0.1, desc=f"下载 {path}")
    with tempfile.TemporaryDirectory() as tmp:
        zip_path = hf_hub_download(
            repo_id=SOURCE_DATASET,
            repo_type="dataset",
            filename=path,
            token=token,
            local_dir=tmp,
        )
        frames = []
        with zipfile.ZipFile(zip_path) as archive:
            members = archive.infolist()
            for index, info in enumerate(members):
                name = _member_name(info)
                if info.is_dir() or not name.lower().endswith(".csv"):
                    continue
                with archive.open(info) as handle:
                    frame = _aggregate_csv(handle.read(), day, symbol)
                if not frame.empty:
                    frames.append(frame)
                progress(0.1 + 0.7 * (index + 1) / max(len(members), 1), desc=f"处理 {index + 1}/{len(members)}")
        if not frames:
            raise gr.Error("没有找到匹配的合约或该交易日没有数据")
        result = pd.concat(frames, ignore_index=True).sort_values(["ts_code", "trade_time"])
        output = Path(tmp) / f"fut_1min_{day}.parquet"
        result.to_parquet(output, index=False)
        target_path = f"fut_1min/date={day}/data.parquet"
        HfApi(token=token).upload_file(
            path_or_fileobj=str(output),
            path_in_repo=target_path,
            repo_id=TARGET_DATASET,
            repo_type="dataset",
            commit_message=f"add futures 1min data {day}",
        )
    progress(1.0, desc="完成")
    return f"已上传 {len(result):,} 行到 {TARGET_DATASET}/{target_path}"


with gr.Blocks(title="CN Futures 1min Builder") as demo:
    gr.Markdown("# 📈 CN Futures Tick → 1min\n按交易日处理一个原始 ZIP，并上传到你的结果 Dataset。")
    with gr.Row():
        trade_date = gr.Textbox(value="2025-07-01", label="交易日", placeholder="YYYY-MM-DD")
        symbol = gr.Textbox(value="", label="品种/合约，可留空", placeholder="例如 rb2605 或 rb")
    run = gr.Button("开始聚合并上传", variant="primary")
    result = gr.Textbox(label="结果")
    run.click(build_one_day, inputs=[trade_date, symbol], outputs=result)


if __name__ == "__main__":
    demo.launch()
