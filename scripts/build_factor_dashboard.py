"""Build a portable static HTML dashboard from a factor-pool directory."""
from __future__ import annotations

import argparse
import base64
import csv
import html
import json
import mimetypes
import re
from pathlib import Path


def text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace") if path.exists() else ""


def clean_markdown(value: str) -> str:
    lines = []
    for line in value.splitlines():
        if line.strip() == "---":
            continue
        lines.append(line.lstrip("# ").replace("**", "").replace("`", ""))
    return "\n".join(lines).strip()


def data_uri(path: Path) -> str:
    mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    encoded = base64.b64encode(path.read_bytes()).decode("ascii")
    return f"data:{mime};base64,{encoded}"


def build_logic(config: dict, record_text: str) -> str:
    formula = config.get("formula", "")
    frequency = {"monthly": "月频", "daily": "日频", "weekly": "周频"}.get(config.get("frequency", ""), config.get("frequency", ""))
    direction = {"positive": "正向", "negative": "负向"}.get(config.get("direction", ""), config.get("direction", ""))
    parameters = config.get("parameters", {})
    parts = []
    if frequency or direction:
        parts.append(f"这是一个{frequency or '截面'}因子，原始方向为{direction or '未记录'}。")
    if "support volume" in formula:
        parts.append("它衡量趋势资金对个股的净支持程度：先用支持量减去阻力量，再按流通股本归一化，最后计算滚动均值。数值越高，表示净支持越强。")
    elif "VWAP" in formula:
        parts.append("它衡量趋势资金成交价格相对全市场成交价格的偏离，先计算两者的 VWAP 比值，再取滚动均值。数值越高，表示趋势资金成交价格相对更强。")
    else:
        parts.append("因子表达式和参数定义见下方，原始说明与验收记录保留在展开的证据区。")
    if "threshold" in parameters and "90th percentile" in parameters["threshold"]:
        parts.append("放量阈值取此前五个交易日分钟成交量的 90 分位。")
    elif parameters.get("threshold"):
        parts.append(f"放量识别规则：{parameters['threshold']}。")
    if "smoothing" in parameters and "20 sessions" in parameters["smoothing"]:
        parts.append("使用 20 个交易日的滚动均值，至少需要 15 个有效观测。")
    elif parameters.get("smoothing"):
        parts.append(f"平滑处理：{parameters['smoothing']}。")
    if "universe" in parameters and "top 800" in parameters["universe"]:
        parts.append("股票池取每月末市值排名前 800 的股票，作为中证 800 的近似范围。")
    elif parameters.get("universe"):
        parts.append(f"股票池：{parameters['universe']}。")
    if "neutralization" in parameters and "log total_mv" in parameters["neutralization"]:
        parts.append("截面上对总市值取对数后做残差化处理，以降低规模暴露。")
    elif parameters.get("neutralization"):
        parts.append(f"截面处理：{parameters['neutralization']}。")
    conclusion = re.search(r"## 结论\s*\n+([^#]+)", record_text)
    if conclusion:
        conclusion_text = " ".join(conclusion.group(1).split()).replace("research 范围", "研究范围")
        parts.append("验收结论：" + conclusion_text)
    return "".join(parts)


def load_factor(path: Path) -> dict | None:
    metrics_path = path / "指标.csv"
    if not metrics_path.exists():
        return None
    with metrics_path.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        return None
    description_text = text(path / "因子说明.md")
    record_root = path / "归档" / "v1.0.0" / "record.md"
    record_root_text = text(record_root)
    config_path = path / "归档" / "v1.0.0" / "config.json"
    try:
        config = json.loads(text(config_path)) if config_path.exists() else {}
    except json.JSONDecodeError:
        config = {}
    source = "未填写出处"
    source_match = re.search(r"来源：([^\r\n]+)", description_text)
    if not source_match:
        source_match = re.search(r"来源：([^\r\n]+)", record_root_text)
    if source_match:
        source = source_match.group(1).strip()
    expression = "未提取到因子表达式"
    for line in description_text.splitlines():
        candidate = line.strip().strip("`")
        if "=" in candidate and not candidate.startswith("因子 ID"):
            expression = candidate
            break
    records = []
    for row in rows:
        record = row.get("验收记录", "")
        record_path = path / record.replace("/", "\\") if record else None
        records.append({
            "metrics": row,
            "record": clean_markdown(text(record_path)) if record_path else "",
        })
    image = path / "回测图.png"
    return {
        "name": path.name,
        "source": source,
        "expression": expression,
        "description": clean_markdown(description_text),
        "logic": build_logic(config, record_root_text),
        "image": data_uri(image) if image.exists() else "",
        "records": records,
    }


def load_pool(pool: Path) -> list[dict]:
    factors = [f for child in sorted(pool.iterdir()) if child.is_dir() for f in [load_factor(child)] if f]
    index_text = text(pool / "index.md")
    dates = {}
    for line in index_text.splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) >= 8 and cells[0] not in {"因子 ID", "---"} and not cells[0].startswith("-"):
            dates[cells[1]] = cells[7]
    for factor in factors:
        factor["date"] = dates.get(factor["name"], "")
    return sorted(factors, key=lambda item: item.get("date", ""), reverse=True)


def build_html(factors: list[dict], pool: Path) -> str:
    payload = json.dumps(factors, ensure_ascii=False).replace("</", "<\\/")
    pool_label = html.escape(str(pool))
    return f'''<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Factor Lib · Locashare</title>
<style>
:root{{--ink:#172033;--muted:#667085;--line:#e4e7ec;--blue:#2563eb;--blue-soft:#eff6ff;--green:#087443;--bg:#f3f6fa}}
*{{box-sizing:border-box}}body{{margin:0;background:radial-gradient(circle at 90% 0,#e9f1ff 0,transparent 32%),var(--bg);color:var(--ink);font:14px/1.6 system-ui,"Microsoft YaHei",sans-serif}}
header{{position:relative;overflow:hidden;background:linear-gradient(120deg,#08142f,#173b76 70%,#2865b8);color:white;padding:46px max(20px,calc((100vw - 1080px)/2)) 42px;box-shadow:0 8px 28px #0b173333}}header:after{{content:"";position:absolute;right:-90px;top:-130px;width:360px;height:360px;border:1px solid #ffffff22;border-radius:50%;box-shadow:0 0 0 32px #ffffff08,0 0 0 64px #ffffff05}}header:before{{content:"FACTOR RESEARCH / LOCASHARE";display:block;color:#9ec5ff;font-size:10px;font-weight:800;letter-spacing:2.4px;margin-bottom:12px}}h1{{position:relative;z-index:1;margin:0 0 7px;font-size:34px;letter-spacing:-.8px}}header p{{position:relative;z-index:1;margin:0;color:#cbd9ef;font-size:14px}}
main,footer{{max-width:1080px;margin:28px auto;padding:0 20px}}.toolbar{{display:flex;gap:10px;margin-bottom:18px;flex-wrap:wrap}}input,select{{border:1px solid #d9e1ed;border-radius:11px;background:#ffffffd9;padding:11px 13px;color:var(--ink);box-shadow:0 3px 10px #1018280a;backdrop-filter:blur(8px)}}input{{min-width:300px}}input:focus,select:focus{{outline:3px solid #2563eb22;border-color:var(--blue)}}
.grid{{display:block;position:relative;padding-left:30px}}.grid:before{{content:"";position:absolute;left:10px;top:13px;bottom:13px;width:2px;background:linear-gradient(#9bbcf3,#dce6f5)}}.card{{position:relative;background:#fffffff2;border:1px solid #dfe6f0;border-radius:14px;overflow:hidden;box-shadow:0 4px 14px #1018280b;margin-bottom:13px;transition:transform .2s,box-shadow .2s,border-color .2s}}.card:hover{{transform:translateY(-1px);box-shadow:0 8px 24px #10182814}}.card:before{{content:"";position:absolute;left:-26px;top:22px;width:10px;height:10px;border:3px solid var(--bg);border-radius:50%;background:#7da7ee;box-shadow:0 0 0 2px #b8cdf0}}.card[open]{{border-color:#91b6f2;box-shadow:0 10px 28px #2563eb18}}.card[open]:before{{background:var(--blue);box-shadow:0 0 0 3px #b8cdf0}}
summary{{cursor:pointer;padding:17px 20px;list-style:none;display:flex;align-items:center;justify-content:space-between;gap:18px}}summary::-webkit-details-marker{{display:none}}summary:after{{content:"展开详情  ＋";white-space:nowrap;color:#8a97aa;font-size:12px;font-weight:600}}.card[open] summary:after{{content:"收起详情  −";color:var(--blue)}}h2{{margin:0 0 5px;font-size:17px;letter-spacing:.1px}}.meta,footer{{color:var(--muted);font-size:12px}}.badge{{color:var(--green);background:#ecfdf3;border:1px solid #bbf7d0;border-radius:99px;padding:2px 8px;font-size:11px;font-weight:700}}
.body{{border-top:1px solid var(--line);padding:23px 20px 26px;background:linear-gradient(180deg,#fafdff,#fff)}}h3{{font-size:12px;text-transform:uppercase;letter-spacing:.8px;margin:21px 0 9px;color:#344054}}h3:first-child{{margin-top:0}}.description,.record{{white-space:pre-wrap;color:#475467;max-height:240px;overflow:auto}}.description{{background:linear-gradient(110deg,#eff6ff,#f8fbff);border:1px solid #d7e7ff;border-left:3px solid #72a2f2;border-radius:0 9px 9px 0;padding:13px 15px}}table{{width:100%;border-collapse:separate;border-spacing:0;overflow:hidden;border:1px solid var(--line);border-radius:10px;margin:12px 0 19px;background:white}}th,td{{border-bottom:1px solid var(--line);padding:9px 8px;text-align:left;font-size:12px}}th{{color:var(--muted);font-weight:700;background:#f8fafc}}tbody tr:nth-child(odd) td{{background:#fcfdff}}tr:last-child td{{border-bottom:0}}.plot{{display:block;width:100%;border:1px solid #dbe4ef;border-radius:11px;background:white;padding:6px;box-shadow:0 4px 14px #1018280a}}.record{{background:#f8fafc;border:1px solid var(--line);border-radius:8px;padding:11px}}.body>details{{margin:13px 0;color:var(--muted)}}.body>details summary{{padding:8px 0;display:block;color:var(--blue);font-size:12px}}.body>details summary:after{{content:""}}
footer{{padding-bottom:34px;line-height:1.8}}
@media(max-width:640px){{header{{padding:30px 20px}}h1{{font-size:26px}}main,footer{{padding:0 14px}}.grid{{padding-left:22px}}.grid:before{{left:7px}}.card:before{{left:-21px}}summary{{display:block}}summary:after{{display:block;margin-top:8px}}input{{min-width:0;width:100%}}table{{display:block;overflow-x:auto;white-space:nowrap}}}}
</style></head><body><header><h1>Factor Lib</h1><p>因子定义、出处、验收指标与版本证据 · 共 <span id="count"></span> 个因子</p></header>
<main><div class="toolbar"><input id="search" placeholder="搜索因子名称、出处或版本"><select id="status"><option value="">全部验收状态</option><option>qualified</option><option>research</option><option>retired</option></select></div><section id="grid" class="grid"></section></main>
<footer>数据目录：{pool_label}<br>由 scripts/build_factor_dashboard.py 生成。</footer>
<script>
const factors={payload};
const esc=v=>String(v??'').replace(/[&<>'"]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;',"'":'&#39;','"':'&quot;'}}[c]));
const fmt=v=>{{const n=Number(v);return Number.isFinite(n)?(Math.abs(n)<1?(n*100).toFixed(2)+'%':n.toFixed(3)):esc(v)}};
function render(){{const q=document.querySelector('#search').value.toLowerCase(),s=document.querySelector('#status').value;
const fs=factors.filter(f=>{{const all=[f.name,f.source,f.date,...f.records.map(x=>Object.values(x.metrics).join(' '))].join(' ').toLowerCase();return all.includes(q)&&(!s||f.records.some(x=>x.metrics['验收']===s))}});
document.querySelector('#count').textContent=factors.length;document.querySelector('#grid').innerHTML=fs.map((f,i)=>`<details class="card"><summary><h2>${{esc(f.name)}} <span class="badge">${{esc(f.records[0].metrics['验收']||'unknown')}}</span></h2><div class="meta">出处：${{esc(f.source)}} · 入库：${{esc(f.date||'未记录')}}</div></summary><div class="body"><h3>因子表达式</h3><div class="record">${{esc(f.expression)}}</div><h3>含义与逻辑</h3><div class="description">${{esc(f.logic)}}</div><details><summary>查看原始因子说明</summary><div class="record">${{esc(f.description)}}</div></details><h3>回测指标</h3><table><thead><tr><th>区间</th><th>样本</th><th>RankIC</th><th>年化</th><th>波动</th><th>回撤</th><th>Sharpe</th><th>Calmar</th></tr></thead><tbody>${{f.records.map(x=>`<tr><td>${{esc(x.metrics['区间'])}}</td><td>${{esc(x.metrics['样本'])}}</td><td>${{fmt(x.metrics['RankIC'])}}</td><td>${{fmt(x.metrics['费前年化'])}}</td><td>${{fmt(x.metrics['年化波动'])}}</td><td>${{fmt(x.metrics['最大回撤'])}}</td><td>${{fmt(x.metrics['夏普'])}}</td><td>${{fmt(x.metrics['卡玛'])}}</td></tr><tr><td colspan="8"><details><summary>展开验收记录</summary><div class="record">${{esc(x.record||'未找到验收记录')}}</div></details></td></tr>`).join('')}}</tbody></table>${{f.image?`<h3>回测四联图</h3><img class="plot" src="${{f.image}}" alt="${{esc(f.name)}} 回测四联图">`:''}}</div></details>`).join('')||'<p>没有匹配的因子。</p>'}}
document.querySelector('#search').addEventListener('input',render);document.querySelector('#status').addEventListener('change',render);render();
</script></body></html>'''


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("dashboard/index.html"))
    args = parser.parse_args()
    factors = load_pool(args.pool)
    if not factors:
        raise SystemExit(f"未找到包含 指标.csv 的因子目录: {args.pool}")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(build_html(factors, args.pool), encoding="utf-8")
    print(f"已生成 {args.output}，包含 {len(factors)} 个因子")


if __name__ == "__main__":
    main()
