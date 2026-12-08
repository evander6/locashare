# Agent Guide

This repository is `locashare`, a local A-share and ETF market-data system.
Read this file before changing code or running a data workflow.

## Project map

- `locashare/`: Python package and local query API.
- `main.py`: CLI entry point for sync, status, scheduler, and catalog commands.
- `scripts/`: validation and Factor Lib generation scripts.
- `skills/`: portable project-level factor research skills.
- `docs/`: data-source, synchronization, and dashboard documentation.
- `dashboard/`: generated static Factor Lib page.
- `data/`, `db/`, `logs/`: local-only runtime directories; never commit them.

## Setup

Use `uv` when available:

```bash
uv sync
```

Windows PowerShell alternative:

```powershell
uv sync
Copy-Item config/settings.example.toml config/settings.toml
```

Fill in the user's own Tushare token in `config/settings.toml`. Never print,
commit, or transmit that file.

## Local database

The repository intentionally contains no Tushare database snapshot. Build a
local database with the CLI, starting with the trading calendar:

```bash
uv run python main.py sync --table trade_cal
uv run python main.py sync --table basic
uv run python main.py sync --table daily_kline --start-date 2000-01-01
uv run python main.py status
```

Run only the tables needed for the current research task. Do not run a full
historical sync automatically.

## Minute datasets

The public minute datasets are downloaded independently from Hugging Face:

- A-share equities: https://huggingface.co/datasets/neigezhu/china-a-share-1min-ohlcv
- ETFs: https://huggingface.co/datasets/neigezhu/china-etf-1min-ohlcv

The datasets use compatible Parquet fields. Download them outside this Git
repository, then configure `minute_stock_dir` and `minute_etf_dir` under
`[paths]` in `config/settings.toml`.

With the Hugging Face CLI:

```bash
hf download neigezhu/china-a-share-1min-ohlcv --repo-type dataset --local-dir "<local-data-root>/Ashare data_1min"
hf download neigezhu/china-etf-1min-ohlcv --repo-type dataset --local-dir "<local-data-root>/ETF data_1min"
```

For reproducible research, pin a dataset revision and record its commit SHA.
Do not copy the complete 40+ GB dataset into this repository.

## Factor skills and dashboard

- `skills/factor-research/SKILL.md`: reproduce and validate factors from
  research reports.
- `skills/factor-pool/SKILL.md`: version, validate, and archive factor evidence.

Generate the static Factor Lib page from an external factor pool:

```bash
uv run python scripts/build_factor_dashboard.py --pool "path/to/factor-pool/pool" --output dashboard/index.html
```

The dashboard embeds summary metrics and backtest images. Review the output
for confidential research material before publishing it.

## Verification

Run the test suite from the project environment:

```bash
uv run pytest -q
```

Windows fallback:

```powershell
.venv\Scripts\python.exe -m pytest -q
```

Also run `git diff --check` before committing. A pytest cache permission
warning may occur on managed Windows workspaces; it does not change test
results.

## Change and publishing rules

- Preserve existing user changes and do not reset the worktree.
- Keep `data/`, `db/`, `logs/`, `.venv/`, and real settings ignored.
- Do not add API keys, cookies, tokens, database files, or large market-data
  files to Git.
- Keep local API behavior backward-compatible when optimizing storage or
  DuckDB connection handling.
- Update the relevant documentation and tests when changing public behavior.
