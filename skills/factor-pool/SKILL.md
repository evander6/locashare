---
name: factor-pool
description: Manage versioned factor definitions, validation evidence, metrics, and the Factor Lib dashboard.
---

# Factor Lib skill

This project-level skill defines the portable factor-pool convention used by
`locashare` and the static Factor Lib dashboard.

## Pool layout

Each factor is stored in its own directory with:

- `因子说明.md`: definition, formula, source, and interpretation;
- `指标.csv`: validation metrics by period and market;
- `回测图.png`: backtest four-panel figure;
- `归档/<version>/`: version configuration and acceptance evidence.

The pool location is supplied at runtime with `--pool`; no machine-specific
path is required in the repository.

## Dashboard

Build a portable static page with:

```bash
uv run python scripts/build_factor_dashboard.py --pool "path/to/pool" --output dashboard/index.html
```

The page orders factors by index registration time, keeps the newest factor at
the top, and expands each row to show the formula, plain-language logic,
metrics, acceptance records, and backtest figure.

Do not commit private tokens, local database snapshots, or platform-managed
agent instructions into this repository.
