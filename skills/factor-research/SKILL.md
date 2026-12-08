---
name: factor-research
description: Reproduce and validate broker-report factors on local A-share data with explicit assumptions, timing checks, and evidence.
---

# Factor Research skill

This portable project skill provides a disciplined workflow for reproducing
research-report factors. It is designed to work with the local `locashare`
data API and does not assume a machine-specific data path.

## Use when

- reproducing a factor from a broker report or factor document;
- checking whether reported IC, grouped returns, or annualized performance can
  be reproduced locally;
- documenting differences between the report and the local implementation.

Do not use it for simple data retrieval, plotting an existing result, or
parameter optimization without a reproduction question.

## Required workflow

1. Decompose the report into a definition, universe, frequency, direction,
   holding rule, cost, and evaluation period.
2. Record missing information and choose approximations before coding.
3. Check local data coverage and exclusions before constructing the factor.
4. Define signal, portfolio formation, and execution timing to avoid look-ahead
   bias.
5. Build the factor with auditable intermediate columns.
6. Report grouped returns, RankIC, volatility, drawdown, Sharpe, and costs.
7. Separate in-sample and out-of-sample periods.
8. Diagnose differences by sign, scale, timing, universe, and data coverage;
   do not silently tune the implementation to match the report.
9. Deliver the formula, assumptions, limitations, metrics, and a four-panel
   backtest figure.

## Evidence convention

Store a versioned factor definition, metrics CSV, backtest figure, and
acceptance record in the factor-pool layout documented by
`skills/factor-pool/SKILL.md`. Build the static Factor Lib page with:

```bash
uv run python scripts/build_factor_dashboard.py --pool "path/to/pool" --output dashboard/index.html
```

This repository contains a portable summary of the workflow. Platform-managed
agent instructions and private local data are intentionally not copied here.
