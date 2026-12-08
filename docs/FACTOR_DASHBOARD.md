# Factor Lib

使用标准库脚本读取 `factor-pool/pool` 中每个因子的 `指标.csv`、`因子说明.md`、`回测图.png` 和验收记录，生成可直接打开的静态 HTML。

```bash
uv run python scripts/build_factor_dashboard.py --pool "D:/mycode/Python/因子检验框架/factor-pool/pool" --output dashboard/index.html
```

入口按入库时间倒序排列，最新因子在最上方、最早因子在最下方；默认行只显示因子名称和出处。点击因子名称后，会在当前行下方展开因子表达式、含义逻辑、回测指标、验收记录和回测四联图。

看板支持搜索、状态筛选，以及直接查看内嵌回测图。输出 HTML 会内嵌回测图，不依赖 Web 服务；因子库本身仍通过 `--pool` 指定，不要求上传到 GitHub。
