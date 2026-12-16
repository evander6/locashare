---
title: CN Futures 1min Builder
emoji: 📈
colorFrom: blue
colorTo: indigo
sdk: gradio
sdk_version: 5.49.1
app_file: app.py
---

# CN Futures 1min Builder

从 `siesta-lab/cn-futures-tick` 读取指定交易日的原始 Tick ZIP，聚合为 1 分钟 OHLCV，并上传到 `Evander666/cn-futures-1min`。

在 Space Settings → Secrets 中设置：

```text
HF_TOKEN=你的 Hugging Face 写入 Token
```

第一次只建议处理单个交易日和单个品种进行验证。
