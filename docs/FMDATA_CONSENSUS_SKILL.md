---
name: fmdata-consensus
description: 查询 fmdata A股一致预期、滚动一致预期、FTTM、盈利预测、EPS修正和股票池预期变化。可直接用中文问句，支持历史日期和回测。
---
# 从 fmdata 查一致预期

用户说“从 fmdata 查宁德时代近一个月的滚动一致预期”或询问多只股票的盈利预测时，直接查询并回答，不要求用户操作终端。把查询句原文交给 fmdata 的 GET /ask，参数 q。HK43 和 SZ81 首选同名客户端，输入只含查询问题，不附带持仓或账户信息。

```python
import json, subprocess, pathlib
question = "查宁德时代和比亚迪昨天的滚动一致预期"
client = str(pathlib.Path.home()/".local/bin/fmdata-ask")
reply = json.loads(subprocess.check_output([client,"--json"], input=question, text=True, timeout=70))
```

- 用用户实际问题替换示例，通过标准输入传递，不能把原话拼到 shell。检查 resolved_codes、日期和 mode，缺标的按代码补查。股票池超过50只或5000个股票自然日要拆批。
- answer 为中文摘要，results 中 annual 为自然年预测，fttm 为未来12个月，series 为逐日序列。报实际日期和来源。结构化净利润、收入为元，EPS 为元/股。缺口、补录和分歧要提示，不能用代理值填空。
- 同年 EPS 修正看 revisions。rolling_revisions 提供7/30/60/90天 raw_pct 与固定期末年度权重估算 adjusted_pct，单位均为百分数。自然滚动涨幅不代表分析师上调。
- 日常查询可读当月。回测问题必须包含“回测”或显式 mode=pit，核对 frozen_only。缺当月冻结数据时不能回退到研究模式。历史入库时点没有完整证明。
- 详细对照用 /research/consensus/{code}，批量用 /research/consensus/batch，逐日用 /research/consensus/{code}/series。不要只查旧单源 /data/analyst_consensus。更多见 SZ81 /data/fmdata/docs/CONSENSUS.md。
