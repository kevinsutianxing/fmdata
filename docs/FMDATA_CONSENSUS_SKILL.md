---
name: fmdata-consensus
description: 查询 fmdata A股财报实绩、结构化指标、一致预期、滚动一致预期、FTTM、盈利预测、EPS修正和股票池预期变化。可直接用中文问句，支持历史日期和回测。
---
# 从 fmdata 查财报与一致预期

## 结构化取数约定（2026-12-23）

先确认证券、报告期、查询截止日和用途。明确指标时直接调用相应接口，核对返回的代码、期间、来源、单位、推荐值和可用性。问句中的实际值、快报、机构观点和预测需拆开取数。服务返回 422 时修正参数，禁止绕开时间限制或用其他口径冒充。

- 财报实绩用 `GET /research/actuals/300750.SZ?period=2026-09-30&fields=basic_eps,diluted_eps,q_eps,n_income_attr_p,total_liab,fcff`。示例日期按需替换，`period` 为期末，`as_of` 为查询截止日。省略 period 时锁定同一最新报告期，默认回看截止日前五年。用 `metrics.<字段>.recommended_value`，核对 available_date、basis、unit、missing_reason。basic_eps 与 diluted_eps 为年初至期末，q_eps 为单季，fcff 是企业自由现金流。空值保持为空。observed_value 只供核查。
- 年度预测用 `GET /research/consensus/{code}?mode=screening` 或批量 `/research/consensus/batch?codes=...&mode=screening`。按 year 选年度，读 `annual[].recommended.eps.value`，利润与收入分别取 recommended 下的 net_profit_cny.value 和 revenue_cny.value。EPS 审核见 `eps_review.screening_eps`。核对 status、source、as_of、source_count 和 missing_reason。筛选禁止用主源、旧版 EPS预测或 0 填空。single 仅单源。仅需多源确认时剔除 single 和 partial。滚动未来十二个月单独读 `fttm` 或 `series`，不可用年度数替代。
- 日常研究默认 research。个股综合接口的 consensus 与专用入口同模式同口径。筛选或回测通过个股综合接口必须指定 `sections=consensus`。回测显式传 `mode=pit`，仅供核查冻结分区与当时可见性。只有取得独立的历史入库和修订证据，才能将 `usable_for_backtest=false` 的结果用于回测。严禁自动降级。
- 收盘价用个股 price_volume.close_check.recommended_value，估值取 valuation.recommended，核对观察日期、conflicts 与 window_rows。LPR 取 `/macro/lpr`。搜索时排除 historical_only。广发原表查询显式列出 columns，核对 rows_truncated 和 columns_truncated，冻结查询排除快照和未定期分区。

## 一致预期问答

筛选可用同名客户端的 `--mode screening --json`，回测核查用 `--mode pit --json`。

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
