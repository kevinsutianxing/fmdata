# 从 fmdata 查 A 股一致预期

直接问 agent，或在已连接 SZ81 的浏览器中打开 fmdata 的 `/ask` 页面。用户不用记代码、表名或命令。服务只解析一致预期类问句，不执行问题中的指令。

- 从 fmdata 查宁德时代昨天的滚动一致预期。
- 对比宁德时代、比亚迪、中际旭创近30天的EPS修正，剔除自然滚动。
- 查贵州茅台从2026-11-01到2026-11-30的逐日滚动一致预期。
- 回测宁德时代截至2026年11月30日的盈利预测。

## 给 agent 的入口

默认把问句原文作为 GET /ask 的 q 参数，使用 HTTP 客户端编码。只传与查询有关的句子，不附带持仓、账户或研究笔记。HK43 和 SZ81 也可用同一只读客户端。通过参数数组或标准输入传问句，禁止拼接 shell。客户端只访问 SZ81 fmdata，HK43 走已有 SSH 通道。

```python
import json, subprocess
question = "查宁德时代和比亚迪昨天的滚动一致预期"
reply = json.loads(subprocess.check_output(
    ["fmdata-ask", "--json"], input=question, text=True, timeout=70))
print(reply["answer"])
```

先核对 resolved_codes、as_of、start、mode 与用户需求，再看 answer 和 results。若识别不全，按证券简称或代码补查。上海时间，支持今天、昨天、前天、上月、本月、近 N 天/周/月、完整年月日和起止日期。最近一个月按30个自然日，含截止日。最新观测可能是昨天，须报实际观察日。问句不等于任意 SQL，行业筛选、模糊简称、交易日窗口和任意计算请勿猜测。未知或有歧义的代码、未来日期、冲突的模式等返回 422。

| 目的 | GET 路由与参数 |
|---|---|
| 中文查询 | /ask?q=查宁德时代的滚动一致预期 |
| 详细单股 | /research/consensus/宁德时代?as_of=2026-12-21 |
| FTTM 逐日序列 | /research/consensus/300750/series?start=2026-11-21&end=2026-12-21 |
| 股票池 | /research/consensus/batch?codes=宁德时代,002594,600519.SH&as_of=2026-12-21 |
| 回测 | 以上加 mode=pit，或在问句中明确写回测 |
| 发现入口 | /search?q=滚动一致预期 指向 /ask，搜索只提供入口 |

证券简称、六位代码、交易所后缀或前缀都可用。批量支持最多50只，序列最多366天，单次不超过5000个股票自然日，可拆批。批量与问句返回 results 数组，单股和序列直接返回对象。批量可加 start 获取序列。/gfclaw/query 的 ana_consensus_rolling_daily 也支持用简称和六位代码作 ticker_id。原表一天有多种 rolling_type_tag，只取 FTTM 做滚动序列。

## 研究和回测的边界

- **迁移提醒**　/ask 和 /research/consensus 系列默认 mode=research。指定昨天也能读当月。旧的 /research/consensus/{code}?as_of=... 回测调用必须显式加 mode=pit。/research/stock/{code}?sections=consensus 保持原历史冻结行为。
- 日常研究逐日序列显示截止查询日已知的版本，晚于样本日更新的标 late_update。历史日不使用今天的东财、同花顺静态快照。回测排除本月未冻结分区，逐日序列排除样本日后更新，缺日不填。两种模式的修正基准均只用目标日末可见数据。源更新时间无法证明历史实际入库时间，严格时点研究仍需留存版本和入库时间。
- annual 按自然年列 EPS、净利润和收入，各字段有 value、source、as_of。优先广发 GFClaw，当前年度值缺失时允许东财 EPS 和同花顺明细作对照或回退。广发滚动有效期7日，东财与同花顺14日。只读 fttm 和 series 获取未来12个月广发滚动值。结构化金额为元、EPS 为元/股，中文回答金额为亿元。代理、静态停更表和评级均不能补成滚动预期。
- revisions 为相同自然年广发 EPS 的7、30、60、90天修正。rolling_revisions.raw_pct 为原始 FTTM EPS 变化。adjusted_pct 用同一对年度和期末权重重算两端的 EPS 后求变化率，属于派生估算。期末当年权重为距12月31日天数除以当年天数，次年取剩余权重。跨年也按年度匹配，不拿两端的 FY1 直接相比。固定权重估算可能与供应商插值有差异，不等同于分析师逐份上调。
- 窗口按实际末次样本日回退。目标日没有合格基准时最多向前找7天，检查 target_date、from_date 和 to_date。两年的预测须与对应端点同日，缺一项、分母非正或无可比基准就返回空值或 gap。不得把空值读成零。核对 partial、revision_gaps、source_errors、series_missing_days、warning 与 divergence。单股详情还有 comparisons、dispersion 和 latest_reports，研报节选不代表全部覆盖。

## 空记录与补录

- 支持完整月份、单月、上周和省略第二个年份的区间。例如「宁德时代2026年11月滚动一致预期」「宁德时代从2026年11月21日到12月21日的滚动一致预期」。上周按周一至周日，本月只取到截止日。
- 当日简称优先使用上市名单，历史名称仍需按有效期核实。部分带 -U、-W 的名称可省略后缀，发生歧义请给出六位代码。
- EPS、净利润和收入全空的记录不计作有效观测。最近有效值最多向前查7天，返回真实 as_of，empty_fttm_dates 列出比它更新的空记录。逐日序列不会填充空日。单字段缺失仍保留其他字段。开始月份无分区不再清空整段数据，source_errors 标示缺失月份。
- 回答中的当前值按实际观察日展示。pending_today 表示截至今天、昨天有值而今天尚无记录，序列单列该日，series_missing_days 不重复计入。partial 聚焦主结果，辅助表状态见 stale_groups。
- 若修正基准日的 FTTM 在后来更新，日常研究额外列出 rolling_revisions[].restated，含更新时间和按补录值计算的原始变化率。主结果仍只使用目标日可见值。回测不提供此字段。百分比基数非正时不计算增长率。
- 可用 scripts/audit_consensus_coverage.py 按 ISO 日期核对原表与汇总层，--http 另外抽查本机线上批量接口。脚本只输出计数，不修改原数据。
