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

- **迁移提醒**　/ask 和 /research/consensus 系列默认 mode=research。指定昨天也能读当月。旧的 /research/consensus/{code}?as_of=... 回测调用必须显式加 mode=pit。/research/stock/{code}?sections=consensus 同样默认 research，历史冻结须显式传 mode=pit，不能仅传 as_of。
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

## 一致预期每日巡检

SZ81 使用上海时间。23:10 原厂同步，23:25 核对当日数据，次日 07:40 再核对一次。每刻钟查本班状态，通过后直接退出，失败、通知失败或漏跑才执行对账。只读数据，不重刷或改写上游。班次可在 fmwatch 和 fmwatch json 查看，班次时间为计划时间，实际完成时间见 ~/.local/state/fmdata-consensus/status.json。

- 广发原表核对当日所有 FY1、FY2、FY3 和 FTTM 的 EPS、净利润、营收及日期与来源。补录、空记录、空字段分开计数。任一可比字段消失、不一致、非有限值或整体无可比字段即告警。线上批量抽查至多40只股票，固定样本加每日轮换样本，另核宁德时代中文问句。线上抽查不能保证发现未抽中股票独有的接口问题。
- 滚动 EPS 有值股票数低于基准的90%或为零时告警。取前7个自然日原表覆盖中位数与近7次不同日期健康记录中位数的较大值。每个数据日最多计一次。失败不写健康基线。
- 广发与东财逐年对比当年和未来两年的同年度 EPS，最远年度覆盖不足时单列 limited_horizon。偏差按广发绝对值计算，达到5%记入分歧，广发为零而对方非零也计入。全市场分歧占比达到25%或比同一预测年度近期健康中位数增加5个百分点，或盈亏异号达到10只或较基准增加3只时提醒。重合覆盖低于100只或低于基准90%、东财快照超过14天也提醒。不同源可能因样本或更新时点不同而分歧，提醒用于核查。
- 异常、检查器超时、读取失败走 SZ81 原有飞书巡检渠道。异常类别变化立即通知，未变化的异常每24小时再提醒，恢复发一次，正常静默。发送失败不记为已送达。收件端实际接收仍取决于飞书通道。
- 巡检脚本为 scripts/consensus_patrol.py 与 scripts/consensus_patrol_run.py。调度见 deploy/consensus-patrol.cron。手动只读试跑用 python3 -m scripts.consensus_patrol_run，默认不发消息、不改巡检状态。生产加 --live，已完成的健康班次如需重查可加 --force。

## 年度 EPS 对账与筛选

在 fmdata 直接问「汇宇制药、城建发展、复旦微电的滚动一致预期」或「九号公司的一致预期」。对比同一财年的年度 EPS，未来 12 个月（FTTM）单列。自然语言回答给出来源、日期、分歧和可比机构。东财日期可能来自文件修改时间，不等于研报发布日期。

程序筛选传 mode=screening 并按 year 读取 results[].annual[].recommended.eps.value，审核字段为 eps_review.screening_eps。保留空值，不用 0 或原始主源填补。research 中 annual[].eps.value 和旧字段 EPS预测仍表示原有主源的口径。screening 不返回旧字段，冲突未解决时屏蔽相应年度值。status=review_required 时检查 blocked_metrics 和各字段 missing_reason。source_values 保留来源和截止日，relative_gap 为相对主源绝对值的差异，主源为 0 时单看绝对差。single 仅有一个来源，within_tolerance 表示差异小于 5%，均沿用主源。严格多源筛选还应排除 single 和 partial 数据。历史查询不引用今天的股本和研报缓存。

- opposite 表示盈亏相反，divergent 表示分歧未解决，两者筛选值都为空。
- supported 仅供筛选。差异达到 5% 时，先取近 180 天同财年有效预测，每机构只留最新一条，按同一近期总股本复算。要求至少 3 家，最近一条距今不足 90 天，预测方向无正负混杂，并且仅一个来源同时与均值、中位数相差不足 5%。再要求 report_rc_full_history 中同年度 Q4 至少 3 家，按机构去重后净利润中位数换算的 EPS 也在该来源 5% 内。两库可能收录相同研报，不能视为独立证明。分歧时仅有一个候选也可能因第二库不足或不吻合而被否决。
- 九号公司在确认广发采用基础股股本时按 10 份 CDR 对应 1 股换算，保留 raw_eps_per_share。年度和 FTTM 按每份展示，逐份研报和分布统计保留源单位。北交所代码按 .BJ 对齐。
- 生产巡检刷新研报汇总并沿用既有报警。故障或汇总过期时不判定 supported。可在项目根目录手动执行 python3 -m scripts.build_consensus_reference 重建。日常 API 不扫描整份研报历史。
