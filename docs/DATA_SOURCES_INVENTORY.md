# 数据源全量清单（2026-11-09 实测盘点）

> 维护规则：新增数据源必须登记到此表；每季度或新增源时复核「探活」列。

## ⛑ 缺数据急救卡（补数据先看这，别现场发挥）

1. **先定位**：缺的是哪张表/哪段时间？`ls -la ~/fmdata/store/<域>/<表>.csv` 看 mtime + `python3 -c "import pandas as pd; df=pd.read_csv('<文件>'); print(df.tail(3))"` 看尾部日期
2. **按路由表选源**（见下文「按用途路由」）：该数据的首选/次选源是什么，别跳过直接找新源
3. **补洞命令速查**：
   - HK 日线（00700/09988/02800/09618）：`python3 ~/fmdata/scripts/fetch_hk_daily_incremental.py`（幂等自动补洞，16:30 前不收当日棒；深历史洞 <5 年用 westock，更老用 tushare hk_daily 配额，5次/天省着烧）
   - SW 金工因子：`python3 ~/fmdata/scripts/backfill_sw_factors.py`（幂等，最近 3 个月 force；服务端发布滞后 >38 天属正常勿惊）
   - 海外 FRED 系（vix/sp500/usd_index 等）：`curl -X POST -H "X-API-Key: $(grep FMDATA_ADMIN_KEY ~/fmdata/.env | cut -d= -f2)" http://127.0.0.1:1934/fetch/<名>`；DXY/WTI 出版滞后 3-12 天属 FRED 节奏非故障
   - 美元指数 `dxy_index`（2026-11-27 起 GVRM 看板的 DXY 用它；广发数仓 `macro_data` 表的 Wind 代码 M0000271，逐工作日、次日发布、水平约 100）：不走 `/fetch`，直接 `python3 ~/fmdata/store/scripts/fetch_dxy_index.py`（幂等；五条校验任一不过就退出码 1、不覆盖旧文件、stderr 一行中文原因），cron 23:30 等 gfclaw 23:10 同步放锁后自动跑。🔴`usd_index` 是欧元兑美元（FRED DEXUSEU，周更，水平约 1.1），不是美元指数，涨跌方向相反
   - 交易日历（A 股 / 港股 / 美股，2026-11-27 增）：fmdata `trading_calendar`（`/data/trading_calendar`；只列开市日，`market,date,early_close`，美股提前收盘日 `early_close=1`）。脚本里查日历用 `~/fmdata/store/scripts/trade_calendar.py`（只用标准库，`-I` 隔离模式下也能 import：`last_closed_session("US", now_utc)` 给最近一个已收盘的交易日）。每周日 05:40 由 `fetch_trading_calendar.py` 重建（A 股 / 港股取广发数仓日历表，美股取 exchange_calendars 的 NYSE），失败自带告警；日历不可用时各抓取脚本按原逻辑执行
   - FMP/AV：免费档配额见下表陷阱区，AV 25 次/天只够逐 symbol
   - **治理日志固定 `❌ <名>: HTTP Error 502`**（秒回、非超时）：`journalctl --user -u fmdata --since "12 hours ago" | grep '<名>'` 看服务端真因。`script not in allowlist`（source:agent 脚本没进 `fmdata/recipe_fetcher.py::AGENT_SCRIPT_ALLOWLIST`）分两种修，**别修反**：①有专属 cron、数据不靠治理刷新 → 登记治理脚本 `EXTERNALLY_REFRESHED_BY_CRON`，免重启（2026-11-25 cboe_historical）；②治理是唯一刷新路径 → 补 allowlist 一行 + `systemctl --user restart fmdata` 才加载（2026-11-25 sw_industry_pts：monthly 窗口每月 502、数据停在 07-07 无人察，补跑后 5491→5504 行）。只登记跳过而不修刷新 = 永久静默陈旧。治理 Phase 3 开头的「结构性502预检」会点名未登记者与"改了没重启"
4. **补完验证**：行数对不对、日期接上没、抽查 3 行数值（对照另一源）
5. **登记**：如果发现新的缺口模式/坑 → 写进本文档对应段落，别只留在聊天里


> 探活方式：`python3 /tmp/cred_probe_20261109.py`（模板，按需重建）；本次全部凭据实测通过。

## 一、总览（凭据健康度）

| # | 数据源 | 域 | 凭据位置 | 探活(11-09) | 配额/限制 | 续期方式 |
|---|--------|-----|----------|:---:|-----------|----------|
| 1 | tushare | 国内 | `~/fmdata/.env TUSHARE_TOKEN` | ✅ | 2000积分档；hk_daily 5次/天**已迁出日常用量**（2026-11-09 起增量走 ifzq/westock 免费源，配额全留深历史回填）；factor_value 1000次/天滚动窗 | 年付¥2000（因子库），2026-08 续 |
| 2 | akshare + QG代理池1 | 国内 | `.env QG_PROXY_AUTHKEY/1` | ✅ | **2026-11-28 晚主备对调（台账 SZ3-056）：现在在役的是原来备用那一池——`.env` 的 `QG_PROXY_AUTHKEY` / `QG_PROXY_AUTHPWD`（11-28 06:37 读数余额 1114），带 `_2` 的一对是原来在役那一池（余额 9697，备用）。** 余额制（2026-09-03 充值）；🔴裸连必封 IP；**2026-11-16 减负：中债/上金所/sina 系 6 recipe 已切 proxy:direct（非东财主机不封数据中心 IP，实测直连稳定），performance_express 因消费者暂停降频 manual——日度代理调用 ~80%↓，现仅剩东财系刚需（us_stock_spot/china_bond_index/研报系）走池**；**2026-11-28 换源：宏观 / 利率 / 债市 / 黄金 12 个数据集（pmi、credit、macro_tsf、macro_tsf_flow、macro_ip2、macro_retail、macro_fai、macro_usdcny、cgb_yield_curve、bond_composite_index、bond_composite_full_price、gold_sge）不再走 akshare，改由广发 gfclaw 数仓物化（`~/fmdata/store/scripts/fetch_gfclaw_macro.py`，只读本地 parquet、不联网，配方 `source: agent`、夜班刷新）；另退役 16 个不好使的配方。`source: akshare` 的配方现在剩 16 个：按需取的宏观类 13（macro_elec / macro_exports / macro_fiscal / macro_gdp / macro_house_price / macro_imports / macro_ip_yoy / macro_lpr / macro_real_estate / macro_trade_balance / macro_trade_customs / macro_unemployment / macro_usdcny_boc）、bond_treasury_index、analyst_consensus；**2026-11-28 晚收口：`income_full`、`performance_express` 也换成广发数仓物化了（`~/fmdata/store/scripts/fetch_gfclaw_financial.py`）；半年报线 2 个配方、东财研报列表 `research_reports` 退役；基金类 6 个和业绩预告当天下午退役归档（台账 SZ3-044）。`source: akshare` 的配方现在剩 15 个：上面按需取的宏观类 13、`bond_treasury_index`、`analyst_consensus`。另外还有 3 个配方写的是 `source: agent`、脚本里调 akshare：`consensus_refresh`（周刷，写出 analyst_consensus / consensus_detail / consensus_proxy）、`actual_financials`（东财业绩报表，数仓的 ROE 有 0.3％ 坏值所以没换；2026-11-28 晚起不再调 akshare——脚本自己套 QG 代理池取东财数据中心接口，台账 SZ3-052）、`disclosure_report`（巨潮）、`margin_detail`（交易所接口）。为什么留着见台账 SZ3-042、SZ3-052** | 余额耗尽时充值 |
| 3 | QG代理池2 (kevinsu) → 2026-11-28 晚起是在役池 | 国内 | `.env QG_PROXY_AUTHKEY` / `QG_PROXY_AUTHPWD`（对调前在 `_2`） | ✅（在役） | **2026-11-28 晚主备对调（台账 SZ3-056）**：`.env` 里两对的值互换，kevinsu 那一池现在在役（11-28 06:37 读数余额 1114），原来在役那一池退为备用（在 `_2` 两个变量里，余额 9697）；原在役账号 11-28 晚在会话终端输出里露过一次，要作废得在服务商后台改密码或换 key，等用户定 | 余额不足时充值；在役池抽不到出口时 fmdata 自动落到备用池；看门狗每天 06:37 读两池余额 |
| 4 | 妙想 MCP（东财） | 国内 | `.env EM_API_KEY` = CC `mx-ds-mcp` | ✅ | 官方认证 API。🔴自然语言接口映射到的报表会无声下线：`mx_fund_finance_data` 的「ETF 申购赎回清单」2026-10-30 后返回空数据、接口不报错（台账 SZ3-004），日更的结构化抓取别依赖它 | 长效，无到期 |
| 4.5 | 中信前瞻AI产业链库 | 国内 | https://h97m3ln5.qwenwork.host/api/chart-data (公开JSON端点,机构订阅站) → SZ81 fetch_citic_ai_chain.py | ✅ | 每日1GET(源~11:49更新,礼节频率);155序列(LLM价格/ARR/GPU租赁/CDS/Z-Spread/期限结构)+长债; fmdata citic_ai_credit/citic_ai_bonds/citic_ai_series_long(155序列长表)/citic_ai_series_meta + 日期化PIT原始存档 + GVRM ai_credit键 | 免费(订阅站) |
| 5 | 申万金工 MCP | 国内 | `.env SW_MCP_URL/R63G**` = CC `sw-goldeneng` | ✅ | 个人邀请码授权；礼貌限速 0.15s/call；120行/响应；get_factor_value 已下线→用 get_factor_series。看板数据集(2026-11-11)：sw_tech_screen/sw_pattern_map(形态温度,D+1)/sw_macro_snapshot(利率商品,~60日窗) 三个 fetcher cron 19:05-19:10 落 store/data/sw/ | 邀请码长效 |
| 6 | 腾讯自选股 StockBuddy | 国内+港美 | `.env WESTOCK_*`（fskey 会话） | ✅ 今日新接 | A股实时/美股延盘；token ~100h 无 refresh_token | **fskey 自动重铸**（cron 08:57）；🔴fskey 失效才需人工重授权 |
| 7 | 天软 cjpy (TS-OPI) | 国内 | `~/.cjpy/config.json token` | ✅ | IP 白名单制，改出口须重启。**有访问次数上限**：超限回 HTTP 401 `Session access count limit exceeded`（与 token 过期同一个状态码，本机分不出）；2026-11-26 20 点前后触发，11-27 09:38–10:15 之间恢复，不是按天零点重置，规则无文档，再遇先问长江金工、别盲目重试。按量大的活是因子库 cjpy70 的全A补拉（2026-11-27 补完，106 个月全A），由 agy 的 `cjpy-all-a-resume.timer` 续传；每日在用的只有 `usdcny_central_parity`（09:57 cron） | token 长效（商业 token，勿外泄） |
| 8 | FRED | 海外 | `.env FRED_API_KEY`（SZ91 持有，SSH 注入 HK43 执行） | ✅ | 免费近乎无限 | 无 |
| 9 | Alpha Vantage | 海外 | `.env AV_API_KEY` | ✅ | 🔴免费 25 次/天（av_us_earnings 日耗 1-2 次） | 无 |
| 10 | FMP | 海外 | `.env FMP_API_KEY` | ✅（/stable 端点） | free tier；🔴v3 端点已全线退役，只能用 `/stable/*`（fetch_fmp.py 已就位） | 无 |
| 11 | NewsAPI | 海外 | `.env NEWSAPI_KEY`（HK43 执行） | ✅ | 免费 100 次/天（现用 3 次/天）；top-headheads 对免费档被拦属正常，走 /v2/everything | 无 |
| 12 | 腾讯公开行情 (qt/ifzq.gtimg) | 港美 | 无凭据 | ✅ | qt.gtimg.cn 实时 quote（GBK）；ifzq K线（**HK 日线增量主源**：`hkfqkline/get?param=hkXXXXX,day,,,N,qfq`，amount 字段🔴万港元×1e4，深度 640 根/次可按日期段翻页）；美股延盘 | 无 |
| 13 | gfclaw COS 数仓 (广发金工·安宁宁团队) | 国内+港美 | `/data/gfclaw/.gfclaw_cos_config.json`（腾讯云子账号 sutianxing_MUWjwz，只读桶 gfclaw-1255885899） | ✅ 2026-11-15 新接 | 91 表 Parquet 全量 25.8G 落 `/data/gfclaw/local_market_data/`（1990→今月度分区）；服务端每天 18:00/19:40/22:00 三波发布、多 flavor 共用 latest.json 指针互踩→cron 定 23:10；查询走 fmdata `/gfclaw/tables`+`/gfclaw/query`（🔴回测必须 `frozen_only=true`，当月 current 层每日重刷禁入回测终值） | 长效密钥（腾讯云子账号 sutianxing_MUWjwz，失效找苏天醒重发；技术支持=广发金工团队） |
| 13a | 沪深交易所官方 ETF 申赎清单（PCF） | 国内 | 无凭据（公开接口，带浏览器 UA 与 Referer） | ✅（11-27 实取） | 深交所：公告索引 `CATALOGID=sgshqd`（可按简称关键字检索）每页 20 条，文件 `reportdocs.static.szse.cn/files/text/ETFDown/pcf_<代码>_<日期>.xml`，每基金每交易日一份、有历史；上交所：`query.sse.com.cn/etfDownload/downloadETF2Bulletin.do?fundCode=`，只给当日文件、无历史参数 | 长效，无到期 |

**HK 日线换源记录（2026-11-09）**：`tencent_hk_daily`(00700)/`tencent_hk_daily_09988` 增量已从 tushare hk_daily（5次/天配额）迁至 **ifzq 主源 + westock fq=bfq 备源**（`scripts/fetch_hk_daily_incremental.py`）。OHLC/vol/amount 与 tushare 逐字段实测精确吻合；qfq 是活锚会随分红重写历史 → **只追加新完成的交易日棒**（当日棒 16:30 HKT 前不落库）；westock bfq 深度仅 5 年，深历史回填仍用 tushare 配额（recipe .bak.20261109-tushare 保留）。pre_close 为前收盘推算，除净日与官方差除息额（研究可接受）。

**HK 供给归拢（2026-11-09 晚，GVRM 数据层加固）**：四标的（00700/09988/02800/09618）三表（tencent_hk_daily / _09988 / _batch）统一由 `fetch_hk_daily_incremental.py` 供给（原三路并行：ak+tushare兜底 / ak批量 / tushare 直连全废）。cron 归拢 07:10+16:32 两针（16:32 收当日完成棒，fmdata 当晚可用；GVRM sync 15:40 在 HK 收盘前跑，HK 腿 T-1 属结构性）。守门：取回<10 棒或源端落后表内拒写；缺口自愈实测通过（02800 挖 3 天洞自动补齐且与生产值一致）。tushare hk_daily 日常用量=0。ak 路的 `_ak` manual 配方原留作应急，2026-11-28 退役。
| 13 | HK43 remote 执行通道 | 海外 | ssh hk43 + `~/.openclaw/skills/{fred,news}-data` | ✅ | — | 无 |
| 14 | 东吴宏观 Macro Fans MCP | 国内 | `.env SOOCHOW_API_KEY`（Bearer=邮箱） = CC `soochow-macro` | ✅ 11-09 新接 | 🔴429 限速严格（无间隔连打~15次即触发，脚本已内置 1s/call+指数退避）；hist_section top_n≤500；rank_etf_flow limit≤100；原始Excel窗口仅10个交易日 | 邮箱 Key 长效；失效找东吴对口销售 |
| 15 | 华泰智研 MCP | 国内 | `.env HTSC_MCP_URL/HTSC_APP_KEY`（无状态 streamable-http, header HTSC_APP_KEY） | ✅ 11-14 新接 | 限速未知（脚本内置 1s/call+429退避60s×3）；get_quant_factor 区间跨度>~7天=暂无数据（逐月[月末-5天,月末]取月末截面）；query_table_data page_size≤500；单日查询须真实交易日（周末/节假日=暂无数据） | sk_ Key 长效 |

**结论：当前没有任何 token 需要续期或重申请。**

**gfclaw COS 数仓接入记录（2026-11-15）**：广发金工（安宁宁团队）出品的机构级 Parquet 数仓（授权：国寿安保 苏天醒 只读子账号），COS 桶 `gfclaw-1255885899`(ap-guangzhou)。91 表 25.8G 全历史（1990→）落 `/data/gfclaw/local_market_data/`：A股/港股/美股日行情+衍生+估值、财务三表核心+8张附注明细+TTM、**一致预期三表（snap/rolling_daily/盈利预测事件）+评级快照**、**机构持仓明细 eq_institution_holding_detail(1998→)**、**调研 corp_ir_qa/activity/participant(2010→)**、两融、港股通资金流、自由流通权重日表、SW/CITICS L2 行业指数、ETF净值/转债行情/金价的月度分区。接入方式与 ts202 同款"本地 Parquet + fmdata 查询层"：`GET /gfclaw/tables`（字典驱动清单+中文字段含义）、`GET /gfclaw/query`（table/start/end/ticker_id/columns/limit，ticker_id 即 `600519.SH` 风格代码）。recipe `gfclaw_warehouse`（catalog 可搜"机构持仓/调研/一致预期"）。同步：客户端 `/data/gfclaw/scripts/sync_from_cos.py`（上游 skill，etag/sha256 去重增量），cron 23:10 `daily_sync.sh`（flock 防并发+失败飞书告警+字典CSV导出）。🔴三坑：①当月 `current/` 分区整月每日重刷，**回测必须 `frozen_only=true`**（history 分区不可变）；②latest.json 被多 flavor（core/institution/ir/management/consensus）互踩——同 key etag 全一致、任一 flavor 即全量数据，跟着 latest 走即可，churn 上限 ~200MB；③`--start-date 1990-01-01` 属非默认 scope，客户端永不标 release 已同步属预期，监控看 `logs/daily_sync_*.log` 尾部而非 _sync_status.parquet。 **美元指数（2026-11-27 增）**：`macro_data` 表（`/data/gfclaw/local_market_data/macro_data/snapshot/part-current.parquet`，列 `dt / wind_code / value / name`）里 `name=="美元指数"`、`wind_code=="M0000271"`，1990 年起 9,557 行、逐工作日（美股休市的节假日多数也有值）；由 `fetch_dxy_index.py`（cron 23:30）物化成 fmdata `dxy_index`（`overseas/dxy_index.csv`，2020 年起 1,800 行），GVRM 的 DXY 换成读它（台账 X-012，GVRM 仓 `scripts/sync_hk43.sh` 同日切换），不再读 FRED 的欧元兑美元。 **日历表（2026-11-27 增）**：`mkt_ashare_calendar`（`venue_tag=SSE`，1990-12-19..2040-12-31，12,259 个开市日）与 `mkt_hk_calendar`（`venue_tag=HKEX`，1980-01-02..2031-12-31），列 `calendar_day / venue_tag`，只有开市日、表不按日期排序；由 `fetch_trading_calendar.py` 与美股的 exchange_calendars 日历合并成 fmdata `trading_calendar`。 **宏观 / 利率 / 债市 / 黄金 12 个数据集（2026-11-28 增，替代 akshare）**：`~/fmdata/store/scripts/fetch_gfclaw_macro.py` 从 `macro_data`（按 `wind_code` 取 Wind 指标）和 `commodity_gold_spot_quote_daily`（只取 `SHAU.SGE`）物化成 fmdata 的 pmi、credit、macro_tsf、macro_tsf_flow、macro_ip2、macro_retail、macro_fai、macro_usdcny、cgb_yield_curve、bond_composite_index、bond_composite_full_price、gold_sge；夜班按配方刷新，写 store 前有护栏（最后一期变早、或行数不到现有文件的 80％ 就不覆盖）。🔴用的人要知道：①中债综合指数、中债综合全价指数、上海金基准价的日期改正了——原 akshare 版错前一个交易日，原文件 D 日的值等于新表 D 之后第一个交易日那一行；②`cgb_yield_curve` 只剩中债国债收益率曲线（1/2/3/5/7/10/20/30 年，2002 年起），不再有 3月 / 6月 期限和中短票据 AAA、商业银行普通债 AAA 两条曲线；③社融 2017—2018 年是央行 2019 年重述后的口径，总量比东财旧口径大；东财 2022-06 的人民币贷款多算了一倍；④`macro_ip2` 的发布时间列填的是当月 1 日，不是真实发布日期，不能当时点依据；⑤多数数据集的历史比原来长（1990 年代起）。`macro_trade_customs`（海关进出口）没换——月度金额两源逐值相等，但同比列 2021—2022 年最多差 2.7 个百分点，没查清哪边对，仍在 akshare。对账测试 `/data/fmdata/tests/test_fetch_gfclaw_macro.py`（19 项：逐列对原 akshare 文件、命令行、护栏、写出文件不带浮点噪声）。 **利润表和业绩快报两个数据集（2026-11-28 晚增，替代 akshare）**：`~/fmdata/store/scripts/fetch_gfclaw_financial.py` 从 `fdm_income_core`（合并报表，`scope_tag=408001000`；最近 8 个季度末；同一期有更正行取 `post_day` 最晚那行）和 `fdm_profit_express`（2005 年起全量，按公告日期倒序）物化成 fmdata 的 `income_full`（48042 行）和 `performance_express`（28709 行）；只收 6 位数字的交易所代码；两个同比由金额现算；夜班按配方刷新，写 store 前有护栏。🔴用的人要知道：`income_full` 的 `ann_date` 是这条记录自己的公告日，数值是首次公告的值（东财那版带更正 / 重述后的值，44,524 行里 648 行因此不同），不再含新三板公司；`performance_express` 没有所处行业和两个季度环比增长，多一列报告期。🔴数仓里别直接用的列（2026-11-28 对账实测，台账 SZ3-054）：`fdm_profit_express.net_profit_parent_yoy`（整列存的是上年同期绝对额，不是同比）、`fdm_indicator_core.weighted_avg_roe`（75 行坏值，所以业绩报表 `actual_financials` 没换成数仓，仍在东财（11-28 晚起脚本自己套 QG 代理池取，不再调 akshare，台账 SZ3-052））、`bond_convertible_profile.bond_rating_label`（发行时评级，不反映降级，可转债评级因此改读 tushare `cb_basic.newest_rating`）。一致预期的 `ana_consensus_*` 是另一种口径——EPS 和东财相对差 ≤0.1％ 的只有 15％—18％，评级快照不是每天全量——没有拿来替换 `analyst_consensus`。对账报告在 `~/claude-workspace/.checkpoints/akshare-replace-20261128/batch3/`（`recon-fund.md`、`recon-cons.md`）。对账测试 `/data/fmdata/tests/test_fetch_gfclaw_financial.py`（20 项：形状、更正行取最晚、和换源前文件的全量对比、护栏）。

## 一.5、券商数据源速查（2026-11-16 整理，问"哪家券商有什么"先看这张表）

| 券商 | 通道形态 | 规模 | 双层用法（结构化→fmdata / 研究类→agent直连） | 因子库贡献 | 🔴关键限制 | 凭据 |
|------|---------|------|----------------------------------------------|-----------|-----------|------|
| **申万宏源金工** | MCP `sw-goldeneng`（CC user scope） | 53 工具（缠论/形态/相似K线/基金归因/财报深度） | 16 因子月度库已退役（2026-11-17，历史 `factors/sw_factor_value_v1_frozen.parquet`）→ 现行 fmdata `sw_raw/sw_chip/sw_ind_rot_monthend_v2`（sw2 50）；技术分析/归因 → agent 直连 | sw16（DEPRECATED 退役）+ **sw2 50**（筹码7独有+raw39+行业轮动4），catalog 现役主力 | 120行/响应上限；T+7 滞后（可超38天）；get_factor_value 已下线改 get_factor_series；PIT 隔月diff未闭环回测须注明 | `.env SW_MCP_URL/CODE` |
| **东吴证券宏观** | MCP `soochow-macro`（CC） | 88 工具（择时/情绪矩阵/资金流/QDII/研报全文/舆情） | 9 数据集 → fmdata（etf_flow/stock_flow/timing_section 等，cron 19:15+07:40）；研报全文/复盘 → agent 直连 | 无（宏观择时类） | 🔴429 限速严（1s/call）；🔴5d/20d 滚动窗服务端重写禁回测；🔴原始 Excel 仅留10交易日，cron 必须跑 | `.env SOOCHOW_*`（Bearer=邮箱） |
| **华泰智研** | MCP `htsc-research-mcp`（CC） | 15 工具（金工因子/资金流/情绪/研报框架/800+数据表） | 4 金工因子+4宏观recipe → fmdata（2026-11-14 接入）；研究框架/数据表查询 → agent 直连 | **htsc 4**（量价融合 IC0.071 最强/综合价值/综合成长/llm_fadt） | 🔴全系非PIT围栏（FactorStore 默认拒绝），2-3 月隔月 diff 后才可能转正，回测禁用 | `.env HTSC_*`（AppKey+Header） |
| **广发金工** | ⚠️非MCP——COS Parquet 数仓（gfclaw，2026-11-15 接入） | 91 表 26G（1990→） | 全量本地 `/data/gfclaw` + fmdata `/gfclaw/query`；美股K线研究主源+EM备选降级（11-16） | 无（数仓非因子） | 当月 current 层禁回测（frozen_only）；T+1；美股代码 .O 非 .OQ | `/data/gfclaw/.gfclaw_cos_config.json` |
| **东方财富（互联网券商系）** | MCP `mx-ds-mcp`（妙想，CC/Codex/OC/Hermes 全配） | 11 NL 工具（A/US/HK/指数/基金/债券/宏观/筛选/新闻/公告） | ad-hoc/研究/最新价/研报公告 → agent 直连妙想；结构化/回测 → fmdata recipe（不变） | 无 | 🔴NL 接口非确定性+无历史 as-of，**禁用于回测**（铁律） | `.env EM_API_KEY` |

> 易混淆的非券商源（别计入）：腾讯自选股 westock（互联网）、天软 cjpy（数据商）、讯息之桥（第三方知识库）。
> 三家纯券商 MCP 的接入详情各有 memory：sw-mcp-fmdata-integration / soochow-macro-mcp-integration / htsc-mcp-evaluation-20261114；广发=gfclaw-cos-warehouse-integration-20261115。

## 二、按用途路由（什么需求用什么源）

| 需求 | 首选 | 次选 | 禁止 |
|------|------|------|------|
| A股 EOD/财务/因子（回测级） | fmdata recipe（tushare/akshare） | — | 实时源回测 |
| A股盘中实时价/涨跌 | 全市场：fmdata `spot_snapshot`（2026-11-28 起由 westock data_quote 刷新，cron 每 5 分钟、开市日 09:25–15:05 才更新，`/data/spot_snapshot`，成交量单位手、成交额元）；只查几只：**westock_query**（data_quote） | qt.gtimg.cn 直调 | — |
| 一致预期（结构化/回测） | fmdata /research/consensus/batch 或 /ask，显式 mode=pit | 当月未冻结分区不用于回测 | [时间口径](CONSENSUS.md) |
| 一致预期（ad-hoc 前瞻） | fmdata /ask 中文问句，广发滚动优先 | 东财、同花顺年度对照 | [批量与修正](CONSENSUS.md) |
| 美股 EOD/财报/日历 | **研究/回测主源 = gfclaw `eq_us_quote_daily`**（2026-11-16 定：3.3万只全市场、2000-01→、原始价+restated_ratio+除息修正prior_close，AAPL 4日收益率与EM实测差0.4-6.0bp；`/gfclaw/query?table=eq_us_quote_daily&ticker_id=AAPL.O`，🔴代码后缀.O非.OQ；回测frozen_only=true）；**GVRM 监控用 us_equity_kline_em**（美股个股/ETF 日线, 36 标的=GVRM 美股池全覆盖; 🔴口径 2026-11-26 统一（台账 X-007）= 除权除息口径的日收益续链价位, 不是可成交价：历史段=东财 hfq 重定基 / gfclaw 全收益重链, 2026-11-17 起新棒=westock `data_kline` 前复权日收益续接, 每班由 gfclaw 全收益公式复核末尾、差 >2bp 即订正（6 只 ETF 跳过）; 标签 westock_qfq / westock_raw（TSM、ASML 的过渡棒）/ gfclaw_confirmed; cron 06:15/15:25 增量续接, 非全量重拉, 美股交易日 D 的棒次日北京 06:15 取到、07:10 槽进 GVRM 库; 11-17～11-25 曾按不复权价续接、三个除息日记成假跌, 11-26 晚已重做; GVRM 选源上该源质量分 5 压过 cboe 未复权, 历史覆盖不足 80% 的标的留 cboe（现 34 只 / 2 只）；**2026-11-16 起带 gfclaw 备选降级**：cron wrapper v3 在 EM 重跑仍 rc=2 时抓 FAILED_SYMBOLS 交 `fetch_us_equity_kline_fallback.py` 收益重定基补棒（36/36 代码映射实证含 ETF .P 系、全池砍5补5回归中位 2.4bp/p95 77bp、实弹写路径 5.5-6.7bp、护栏：单日30%收益中止+断档>60根拒补+bootstrap拒做+source=gfclaw_fallback 溯源；🔴gfclaw T+1 → 最新一根可能仍缺属预期，次日 EM 恢复即自愈重锚） | FMP（stable）+ AV；CBOE `cboe_historical`（**GVRM 日线统一源, 2026-11-21 起**：42 标的未复权全史 21万行, fmdata recipe `fetch_cboe_historical.py` + cron 06:09/22:33 周二~六; GVRM 直连退役为手动补数 `--source direct`; 🔴21万行超 /data max_rows=20万, 拉全量须 `?full=true`; 假日幻影/坏bar原样保留, 清洗在 GVRM 侧） | fred/sp500 等（T+1） | — |
| 美股期权 IV 曲面（37 标的：到期桶 30/60/90/180/365 天 × \|delta\| 桶 0.25/0.5/0.75 × 认购认沽） | fmdata `cboe_iv_surface`（SZ81 cron 周二~六 06:07，脚本 `~/fmdata/store/scripts/fetch_cboe_iv_surface.py`）。主源 Cboe 延迟期权链；**2026-12-03 起 Cboe 停更的标的自动改用 Nasdaq 公开期权链**（`api.nasdaq.com/api/quote/<代码>/option-chain`，全市场合并报价、有买卖价没有 IV；脚本按「不贴现的看跌看涨平价」定远期、Black-76 利率取 0 反解 IV，行里 `source=nasdaq_option_chain`、`iv_type=nasdaq_mid_iv_bandmean`、`iv30` 为空；和 Cboe 同一天的曲面对账逐格差中位 0.4 个波动率点，台账 SZ3-081） | 标的级日频 IV：`moomoo_iv_history`（HK43 OpenD，只到标的这一层） | Nasdaq 的 greeks 接口（有 delta 没有 IV、只给平值附近十几档）、Yahoo（两机都 429）、FMP（现有套餐不含期权）、moomoo 期权链（账号没有美股期权行情权限） |
| 美债/宏观序列 | FRED（经 HK43） | — | — |
| 国内宏观 / 国债收益率曲线 / 中债指数 / 上海金 / 离岸汇率 | fmdata `pmi`、`credit`、`macro_tsf`、`macro_ip2`、`macro_retail`、`macro_fai`、`macro_usdcny`、`cgb_yield_curve`、`bond_composite_index`、`bond_composite_full_price`、`gold_sge`（广发 gfclaw 数仓物化，2026-11-28 换源，`/data/<名>`） | 广发数仓里的其他 Wind 指标（`macro_data`，照 `fetch_dxy_index.py` 的做法加一个物化） | akshare 裸连 |
| A股利润表 / 业绩快报（最近 8 个季度 / 2005 年起全量） | fmdata `income_full`、`performance_express`（广发 gfclaw 数仓物化，2026-11-28 换源，`/data/<名>`） | 数仓 `fdm_income_core` / `fdm_profit_express` 的其他列（照 `fetch_gfclaw_financial.py` 加一段）；业绩报表 `actual_financials` 还在东财（经 QG 代理池取，脚本自己翻页、不调 akshare；数仓 ROE 有坏行所以没换，台账 SZ3-042、SZ3-052） | 裸连东财 |
| 港股日线 | `tencent_hk_daily` 系列，统一由 `~/fmdata/scripts/fetch_hk_daily_incremental.py` 供给（ifzq 主源 + westock 备源，cron 07:10/16:32） | hk_daily 配额 5/天，只留深历史回填 | HK43 上的三个 ak 备源配方（2026-11-28 退役） |
| 龙虎榜/资金流/板块/产业链 | westock（82 工具） | 东财代理池 | 裸连东财 |
| 金工月频因子 | sw MCP（get_factor_series） | — | get_factor_value（已下线） |
| 华泰金工因子（月频截面） | **htsc.\***（FactorStore cross_section_any, 3因子已物化 2021-01.., 非PIT围栏 allow_nonpit） | sw2.\* | llm_fadt（覆盖34%未接入, 仅 htsc_pending/ 快照） |
| ETF 逐日申赎/份额变化（全量1715只） | **soochow_etf_flow**（Wind口径独有） | GVRM A股ETF申赎线（口径互补对账） | — |
| 行业资金流×两融联动 | soochow_industry_flow（L1+L2带融资净买入） | tushare moneyflow | — |
| 择时信号（顶底/风险度/评分，10口径） | **soochow_timing_section**（本地冻结截面） | — | 🔴服务端仅49日滚动窗+会重写；回测必须用本地冻结副本 |
| QDII 申购状态/额度变化 | **soochow_qdii_status**（365只独有） | — | — |
| 机构申赎情绪（客群×基金类型矩阵） | soochow_sentiment_matrix（JSONL原始） | — | — |
| 解禁/增减持/再融资（含未来日历） | soochow_weekly_reports | tushare share_float | — |
| 宏观择时模型信号（东吴自产） | soochow_macro_model（月度） | — | 模型文件月更自带历史 |
| 游资复盘（涨停梯队/龙虎榜/监管异动） | **soochow_daily_review**（md全文; 🔴仅留10个交易日窗） | — | GVRM晨会看板; cron 19:15+07:40 必跑断即永久丢 |
| 多资产新闻日览（催化/情绪结构） | **soochow_multi_news**（md全文; 仅10日窗） | — | GVRM晨会看板隔夜层 |
| 择时信号池概览（四口径持仓/到期集中） | soochow_signal_pool（md） | — | GVRM晨会看板 |
| 每日买点共振技术筛选 | **sw_tech_screen**(+meta; cron 19:05) | — | 服务端 limit 钳 20; GVRM晨会看板票池块 |
| A股涨跌停/炸板清单(含连板数) | **ashare_limit_list**(tushare limit_list_d; 17:05+07:45) | — | GVRM晨会看板T-0盘面速览;🔴tushare盘后才有当日数据 |
| 核心指数日度速览(涨跌幅+成交额) | **ashare_index_brief**(上证/深成/创业板/深综) | — | 同上;成交额=上证+深综合计 |
| 中证500/1000 全历史指数日线 | **csi500_index_daily / csi1000_index_daily**(tushare index_daily, 积分内; governance 03:15 夜刷; 2026-11-16 建——起因 GVRM 日线监控消费 sw_index_daily(SW MCP 月刷)最长滞后 30 天; tushare vs SW 重叠 5305 天收盘相对差 0.00000000%) | sw_index_daily(深历史+HSI/SPX/IXIC/N225 保留, 月刷) | — |
| 中证红利全收益 / 中证TMT全收益 日线 | **csi_dividend_total_return(H00922.CSI) / csi_tmt_total_return(H00998.CSI)**(tushare index_daily; governance 夜刷，12-01 实测 19:17 CST 落盘; 2026-12-02 建——GVRM 看板「成长与科技：相对表现是否走强？」比值线的两腿；只有 close，open/high/low/volume 为空；12-02 与妙想逐日核对 11-30、12-01 两天收盘一致) | — | 净收益（扣红利税）版没接 |
| 新闻/资讯 | NewsAPI 3 频道 / westock data_news | — | — |
| 天软独有（per-meeting 等小众表） | cjpy MCP | — | 批量导出走 Python API 非 MCP |

## 三、结构性配额陷阱（历史教训，动前必看）

1. **tushare hk_daily 5次/天**——日常增量一律走 `fetch_hk_daily_incremental.py`（ifzq + westock），hk_daily 配额只用于 5 年以上的深历史回填；原来的 ak 批量配方 `tencent_hk_daily_batch_ak` 已于 2026-11-28 退役
2. **东财任何接口必须套 QG 代理池**（两池都有余额；**2026-11-28 晚主备对调**之后，`.env` 里不带 `_2` 的那一对是在役池、带 `_2` 的是备用池，见上表第 2、3 行，台账 SZ3-056。`source: agent` 的脚本 fmdata 不替它套池，得自己调 `_get_qg_proxy`，样板 `fetch_actual_financials.py`）；烧穿症状与自愈见 memory qg-proxy-burn-fix
3. **FMP 只认 /stable**；AlphaVantage 25 次/天省着用（av_us_earnings 一次一个 symbol）
4. **sw MCP 120 行/响应上限**；get_factor_value 已于 2026-11-09 下线
5. **westock 美股延盘**（quote 带 delay 标记）；实时语义禁回测/PIT。**`data_kline` 三个坑（2026-11-26 实测，台账 X-008）**：`fq` 必须显式传（qfq=前复权 / hfq=后复权 / bfq=不复权；省略时上游默认值会变——11-25 前是不复权，11-26 晚是前复权，X-007 就是这样来的）；条数用 `limit`（默认 100），`count` 不生效；前复权深历史不可信（TSM 2007～2016-01 有 1,964 根负价，MU 有平线），别拿它回填历史
6. NewsAPI 免费档 top-headlines 会返拦截页，属正常，走 everything
7. **东吴 soochow 三坑**（2026-11-09 实测）：①429 限速严（连打~15次触发，1s/call+20s×n退避已内置 `fetch_soochow_mcp.py`）；②滚动窗口陷阱——Excel/MCP 里 5d/20d 列与 rank_etf_flow 是当期滚动窗，服务端逐日重写，🔴禁回测拼接（逐券大表入库时已剔除，行业/聚合小表保留仅作参照）；③原始 Excel 只留 10 个交易日、择时历史库只留 49 个交易日，**错过即永久失忆**，日度 cron（19:15）+ 空日期标记自愈；④hist_section 指定 fields 后响应只含所列字段（code/name 必须显式列入，否则行全被丢）

## 四、本次盘点排除项（非凭据问题）

- sw 筹码因子 8/9/10 月 NaN = 服务端未发布（上游滞后，静默自愈 cron d91c0b7d 盯着）
- research_export/* 一批 10-25 前的 CSV = 一次性研究导出，非活跃管道
- 135 个数据集 11-05 后有更新，cron 管道整体健康
