# fmdata Agent 使用指南

> 给所有 agent（CC / OC / Hermes / Codex / DeerFlow）的数据获取操作手册。
> 服务地址：SZ81 `http://127.0.0.1:1934`。HK43 走 SSH：`ssh sz81 "curl -s http://127.0.0.1:1934/..."`。

## 结构化查询速查

| 研究需求 | 推荐 GET 请求 | 结果验收 |
| --- | --- | --- |
| 最新沪深300权重 | `/market/index-weights?index=000300` | 检查 trade_date、300 个不同证券、权重合计约 100。中证500 用 000905，中证1000 用 000852 |
| 指定成分日期的权重快照 | `/market/index-weights?index=000300&as_of=20260630` | 返回不晚于截止日的最新整期。成分日期不能证明当日已发布，不可直接用作 PIT 证据 |
| 宁德时代半年报 | `/research/actuals/300750?period=20260630&fields=revenue,total_revenue,n_income_attr_p,basic_eps` | 区分营业收入 revenue 和营业总收入 total_revenue。核对 period、basis、missing_fields，采用 recommended_value |
| 滚动一致预期 | `/research/consensus/300750` | 检查 fttm.as_of、fallback_days、来源和缺项。最新可用日可能早于请求日 |
| 最近 N 根日线及成交量 | `/market/stock-daily?code=300750&days=200` | days 为正整数，先筛日期再取最近 N 根，最后按 order 排序。上市不足 N 根返回实际条数，省略 days 保持原查询范围。vol 单位手，amount 单位千元 |
| 不复权日线 | `/market/stock-daily?code=300750&start_date=20260105&end_date=20260630&source=tushare&adjust=none` | 切换 source=akshare 仍为不复权。显式指定 akshare 可选 qfq、hfq。成交量 vol 单位为手，成交额 amount 单位为千元 |
| 市场情绪和择时 | `/data/sw_market_sentiment`、`/data/sw_sentiment_timing_daily`、`/data/sw_sentiment_timing_weekly` | 市场时间序列按 trade_date 和列名读取，避免当成个股截面 |

`/search` 提供候选接口，调用前填入证券代码和日期。遇到无法唯一确定的指标、年份或口径，请先澄清。`/ask` 用于一致预期。原始表的 limit 从文件开头截行，tail 从结尾截行，均不保证是最新完整截面。原始财报快照按 REPORTDATE 筛选，NOTICE_DATE 来自上游更新日期，不能证明首次披露时间。多序列表的最新日期只代表其中最晚的一条，逐序列检查后再使用。

日线请求失败时保留原请求的复权口径、证券、日期和排序。禁止将未复权收益率用于替代复权收益率。遇到 422 请核实字段，遇到 502 或 503 请记录来源和未通过的校验。

## 结构化取数约定（2026-12-23）

先确认证券、报告期、查询截止日和用途。明确指标时直接调用相应接口，核对返回的代码、期间、来源、单位、推荐值和可用性。问句中的实际值、快报、机构观点和预测需拆开取数。服务返回 422 时修正参数，禁止绕开时间限制或用其他口径冒充。

- 财报实绩用 `GET /research/actuals/300750.SZ?period=2026-09-30&fields=basic_eps,diluted_eps,q_eps,n_income_attr_p,total_liab,fcff`。示例日期按需替换，`period` 为期末，`as_of` 为查询截止日。省略 period 时锁定同一最新报告期，默认回看截止日前五年。用 `metrics.<字段>.recommended_value`，核对 available_date、basis、unit、missing_reason。basic_eps 与 diluted_eps 为年初至期末，q_eps 为单季，fcff 是企业自由现金流。空值保持为空。observed_value 只供核查。
- 年度预测用 `GET /research/consensus/{code}?mode=screening` 或批量 `/research/consensus/batch?codes=...&mode=screening`。按 year 选年度，读 `annual[].recommended.eps.value`，利润与收入分别取 recommended 下的 net_profit_cny.value 和 revenue_cny.value。EPS 审核见 `eps_review.screening_eps`。核对 status、source、as_of、source_count 和 missing_reason。筛选禁止用主源、旧版 EPS预测或 0 填空。single 仅单源。仅需多源确认时剔除 single 和 partial。滚动未来十二个月单独读 `fttm` 或 `series`，不可用年度数替代。
- 日常研究默认 research。个股综合接口的 consensus 与专用入口同模式同口径。筛选或回测通过个股综合接口必须指定 `sections=consensus`。回测显式传 `mode=pit`，仅供核查冻结分区与当时可见性。只有取得独立的历史入库和修订证据，才能将 `usable_for_backtest=false` 的结果用于回测。严禁自动降级。
- 收盘价用个股 price_volume.close_check.recommended_value，估值取 valuation.recommended，核对观察日期、conflicts 与 window_rows。LPR 取 `/macro/lpr`。搜索时排除 historical_only。广发原表查询显式列出 columns，核对 rows_truncated 和 columns_truncated，冻结查询排除快照和未定期分区。

### A股一致预期

用户可直接问「从 fmdata 查宁德时代和比亚迪近一个月的滚动一致预期」。首选 `GET /ask`，把原问作为 q 编码传入。返回 answer、resolved_codes 和 results。可用内网查询页 `/ask`。详见[中文查询、批量、修正与回测](CONSENSUS.md)。

日常和指定昨天默认读本月。**回测需显式 mode=pit**，不可静默切换。年度看 annual，滚动看 fttm 和 series，同年 EPS 看 revisions，固定期末权重估算看 rolling_revisions.adjusted_pct。注意时间、来源和缺口。旧单源表只供交叉核对。

## 0. 铁律

1. **需要金融数据先查 fmdata**。不要 `import akshare/tushare` 裸连（必被封 IP）。
2. **先发现，再取数**。用 `/catalog` 或 `/search` 定位数据，原始表只用于核对，常用指标优先采用上述结构化入口。
3. **缺数据先注册 recipe**，不要绕过 fmdata 自己拉（见 §5）。
4. **涉及股票代码先 `/validate`**（见 §4），避免代码记混（603377≠宏和科技，是 ST东时）。

---

## 1. 发现数据（最重要）

`/status` 返回 13893 条，其中 13418 是个股代码副本（基金净值按 code 拆），噪音大。**别直接看 `/status`**，用下面两个端点：

### `GET /catalog` — 数据目录

精选 ~130 个有意义数据集（按类别分组，噪音默认隐藏）。每条带描述 + 获取方式。

```bash
curl -s http://127.0.0.1:1934/catalog                     # 全量目录（~130 个）
curl -s "http://127.0.0.1:1934/catalog?category=macro"    # 按类别筛
curl -s "http://127.0.0.1:1934/catalog?q=consensus"       # 子串过滤
curl -s "http://127.0.0.1:1934/catalog?include=dated"     # 展开日期快照（默认隐藏）
```

每条返回：
```json
{
  "name": "analyst_consensus",
  "description": "A股分析师一致预期：当年/未来3年EPS预测、机构评级数量...",
  "category": "fundamentals",
  "rows": 2764,
  "has_recipe": true,
  "update_freq": "weekly",
  "fetch_method": "recipe (auto-refresh)",
  "endpoint": "/data/analyst_consensus"
}
```

`fetch_method` 三种值，告诉你怎么拿数据：
- `recipe (auto-refresh)` — cron 自动刷新，直接打 endpoint 取最新
- `on-demand POST /fetch/{name}` — 按需触发抓取（见 §3）
- `static file` — 没 recipe，数据是手工脚本生成的，不能通过 API 刷新

类别速查：
| category | 内容 | 典型数据集 |
|----------|------|-----------|
| `macro` | 宏观经济（CPI/PPI/PMI/利率/货币） | cpi, ppi, pmi, shibor, lpr, money_supply |
| `market` | 市场行情（个股/指数/行业/资金流） | daily_basic, sw_daily_v2, north_money |
| `fundamentals` | 基本面（财报/一致预期/评级） | analyst_consensus, actual_financials |
| `reference` | 参考数据（股票列表/行业/日历） | stock_list, trade_calendar, sw_industry_list |
| `overseas` | 海外（VIX/原油/美债/新闻） | vix, crude_oil_wti, us_10y_treasury, news_* |
| `factors` | 因子矩阵（行业轮动） | factor_matrix_unified, factor_matrix_v13 |

### `GET /search?q=X` — 模糊搜索

不知道数据集叫啥时用。中英文都行，ranked 返回 top 30。URL 里的中文必须编码（`-G --data-urlencode`），直接拼进请求行会回 `Invalid HTTP request received.`、HTTP 400。

```bash
curl -s -G --data-urlencode "q=一致预期" http://127.0.0.1:1934/search     # → /ask?q=原始问题
curl -s -G --data-urlencode "q=限售解禁" http://127.0.0.1:1934/search     # → restricted_release
curl -s -G --data-urlencode "q=龙虎榜" http://127.0.0.1:1934/search       # → lhb_daily
curl -s -G --data-urlencode "q=美元指数" http://127.0.0.1:1934/search     # → usd_index
curl -s -G --data-urlencode "q=treasury" http://127.0.0.1:1934/search     # → us_10y_treasury, cgb_yield_*
```

返回每个匹配的 `name / description / endpoint / fetch_method / score`。

> 搜索支持部分精确别名，例如「沪深300权重」。其余按子串检索，未命中时查询目录和广发字段字典。

---

## 2. 取数据

拿到数据集名后，用 `/data/{name}` 或专用语义端点取。

### 通用端点（所有数据集都通）

```bash
curl -s http://127.0.0.1:1934/data/cpi                          # 通用取数
curl -s http://127.0.0.1:1934/research/consensus/600519.SH    # 单股多源一致预期
curl -s http://127.0.0.1:1934/data/sw_daily_v2                  # 申万行业日线
```

### 语义端点（更直观，参数化）

```bash
curl -s "http://127.0.0.1:1934/market/stock-daily?code=002594"        # 个股日线（没有会自动从 tushare 拉）
curl -s "http://127.0.0.1:1934/market/stock-daily?code=002594&start_date=20260101&end_date=20260630"
curl -s http://127.0.0.1:1934/market/daily-matrix                    # 日线矩阵
curl -s http://127.0.0.1:1934/market/sw-close                        # 申万行业收盘
curl -s "http://127.0.0.1:1934/market/fundamentals?period=20260331"  # 季度财报
curl -s http://127.0.0.1:1934/macro/cpi                              # 宏观（= /data/cpi 的别名）
curl -s http://127.0.0.1:1934/reference/stocks                       # 全 A 股票列表
curl -s "http://127.0.0.1:1934/reference/stocks?industry=银行"       # 按行业筛
curl -s http://127.0.0.1:1934/reference/last-trade-day               # 最近交易日
curl -s "http://127.0.0.1:1934/reference/calendar?date=20260702"     # 某日是否交易日
```

### Python API（仅 SZ81，HK43 无 fmdata 包）

```python
import fmdata
stocks = fmdata.stock_list()              # 全 A 股
sw = fmdata.sw_industry_close()           # 申万行业收盘
fina = fmdata.stock_fina("20260331")      # 季度财报
cpi = fmdata.macro("cpi")                 # 宏观
ltd = fmdata.last_trade_day()             # 最近交易日
```

完整函数列表见 `fmdata/__init__.py`。

---

## 3. 增量获取 / 按需刷新

数据集 stale（过期）或没数据时，按需触发抓取：

```bash
# 刷新单个数据集（按 recipe 定义抓取，支持增量）
curl -s -X POST http://127.0.0.1:1934/fetch/cpi \
  -H "X-API-Key: $FMDATA_ADMIN_KEY"

# 刷新所有 stale 数据集（有 recipe 但数据旧的）
curl -s -X POST "http://127.0.0.1:1934/fetch/stale?max_age_hours=24" \
  -H "X-API-Key: $FMDATA_ADMIN_KEY"
```

`FMDATA_ADMIN_KEY` 在 `~/fmdata/.env`（SZ81）或通过 SSH（HK43）。普通取数（`/data/*`）**不需要** key，只有 POST /fetch 需要。

recipe 的增量行为在 recipe YAML 的 `fetch.incremental` 字段定义（true = 只拉新增，false = 全量重拉）。

---

## 4. 股票代码校验（硬门）

涉及股票/行业/指数代码时，**先 validate**，避免代码记混产出错误报告。

```bash
curl -s "http://127.0.0.1:1934/validate?codes=600519"             # 单个
curl -s "http://127.0.0.1:1934/validate?codes=000001.SZ,600519.SH" # 多个
curl -s "http://127.0.0.1:1934/validate?name=比亚迪"              # 反查（名称→代码）

# 数据端点自动校验（推荐）
curl -s "http://127.0.0.1:1934/market/stock-daily?code=002594&validate_first=true"
```

返回 `{"valid": true/false, "results": [...], "warnings": [...]}`。已知易错代码：
- `603377` → ST东时（不是宏和科技）
- `688217` → 睿昂基因（不是铜冠铜箔）
- `688033` → *ST天宜（不是天承科技）

> 注意：`/validate` 对无效代码返 **422**（携带 `{valid:false}` 结构化响应，不是请求格式错）。消费端应读 body 而非当异常抛。

---

## 5. 缺数据 → 注册 recipe

fmdata 没你要的数据时，**注册 recipe 而不是绕过**（注册后自动抓取 + 进 registry + 所有 agent 可用）。

```bash
# 查注册指南（完整 schema + 示例）
curl -s http://127.0.0.1:1934/how-to-add

# 注册新数据集（POST 后自动触发首次抓取）
curl -s -X POST http://127.0.0.1:1934/recipes \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $FMDATA_ADMIN_KEY" \
  -d '{
    "name": "my_new_dataset",
    "category": "market",
    "description": "数据集说明",
    "source": "tushare",
    "update_freq": "daily",
    "fetch": {"func": "daily", "params": {"ts_code": "300750.SZ"}}
  }'

# 之后取数
curl -s http://127.0.0.1:1934/data/my_new_dataset
```

支持的 source：`tushare` / `akshare`（自动套 QG 代理池）/ `agent`（本地脚本）/ `remote`（SSH 到 HK43 取 FRED 等）。

---

## 6. Research Snapshot API（研究可复现性，进阶）

跑回测、写研报、需要**可复现数据快照**（带 content hash + manifest）时用。日常取数**不要**用这个，用 `/data/*` 就够。

```bash
# 健康检查（无需 auth）
curl -s http://127.0.0.1:1934/research/health

# 创建不可变快照（带 manifest + hash，状态 = PENDING，等外部 gate 验证）
curl -s -X POST http://127.0.0.1:1934/research/snapshots \
  -H "X-Research-Key: $FMDATA_RESEARCH_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "dataset": "analyst_consensus",
    "as_of": "2026-07-02",
    "parameters": {},
    "fields": [],
    "expected_semantics": {}
  }'

# 取快照 manifest / data / raw
curl -s -H "X-Research-Key: $KEY" http://127.0.0.1:1934/research/snapshots/{id}/manifest
curl -s -H "X-Research-Key: $KEY" http://127.0.0.1:1934/research/snapshots/{id}/data
```

**核心理念**：fmdata 永不把自己的输出标记为 VALIDATED。snapshot 创建后状态 = PENDING，由**外部研究 gate** 决定是否通过。这是 Maker≠Checker 在数据层的落地。

`FMDATA_RESEARCH_KEY` 或 `FMDATA_ADMIN_KEY` 都能认证 research 端点。详见 `docs/RESEARCH_SNAPSHOT_API.md`。

---

## 7. HK43 agent 访问

HK43 没有本地 fmdata，**必须走 SSH**：

```bash
# HK43 上的 codex/hermes/oc agent
ssh sz81 "curl -s http://127.0.0.1:1934/catalog"
ssh sz81 "curl -s -G --data-urlencode 'q=一致预期' http://127.0.0.1:1934/search"
ssh sz81 "curl -s 'http://127.0.0.1:1934/research/consensus/600519.SH'"
```

HK43 **不能** `import fmdata`（包不在 HK43）。

海外数据（VIX/原油/美债/FRED）由 HK43 反向提供给 SZ81 fmdata（recipe `host: hk43`），但消费方仍从 SZ81 fmdata 取。

---

## 8. 常见任务速查

| 我想... | 怎么做 |
|--------|--------|
| 看 fmdata 有什么数据 | `/catalog` |
| 搜「分析师预期」相关 | `/search`（关键词用 `curl -G --data-urlencode "q=关键词"` 传；中文直接拼进 URL 会回 400） |
| 取茅台日线 | `/market/stock-daily?code=600519` |
| 校验代码 002594 是不是比亚迪 | `/validate?codes=002594` |
| 取申万行业 PE 历史 | `/search`（关键词 行业PE）→ `/market/sw-pe` |
| 刷新过期的一致预期 | `POST /fetch/analyst_consensus` |
| 知道某日是不是交易日 | `/reference/calendar?date=20261001` |
| 注册 fmdata 没有的新数据 | `POST /recipes`（见 §5） |
| 给回测留可复现数据快照 | `POST /research/snapshots`（见 §6） |

---

## 9. 排障

| 症状 | 原因 / 处理 |
|------|------------|
| 连不上 1934 | `systemctl --user status fmdata`（SZ81）；HK43 检查 SSH 通不通 |
| `/data/X` 返 404 | `/catalog` 确认名字；可能数据集没建（`POST /recipes`）或文件没生成（`POST /fetch/X`） |
| `/validate` 返 422 | 不是 bug，是代码无效（读 body 的 `valid:false`） |
| akshare 类 recipe 抓取失败 | 代理池问题，看 `~/fmdata/.env` 的 `QG_PROXY_AUTHKEY` / `QG_PROXY_AUTHKEY_2` |
| 海外数据陈旧 | recipe 走 HK43，查 HK43 的 fred_cli.py + SSH 连通 |

---

*本指南随 fmdata 仓库版本化（`docs/AGENT_GUIDE.md`）。有改进提 PR 到 `kevinsutianxing/fmdata`。*

## 核实数据可用性和观察日期

先通过 /catalog 或 /search 取得数据集的 endpoint，按该端点的参数取一小段记录。普通 CSV 可用 /data/{name}?limit=1。stock_fina 走 /market/fundamentals。不要依据旧的注册表或单独一个行数断言没有数据。/status 和 /catalog 用相同的文件解析。rows_status 为 pending 或 unverified 时，rows 可以为空，仍可直接查询。file_updated_at 表示写入时间，最新观察日请用日期列核对。

/health/data 分别检查交付时间和数据日期。月度宏观量、季报按观察周期判断，事件数据列出最近一次事件日期。source_checks 给出最近一次上游对照的时间和日期，aligned 只说明两侧同步。上游数据本身仍可能过时，引用时写明观察日期。日历和成分调整日期不能当作最新行情日期。

查询最新 LPR 请用 /macro/lpr。该接口在最近十二期一致时，使用 macro_lpr 补充 shibor_lpr 尚未发布的后续观察日，并返回来源和 supplemented_dates。原始两条 /data 接口保持各自口径。禁止用期货替代 WTI 现货，或沿用旧 QDII 状态充当今日状态。
因子查询遇到无穷值会保留证券和日期，将数值置空。策略使用前继续检查覆盖率。PIT 按可得日去重，revision_safe 为 false 时不能假定历史未修订。

在用数据集的 last_updated 取实际文件日期，registry_last_updated 仅用于排查原注册表记录。latest_observation 是有明确口径的数据集的最大观察日期，缺失时请按具体日期字段检查，不代表空表。指数权重按成分日期，PIT 财务数据按可得日，FMP 美股财报按申报日。查询 LPR 时先看 primary_through 和 supplemented_dates 区分两个来源。
