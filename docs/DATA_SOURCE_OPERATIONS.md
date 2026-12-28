# fmdata 数据源运营手册（2026-11-16 立）

> 机制文档：**怎么更新、怎么查询、因子库怎么运转、怎么监控**。
> 数据源清单/凭据/配额/坑 → `~/claude-workspace/docs/data-sources-inventory.md`（单一真值源，含券商速查表）。
> Agent 取数入门 → `docs/AGENT_GUIDE.md`。

## 一、更新机制矩阵（谁在什么时候更新什么）

| 通道 | 覆盖 | 节奏 | 监控 |
|------|------|------|------|
| **治理 Phase 3**（`~/claude-workspace/scripts/fmdata-governance.py --merge`，cc-connect cron 03:15/19:15） | 全部 update_freq=daily/weekly/monthly 的 recipe（tushare/akshare/FMP/AV/FRED 等，~90 日更源） | daily 每夜 / weekly 周末 / monthly 月初1-3日 | 失败单次重试→WARN；日更源由 Phase 4b 兜底 |
| **专属 cron 脚本**（治理故意跳过，见 EXTERNALLY_REFRESHED_BY_CRON） | soochow 9数据集(19:15/07:40/13:40)、HK日线(07:10/16:32)、美股K线EM(06:15/15:25+gfclaw备选)、SW因子快照(09:07自愈+月度4日)、cn看板包(19:35/07:50)、ts202/cons7/sw2月度物化 | 各自 cron | 各脚本自带告警；soochow 族+gfclaw 由 Phase 4b 心跳监测 |
| **COS 同步**（`/data/gfclaw/scripts/daily_sync.sh`，cron 23:10） | gfclaw 91表数仓（etag增量+字典双导出+心跳） | 每日，服务端 18:00/19:40/22:00 三波发完再收 | `.last_success` 心跳 >36h 告警；失败飞书 |
| **on-demand POST /fetch/{name}** | 全部 recipe | agent 按需 | 413/超时返回结构化错误 |
| **静态登记**（source:static / _auto_fetch:false） | 一次性物化的小表 | 不自动 | 无（内容不变） |

**🔴真值关系（排障勿误诊, 2026-11-16 立）**：`store/recipes/*.yaml` 是 fetch 命令的**唯一执行真值**（`load_recipe` 每请求读盘, 重启零回退）；`registry.json` 里 `datasets[].recipe` 只是**展示副本**（/recipes 列表用, server.py:325 只读不执行）——直接改 YAML 后副本会陈旧, 属展示滞后非回退风险, 同步方式见 registry.py:234 语义（`ds['recipe']=load_recipe(n)` 后 save_registry）。
**红线**：recipe 注册走 `POST /recipes`（name/source/fetch 必填，agent/remote 源须 X-API-Key 且脚本在 `AGENT_SCRIPT_ALLOWLIST`）；新增日更源必须同步登记 inventory + 可见 SCRIPT_FED_HEARTBEATS（若脚本喂）。

## 二、查询机制矩阵（什么需求走什么路）

| 需求 | 路径 |
|------|------|
| 发现数据 | `GET /catalog`（分类/描述/获取方式）→ `GET /search?q=`（中英文模糊）→ 别直接看 /status |
| 普通 CSV 数据集 | `GET /data/{name}?limit=N`（200k行/10M cell 硬顶） |
| 个股/行业/宏观便捷路由 | `GET /market/stock-daily?code=` `/market/sw-pe` `/macro/cpi` 等 |
| **gfclaw 数仓（91表 Parquet）** | `GET /gfclaw/tables`（清单+中文字段）→ `GET /gfclaw/query?table=&start=&end=&ticker_id=&columns=&limit=&frozen_only=`；🔴回测必须 `frozen_only=true`（当月 current 层整月重刷）；大表必带 start/end 或 ticker_id |
| 单因子 HTTP | `POST /fetch/factor_query`，请求体 `{"params":{"factor_id":"sw2.BP","trade_date":"20261030"}}`。在 24 小时内用同一鉴权 GET 返回的 `result_url`，并发查询各自取结果。 |
| 单因子 Python | `FactorStore().cross_section_any("ts.MACD","2026-11-M15",allow_nonpit=False)`。严格模式会拒绝明确标出的高风险源，通过后仍须核实信号可用日。 |
| HK43 agent | `ssh sz81 "curl -s http://127.0.0.1:1934/..."`（唯一通道，禁直连） |
| 证券代码校验 | `GET /validate?codes=600519`（硬门，未验证不取数） |

## 三、统一因子库（2026-12-28 修订）

查 `GET /data/factor_catalog` 的有效起始期、股票范围和风险说明。月末用 YYYYMM，月中用 YYYY-MM-M15，指定交易日用 YYYYMMDD。不要把月中请求改成当月末，也不要用上月填洞。结果中的 `observation.version` 是本次 CSV 的摘要，复现时还应保存输入参数和 CSV。行数包含空值行，`valid_rows` 才是有效数。

| 入口 | 研究口径 |
| --- | --- |
| ts.*、cjpy.* | 默认读取本机冻结值。ts_live.* 与 cjpy_live.* 只用于显式核查历史日频上游，可能事后修订。CJPY 实时请求还要传单只 ts_code。 |
| sw2.* | 申万 V2。原始与筹码月中为中证 1800 历史成分并集，月末为全 A。中性化仅月末。筹码缺值不能填零。sw.* 退役，禁止混接。 |
| cons.* | 月度面板按列看有效期，周快照按实际日期匹配。评级修订从 2026-06 才有有效值。 |
| pit.* | 指数退出日计入当日。扣非 SUE 的 observation.review 中 full 表示整期待核，outside_1800 表示成分外待核。严格回测排除待核截面。 |
| pit_v8.* | 月末后才成批生成，月中和月末日期仅是观测日。缺少实际可用时间时禁用同日交易。 |
| rce_asof.* | 新研究优先选用。采用历史 ST、首个可见版本和各依赖最晚披露日，折旧使用当期已知数据，三项同时有效才输出复合值。复合值起于 2024-03。未经原始版本存档认证。 |
| rce.* | 保留旧研究复现。使用当前 ST 名单及向前补值，存在前视风险，不得和修订序列拼接。 |

每日 11:15 的因子库复核检查清单、近期截面和申万新股覆盖，并对比 Tushare 返回的历史样本。只记录修订差异，不自动改写冻结历史。

## 四、监控体系（2026-11-15/16 建）

- **Phase 4b 日更审计**（随治理两针）：81 日更源，交易日感知 mtime 门槛（周末/节假日/周一凌晨自动免疫），幂等 fetcher 族（soochow）与脚本源（gfclaw）走生产者心跳；stale 列名单+飞书
- **Phase 4c 因子库日检**：catalog≥410 基线 / 按源抽查 FactorStore / 检查高风险源的读取限制/ R26 黄金锚包在场 / factor_query 通路
- **晨检 cron ba086d50**（09:37，LLM 兜底）：复盘 4b/4c+gfclaw 心跳→修复→全绿静默；周一加因子库知识回忆（文档 vs 实际真查）
- 手动巡检：`python3 ~/claude-workspace/scripts/fmdata-governance.py --audit-only`

## 五、2026-11-16 历史记录（旧接口，以第三节为准）

1. **factor_query sw 路由日历月末坑**：本地 sw 快照锚日历月末（如 2026-10-31 周六），按"最后交易日 10-30"查返 0 行（一年 ~1/5 月份踩空）→ 精确日匹配空则月粒度回退（sw 本就是月度快照，语义正确）
2. **ts 路由多代码坑**：tushare factor_value 拒绝逗号多代码整单返空 → facade 拆分逐查合并（600519.SH,000001.SZ 实测 2 行）
3. 同日早前（见 git log）：gfclaw 接入、美股K线备选降级、registry 指针烂修复（daily_basic/etf_monthly_close）、csi_cb_index_daily 死 recipe 禁用

## 六、2026-11-17 RCE 六因子接入（天风金工残余现金收益复现 → 统一因子库）

1. **历史版本 rce.（仅供复现）**：`store/factors/rce/{y_gce,s_spread,ds,d_rank,u_sugce,composite}.parquet`，长表 ym(int YYYYMM)/ts_code/value，106 个月 201712→202609（月末 formation 截面，用于下月收益）。源=天风金工 RCE 框架复现（历史口径），与 cjpy/htsc 的服务端实时计算不同 → 不设 `_nonpit_guard`。
2. **存储口径**：五子因子存 raw 水平（回测端去极值+标准化+中信一级+lnMV 中性化）；`composite` 存终值=mean(y_gce,d_rank,u_sugce 三腿中性化残差)+z。manifest.json 含 pit_status/source/convention；coverage.csv 每月覆盖。
3. **代码改动（各留 .bak.rce-20261117）**：`fmdata/factor_store.py`（+`_RCE_DIR`/`_rce_series`，cross_section_by_id / factor_history_by_id / cross_section_any 加 rce. 分发）；`store/scripts/build_factor_catalog.py`（rce6 源段，catalog 419→425）；`store/scripts/factor_query.py`（facade 加 rce 路由，trade_date 月粒度匹配，输出 trade_date=YYYYMM）。
4. **验证**：cross_section_any 106/106 月可取；POST /fetch/factor_query(X-API-Key)→GET /data/factor_query 4399 行与 FactorStore 值一致；走库回测（integration/05）composite 超额 9.02%/ICIR 0.76/9 年正超额，与原复现逐月 bit 级一致。
5. **已知限制（继承自复现基线）**：gfclaw 证券 id 迁移致 2019 前多数股票报表挂内部 id（A 前缀，行情 join 自动剔除）→ 2018 早期覆盖 ~61%（2026-09 达 92%）；U 因子含 Q4 单季 FY 公告前近似；ST 剔除用当前名单全期。

## 七、2026-11-26 全 A 双套滚动风险协方差底座登记（`risk_all_a`）

1. **存储路径（SZ81 + Google Drive + GCS 三端持久化）**：
   - SZ81 主目录：`/data/fmdata/store/risk_all_a/`（`1,009 MB`，`2018-07-02..2026-11-24` 共 `2,038` 个交易日 + `202` 个双周/月末切片，含 `9,592,582` 条个股-交易日低秩载荷）。
   - Drive 镜像：`gdrive:fmdata-parquet-mirror/store/risk_all_a/`。
2. **两套并行模型**：
   - `factorlab34`：`[sz, beta_z, vol60_z] + 31 申万一级行业`（`ind_id int8` 编码，保留原始 `beta_raw` 供 `|Δβ|<=0.12`），`120d` / 半衰期 `42d` EWMA + 等权岭回归（`λ=5.0`）+ `LedoitWolf × 252` + 残差收缩方差，无缝兼容 `csi300_enhancer` / V8。
   - `barra_cne5`：`[sz, nlsz, beta_z, vol60_z, liq_z, mom_z, rev1m_z, val_z, gro_z] + 31 申万一级行业`，样本 `in_est_sample` 剔除停牌/ST/上市不足 60 日/窗口不足 40 日股票，按 `√free_mv`（P1–P99 截尾）WLS 回归 + 残差 Top-4 PCA 隐含因子；全量在市股票以行业中位数兜底覆盖。
3. **统一读取与增量续算**：
   - Python 统一入口：`from fmdata.risk_store import AllARiskStore, compute_ex_ante_te`（传 `prefer_biweekly=True` 可秒读 `biweekly_monthend/` 切片）。
   - HTTP 元信息登记：`GET /catalog` / `GET /search?q=risk_all_a` / `GET /data/risk_all_a_stats`（仅暴露 `meta_daily_stats` 轻量统计表）。
   - 本地增量追加：`python3 /data/fmdata/store/risk_all_a/scripts/build_all_a_risk_models.py --data-root /data/fmdata --out-dir /data/fmdata/store/risk_all_a --start-date YYYYMMDD --incremental`。
