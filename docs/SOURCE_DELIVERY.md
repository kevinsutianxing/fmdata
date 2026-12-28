# FMData 数据交付

## 行情与特色数据取数

- 最新指数用 GET /market/index-daily?index=N225&limit=20。中证500和1000复用已有 Tushare 表，恒生指数复用 index_global_monitor_em，标普500、纳斯达克综合、日经225优先用 Tushare Pro。选择截止日内最新的完整候选，日期和覆盖相同时优先主源。单次不拼表。最近十个重叠收盘价超差返回 409。核对每行 source、latest、expected、stale、missing_sessions、invalid_range_dates。异常高低价返回空值，原始数据保留。日本使用 XTKS 交易日历。
- 最新期货用 GET /market/futures-daily?code=AU.SHF&limit=20。主力连续价格，按日批量取 16 个品种。30年期国债用 TL0.CFX。pct_chg 为相对昨结算价的百分数。历史超出 Pro 缓存时会含申万原有历史，逐行返回 source 和 contract，sources 列出本次来源。严禁把主力连续当成可交易的单一合约。
- 上述接口支持 start_date、end_date、limit（1 至 20000，默认最新一行）、source=sw。期货另支持 source=tushare。检查日期和 truncated。原 /data/sw_index_daily 和 /data/sw_futures_daily 为申万原档，不承诺最新。通用行情的异源记录不写入原档。
- GET /market/macro-snapshot 返回本地计算的 SHIBOR 隔夜和四个主力商品变化，支持 as_of。单位为基点或小数收益，按序列各自的实际观测取 5、20、60 期。老版申万宏观快照保留，手工 --vendor-macro 可复核。
- 上海时间 07:37、19:37 检查最新收盘日，齐备不请求，申万仅补主源未齐的品种。21:45 限量续补原档，每班 2 个窗口，申万行情预算只管本机已接入的请求。申万情绪 20:30 回看10个自然日，周日查本地缺口，按需补缺日。仅空库或显式 --full 拉全史。已冻结值保留。
- 华泰 08:27 复用近期窗口，发现时间断层、结构不一致就保留旧值并报警。历史重建须单独审核。未达准入条件的 LLM-FADT 超过30日未推进时周三探测，正式因子仍逐月查缺。
- 财金派按月末日期、代码和因子集合保存完整批次。限额、授权、网络或未知系统错误停止拆批。月度合并断点只归档已完成的月份。Tushare 月中和月末使用本地交易日历，覆盖不全才查上游。cache/vendor-usage.sqlite 按日、来源和接口记录本次接入的作业请求，无请求参数或响应。此计数不包括外部程序或 SDK 内部重试。

## 首次初始化 Pro 行情缓存

设置 FMDATA_DIR 指向仓库根目录，准备交易日历、申万指数和期货原档，配置 TUSHARE_TOKEN。收盘数据齐备后，从仓库根目录手动运行 `python3 scripts/bootstrap_pro_markets.py`。首次最多请求 3 个海外指数和 16 个期货品种，每个品种至少对照 200 个共同交易日。指数从 2015 年 9 月 28 日起，期货保留最近 252 个交易日。各表独立校验并原子发布，跳过已有文件。仅用于初始化，日常任务运行 `python3 scripts/sw_mkt_refresh.py`。上述时刻为部署示例，安装代码不会自动修改系统定时任务。财金派任务另需本地安装 cjpy。
