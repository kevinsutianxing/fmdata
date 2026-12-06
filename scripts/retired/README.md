# 已退役脚本

移进来的脚本不再被任何配方或排班调用。要恢复就移回原处。

| 文件 | 退役日期 | 原来做什么 | 现在用什么 |
|---|---|---|---|
| refresh_sw_data.py、refresh_sw_pe_pb.py | 2026-05-27 | 申万指数的多写者（格式互相覆盖） | refresh_sw_daily_full.py 等 |
| fetch_shibor.py | 2026-11-28 | 调 akshare macro_china_shibor_all 写月度 3 列（接口已被上游改名；误跑会用 3 列覆盖现役的宽表） | 配方 shibor_quote（tushare，日更 macro/shibor.csv） |
| fetch_macro_gaps.py | 2026-11-28 | 一次性探针：国债收益率全史、人民币中间价 | cgb_yield_curve、usdcny_central_parity |
| refresh_cgb_yield.py | 2026-11-28 | 写 macro/cgb_yield_daily.csv（配方 cgb_yield_daily 已于 11-17 退役） | 配方 cgb_yield_curve |
| refresh_09988_daily.sh、refresh_hk_tencent_batch.sh | 2026-11-28 | 港日线的 ak + tushare 兜底（早被取代） | fetch_hk_daily_incremental.py |
| refresh_spot_snapshot.py | 2026-11-28 | 新浪全市场盘中快照（接口已被上游改名；数据文件 06-13 起没更新） | 暂无生产者；要实时行情走 fmdata 的 westock_query（data_quote） |
| _build_v2.py | 2026-11-28 | 半年报系统的代码生成器，无配方无排班 | — |
| fetch_credit.py | 2026-11-28 | 和 credit 配方完全重复 | 配方 credit |
| fetch_index_weight_000906_probe.py | 2026-11-28 | 一次性探针 | — |
| fetch_historical_consensus_ak.py | 2026-11-28 | 巨潮评级历史（接口已被上游改名；2026-05 之后没有产出） | fetch_historical_consensus.py（现役） |
| fetch_performance_forecast.py | 2026-11-28 | 业绩预告（东财 stock_yjyg_em，夜班直连不套代理池）；用户定这条链已退役，广发数仓的 fdm_profit_notice 覆盖 | 配方同日退役；历史数据在 ~/config-backups/retire-forecast-fund-20261128/data/fundamentals/ |
| build_fund_manager_rank_excel.py | 2026-11-28 | 基金经理排名 Excel（用户定已退役；06-10 之后因缺 fund_5y_return_full.csv 没再产出） | 配方 fund_company、fund_company_detail、fund_manager、fund_rank_bond / equity / hybrid 同日退役 |
| fetch_fund_5y_returns_full.py | 2026-11-28 | 基金 5 年收益全量（配方 11-21 已退役，脚本一直留着） | — |
| fetch_income_full.py | 2026-11-28 | 调 akshare stock_yjbb_em 写最近 8 个季度的正式财报归母净利润、营收（夜班直连东财不套代理池） | fetch_gfclaw_financial.py（配方 income_full） |
| fetch_semiannual_tracker.py | 2026-11-28 | 半年报追踪（业绩预告走东财 akshare stock_yjyg_em、不套代理池，快报走天软）；半年报日报线用户 11-26 定注销任务、11-28 定退役，数据停在 2026-10-27 | 配方 semiannual_tracker 同日退役；数据在 ~/config-backups/retire-semiannual-20261128/data/fundamentals/ |
| fetch_semiannual_investment_system.py | 2026-11-28 | 半年报投资决策系统（净利润断层 + 股价跳空 + 多因子评分，2759 行）；同上 | 配方 semiannual_investment 同日退役 |
| send_semiannual_to_group.py | 2026-11-28 | 半年报日报推送到群（任务 eba59df0 已于 11-26 注销） | — |
| build_semiannual_report_pdf.py | 2026-11-28 | 半年报投资决策日报的 PDF 生成器，属同一条线 | — |
| fetch_research_reports.py | 2026-11-28 | 东财个股研报列表（akshare stock_research_report_em，逐只股票调、不套代理池，一次 5000 多次调用）；配方是手工的，06-18 之后没人刷过；没有代码读者（个股研究页的研报节读的是 report_rc_full_history），券商源里没有等价物 | 配方 research_reports 同日退役；数据在 ~/config-backups/retire-research-reports-20261128/data/fundamentals/ |
