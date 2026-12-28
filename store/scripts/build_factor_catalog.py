#!/usr/bin/env python3
"""构建统一因子目录 factor_catalog.csv —— 因子库对外统一清单（2026-11-06 与物化状态对齐）。

数据源与读取方式（除 cjpy 目录实时拉取外全部本地，无外网）：
  申万 V1 已退役，仅供历史核对。目录构建不依赖旧表、退役副本或冻结版。
  sw2  申万新因子库v2 共50列      ← factors/sw_chip_monthend_v2.parquet(筹码7)
                                    + sw_raw_monthend_v2.parquet(39=细分26+风格raw10+ML3,
                                      ML列2019-02起;风格raw与v1 z版非单调换基,R57实证)
                                    + sw_neutral_monthend.parquet(风格中性化10列, 2026-12-14登记)
                                    + sw2_indrot_stock_*.parquet(个股级行业轮动4列,
                                      2026-11-06登记;行业级全史在factors/sw_ind_rot_monthend_v2.parquet)
  ts   tushare付费272因子(已物化) ← store/ts_factor_list_paid_20261105.csv
                                    （试用202→付费272,2026-11-05全量物化到
                                     factors/ts202_parquet/;到哪个月末看 manifest 的 max_date）
  cons 一致预期7因子(全窗物化)    ← store/csi1800_data cons7月度面板parquet列
                                    （窗口从 parquet 里读，周快照csv为fallback）
  cjpy 长江天软因子(70=61物化+1损坏+8纯指数)
                                   ← store/csi1800_data/cjpy70/manifest.json+coverage.csv
                                     (2026-11-06 P1 补登:本地确定性构建,非PIT围栏层)
  htsc 华泰智研金工因子(4=3物化+1覆盖不达标pending)
                                   ← factors/htsc/manifest.json+coverage.csv
                                     (2026-11-14 接入:月末截面取数即冻结,非PIT围栏层)
  rce  天风金工RCE六因子复现(全物化)
                                   ← factors/rce/manifest.json+coverage.csv
                                     (2026-11-17 接入:gfclaw冻结层,按观测期查询)

输出：store/factors/factor_catalog.csv
列：factor_id,factor_name,source,category_cn,frequency,format,universe,
    history_start,pit_status,query_method,description,warning
factor_id 命名空间：<source>.<factor_name>（sw.动量 / sw2.EP / ts.size / cons.eps_fg_1y / cjpy.xxx）
统一查询入口：POST /fetch/factor_query（支持 sw/ts/cons/cjpy/rce 前缀；sw2 走
fmdata.factor_store.FactorStore().sw_panel 或 GET /data/sw_*_monthend_v2 静态端点）。
原子写：tmp + os.replace。重跑全量覆盖。
"""
import fcntl
import json
import os
from pathlib import Path

import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq

STORE = Path(os.environ.get("FMDATA_STORE_DIR", "~/fmdata/store")).expanduser()
OUT_CSV = STORE / "factors/factor_catalog.csv"

# 入口文件锁：早间多条 cron（07:17 cons7 / 07:37 申万 / 07:43 华泰 / 07:53 VIT / 06:10 ts202 …）
# 可能并发重建本目录。用**阻塞独占锁**排队等前一个写完再重建——重建全程 <1 秒，值得等；
# 非阻塞抢不到就退 0 会让「刚写完新因子的那一班」直接跳过，新因子漏进目录（2026-12-14 复审修）。
# FMDATA_CATALOG_LOCK 可覆写锁路径（测试用）。
LOCK_PATH = Path(os.environ.get("FMDATA_CATALOG_LOCK", "/tmp/fmdata-factor-catalog.lock"))
_lock_fh = open(LOCK_PATH, "w")
fcntl.flock(_lock_fh, fcntl.LOCK_EX)

SW2_CHIP_PQ = STORE / "factors/sw_chip_monthend_v2.parquet"
SW2_RAW_PQ = STORE / "factors/sw_raw_monthend_v2.parquet"
# 2026-12-14(B3): sw_neutral 10 个风格中性化因子入目录(月末截面, 全A含退市)
SW2_NEUTRAL_PQ = STORE / "factors/sw_neutral_monthend.parquet"
TS_PAID_CSV = STORE / "ts_factor_list_paid_20261105.csv"
CONS_CSV = STORE / "fundamentals/consensus_factors.csv"


def _latest_or_fallback(directory: Path, pattern: str, fallback: Path) -> Path:
    """目录里按 pattern 取字典序最新一份（cons7_monthly_201801_202612.parquet 这类名字越新越大）；
    一份都没有再回退旧写死路径。不再写死 _201801_202610——换文件后目录指错库。"""
    hits = sorted(directory.glob(pattern))
    return hits[-1] if hits else fallback


CONS7_PQ = _latest_or_fallback(STORE / "csi1800_data", "cons7_monthly_*.parquet",
                               STORE / "csi1800_data/cons7_monthly_201801_202610.parquet")
SW2_INDROT_PQ = _latest_or_fallback(STORE / "csi1800_data", "sw2_indrot_stock_*.parquet",
                                    STORE / "csi1800_data/sw2_indrot_stock_201801_202610.parquet")


def ym_span(parquet_path, col="ym"):
    """面板 parquet 的 ym 列跨到哪：(最早 'YYYY-MM', 最晚 'YYYY-MM', 月数)。读不了返回 (None, None, 0)。
    目录里的窗口一律从数据里读、不写死——写死的那个月一过就错（12-05 一晚上 cons / cjpy / V8 的说明全过期，台账 SZ3-095）。"""
    try:
        vals = sorted(set(pq.read_table(parquet_path, columns=[col]).column(col).to_pandas().astype(str)))
        return f"{vals[0][:4]}-{vals[0][4:6]}", f"{vals[-1][:4]}-{vals[-1][4:6]}", len(vals)
    except Exception:  # noqa: BLE001
        return None, None, 0


def pit_facts(parquet_path):
    """PIT 长表（trade_date / period_type）的事实：(最早, 最晚, 期数, ME 期数, M15 期数, 行数)；读不了返回空字典。
    从文件里数，不信 manifest 里的计数——12-05 那次合并只改了 manifest 的截止期，期数和行数还是旧的。"""
    try:
        t = pq.read_table(parquet_path, columns=["trade_date", "period_type"])
    except Exception:  # noqa: BLE001
        return {}
    per = {}
    for day, typ in zip(t.column("trade_date").to_pylist(), t.column("period_type").to_pylist()):
        per.setdefault(str(day), set()).add(typ)
    if not per:
        return {}
    m15 = sum(1 for v in per.values() if "M15" in v)
    return {"start": min(per), "end": max(per), "n": len(per), "me": len(per) - m15, "m15": m15, "rows": len(t)}


def months_with_values(tbl, date_col: str, col: str) -> int:
    """宽表里某列有非空值的月份数（ML 列说明文字用）；读不了/全空返回 0。

    月数从数据里数、不写死——写死的那个数一过就错（同 ym_span 的教训，台账 SZ3-095）。"""
    try:
        valid = pc.is_valid(tbl[col])
        if not pc.sum(valid).as_py():
            return 0
        s = pc.filter(tbl[date_col], valid).to_pandas().astype(str)
        return int(s.str[:7].nunique())
    except Exception:  # noqa: BLE001
        return 0

# sw2 v2 列的分类与说明（来源 sw_factor_value.provenance-20261104.md 对齐终审证书）
SW2_STYLE_RAW = {"估值", "低波", "低流动性", "分析师", "动量", "反转", "市值", "成长", "盈利", "红利"}
SW2_ML = {"GBM量价", "RF量价", "XGB量价"}

# ts 付费清单英文类别 → 中文（来源 ts_factor_list_paid_20261105.csv factor_type）
TS_CATEGORY_CN = {
    "Alpha101": "Alpha101量价", "Alpha158": "Alpha158量价", "Quality": "质量", "Liquidity": "流动性", "Risk": "风险",
    "Momentum": "动量", "Reversal": "反转", "Growth": "成长", "Value": "价值", "Size": "市值",
}

# cons 7 因子的类别（来源 consensus_factor_catalog.json）
CONS_CATEGORY = {
    "eps_fg_1y": "预期水平", "eps_fg_cagr2": "预期水平", "pe_fwd_1y": "预期水平",
    "rating_buy_ratio": "预期水平", "rating_cover": "预期水平",
    "eps_rev_3m": "预期修正", "rating_rev_1m": "预期修正",
}

FACADE = "facade: 改 recipes/factor_query.yaml 的 fetch.params 后 POST /fetch/factor_query"

rows = []


def trunc(s, n=160):
    s = " ".join(str(s).split())
    return s[:n]


def _ymd_window(start_v, end_v):
    """8 位 YYYYMMDD 起点/终点 → 'YYYY-MM..YYYY-MM'；缺一侧给单侧，都缺给占位串。

    universe 里的窗口从 manifest 动态生成、不写死——写死的那个月一过就错（台账 SZ3-095 同款教训）。"""
    def _f(v):
        v = str(v or "")
        return f"{v[:4]}-{v[4:6]}" if len(v) >= 6 else ""
    s, e = _f(start_v), _f(end_v)
    if s and e:
        return f"{s}..{e}"
    return s or e or "窗口未登记"


# ── sw2（新因子库 V1.62：筹码7 + raw39，月末快照，2026-11-06 起登记）──
def _sw2_entries(pq_path, table):
    """从 v2 parquet 实测列生成目录行；history_start 按各列首个非空月实算。
    table ∈ {chip, raw, neutral}: neutral=风格中性化月末表(2026-12-14 B3 补登 10 个 *_中性 列)。"""
    tbl = pq.read_table(pq_path)
    date_col = "date" if "date" in tbl.column_names else "ym"
    for c in tbl.column_names:
        if c in ("date", "ym", "ts_code"):
            continue
        valid = pc.is_valid(tbl[c])
        h0 = (str(pc.min(pc.filter(tbl[date_col], valid)).as_py())[:7]
              if pc.sum(valid).as_py() else "")
        if table == "neutral":
            # 风格中性化(v2): 与 raw 风格列同源中性化后的月末截面
            cat = "风格中性化(v2)"
            desc = "申万风格中性化月末截面(全A含退市, 2016-01起; 对应 sw_neutral_monthend.parquet)"
            warn = "回测前先读 docs/sw-mcp/RUNBOOK.md 的PIT说明;隔月diff验证完成前回测须注明"
            if c in ("低波_中性", "反转_中性"):
                # 与 raw 风格列"低波"/"反转"同款方向反转红线(中性化不改变合成方向问题)
                warn += (";🔴合成方向与 v1 z 基相反(低波高分=高波动暴露,与IVOL20秩相关+0.82~0.88"
                         "主会话实证);v1 习惯直接移植会翻转腿")
        elif c.startswith("CN_ASHARE_CHIP__"):
            cat = "筹码(v2)"
            desc = ("新因子库筹码原始值(原版4+ADJUSTED/INDUSTRY_MV_NEUTRAL新3共7列);"
                    "与v1筹码列秩相关0.956,跨库可直接替换(R57b实证)")
            warn = "回测前先读 docs/sw-mcp/RUNBOOK.md 的PIT说明;隔月diff验证完成前回测须注明"
        elif c in SW2_STYLE_RAW:
            cat = "风格(v2raw)"
            desc = (f"新因子库风格合成原始值(未标准化);与v1 z-score版sw.{c}非单调换基"
                    "(R57秩相关:盈利0.59/分析师0.62/低波0.79/动量0.80/估值~1.0),禁跨库混用")
            warn = ("回测前先读 docs/sw-mcp/RUNBOOK.md 的PIT说明;隔月diff验证完成前回测须注明;"
                    "2020-01键=1/23疫情前最后交易日(保持网格一致)")
            if c in ("低波", "反转"):
                warn += (";🔴合成方向与 v1 z 基相反(低波高分=高波动暴露,与IVOL20秩相关+0.82~0.88"
                         "主会话实证);v1 习惯直接移植会翻转腿")
        elif c in SW2_ML:
            cat = "机器学习量价(v2)"
            extra = ";GBM为v1同名z版的raw重算" if c == "GBM量价" else ";RF/XGB为v2新增"
            _mon = months_with_values(tbl, date_col, c)   # 有非空值的月数动态算,不再写死 (94月)
            desc = (f"新因子库ML量价原始值,2019-01起结构性起始{f'({_mon}月)' if _mon else ''},"
                    f"用则锁2019+窗{extra}")
            warn = "回测前先读 docs/sw-mcp/RUNBOOK.md 的PIT说明;隔月diff验证完成前回测须注明"
        else:
            cat = "细分小因子(v2)"
            desc = "新因子库细分小因子原始值(EP/BP/IVOL/TURN/AMIHUD/SUE等26列,2016起全窗)"
            warn = "回测前先读 docs/sw-mcp/RUNBOOK.md 的PIT说明;隔月diff验证完成前回测须注明"
        rows.append({
            "factor_id": f"sw2.{c}", "factor_name": c, "source": "sw2",
            "category_cn": cat, "frequency": "monthly", "format": "wide",
            "universe": "月末全A含退市" + ("，月中为中证1800历史成分并集" if table in ("chip","raw") else ""), "history_start": h0,
            "pit_status": ("按月末交易日采样;服务端滞后~T+7;月末快照PIT待隔月"
                           "diff验证(未闭环);cron自愈(每月4日起07:37查补)"),
            "query_method": (f"fmdata.factor_store.FactorStore().sw_panel('{table}',month,columns)"
                             f" 或 GET /data/sw_{table}_monthend_v2(宽表CSV);支持 POST /fetch/factor_query (sw2.*)" + ("，可指定 YYYY-MM-M15" if table in ("chip","raw") else "")),
            "description": desc,
            "warning": warn,
        })


_sw2_entries(SW2_CHIP_PQ, "chip")
_sw2_entries(SW2_RAW_PQ, "raw")
# 2026-12-14(B3): sw_neutral 风格中性化 10 列入目录(10 个 *_中性 列名唯一, 不与 raw/chip 重复)
if SW2_NEUTRAL_PQ.exists():
    _sw2_entries(SW2_NEUTRAL_PQ, "neutral")

# ── sw2 行业轮动 4 列（2026-11-06 收尾登记：行业级物化+个股级PIT广播，sw v1 至此 16/16 退役）──
_ind_lo, _ind_hi, _ind_n = ym_span(STORE / "factors/sw_ind_rot_monthend_v2.parquet")
_ind_mon = f"{_ind_n}月" if _ind_n else ""
_INDROT_DESC = {
    "IND_ROT": ("行业轮动总得分,方向=原值透传(官方正向:得分高=次月配置优先);"
                f"行业级全史{_ind_lo or '2017-01'}起{_ind_mon}×30申万一级(剔综合)"
                "另存 factors/sw_ind_rot_monthend_v2.parquet"),
    "IND_ROT_FUND": "行业轮动总得分的构成分项FUND(与IND_ROT同口径行业广播)",
    "IND_ROT_CAP": "行业轮动总得分的构成分项CAP(与IND_ROT同口径行业广播)",
    "IND_ROT_MOM": "行业轮动总得分的构成分项MOM(与IND_ROT同口径行业广播)",
}
for _c in ("IND_ROT", "IND_ROT_FUND", "IND_ROT_CAP", "IND_ROT_MOM"):
    _w = "sw.行业轮动(v1)已由本组替代"
    if _c in ("IND_ROT_CAP", "IND_ROT_MOM"):
        _w += ";CAP/MOM分项肥尾(absmax 8.9/10.8),总得分/FUND符合z量级假设而分项不符合"
    rows.append({
        "factor_id": f"sw2.{_c}", "factor_name": _c, "source": "sw2",
        "category_cn": "行业轮动(v2)", "frequency": "monthly", "format": "wide-panel",
        "universe": "全A在市含退市(3477~5581只/月;行业级=30申万一级剔综合)",
        "history_start": "2018-01",
        "pit_status": ("月末评分月初发布(D+2~D+4可得);历史重拉diff≤4.4e-16已验证不可变;"
                       "个股级=行业分按申万一级行业PIT广播(95.3%逐月归属+3.4%pts窗口+1.2%carry)"),
        "query_method": (f"parquet: {SW2_INDROT_PQ}(ym/ts_code/4得分列);"
                         "fmdata.factor_store.FactorStore().sw_panel('sw2_indrot',month,columns)"
                         f" 或 cross_section_any('sw2.{_c}',ym)"),
        "description": _INDROT_DESC[_c],
        "warning": _w,
    })

# ── sw2 ML_VIT（2026-12-14 接入：Vision Transformer 个股量价双周 ME+M15 因子）──
SW2_ML_VIT_DIR = STORE / "factors/sw_ml_vit"
SW2_ML_VIT_PQ = SW2_ML_VIT_DIR / "CN_ASHARE_ML_VIT.parquet"
if SW2_ML_VIT_PQ.exists():
    _vf = pit_facts(SW2_ML_VIT_PQ)
    _vcov_desc = ""
    if (SW2_ML_VIT_DIR / "coverage.csv").exists():
        _vcov = pd.read_csv(SW2_ML_VIT_DIR / "coverage.csv")
        if not _vcov.empty and "non_null" in _vcov.columns:
            _vcov_desc = f";单期有效股{int(_vcov['non_null'].min())}~{int(_vcov['non_null'].max())}只"
    _vstart = f"{_vf['start'][:4]}-{_vf['start'][4:6]}" if _vf else "2017-01"
    rows.append({
        "factor_id": "sw2.CN_ASHARE_ML_VIT",
        "factor_name": "CN_ASHARE_ML_VIT",
        "source": "sw2",
        "category_cn": "机器学习量价(v2)",
        "frequency": "biweekly(M15+ME)",
        "format": "long-parquet",
        "universe": "全A含退市",
        "history_start": _vstart,
        "pit_status": (
            "日频表双周(ME+M15)采样本地冻结,as-of当日;PIT待隔月diff验证(未闭环);"
            "每日07:53 cron增量补齐(fetch_sw_ml_vit.py)"
        ),
        "query_method": (
            "fmdata.factor_store.FactorStore().cross_section_any('sw2.CN_ASHARE_ML_VIT',ym_or_date)"
            "(支持YYYY-MM/YYYY-MM-M15/YYYYMMDD;别名sw2.VIT量价) 或 factors/sw_ml_vit/CN_ASHARE_ML_VIT.parquet"
        ),
        "description": trunc(
            "申万新因子库Vision Transformer量价因子(CN_ASHARE_ML/CN_ASHARE_ML_VIT);"
            + (
                f"窗{_vf['start']}..{_vf['end']}共{_vf['n']}期(ME={_vf['me']}/M15={_vf['m15']},{_vf['rows']}行)"
                if _vf else "双周(ME+M15)长表"
            )
            + _vcov_desc
        ),
        "warning": (
            "数值为类概率分布(中位数~0.52,区间~0.27..0.70),量纲与GBM/RF/XGB零均值输出不同,"
            "合成前须截面标准化;PIT待隔月diff验证"
        ),
    })

# ── sw2 ML_GRU / ML_TRANSFORMER（2026-12-26 接入：深度学习量价双周 ME+M15 因子）──
SW2_ML_EXTRA_SPECS = [
    ("sw_ml_gru", "CN_ASHARE_ML_GRU", "GRU量价", "GRU时序深度学习量价因子(CN_ASHARE_ML/CN_ASHARE_ML_GRU)"),
    ("sw_ml_transformer", "CN_ASHARE_ML_TRANSFORMER", "Transformer量价", "Transformer深度学习量价因子(CN_ASHARE_ML/CN_ASHARE_ML_TRANSFORMER)"),
]
for _dir_name, _fac_name, _alias_cn, _desc_prefix in SW2_ML_EXTRA_SPECS:
    _mdir = STORE / f"factors/{_dir_name}"
    _mpq = _mdir / f"{_fac_name}.parquet"
    if _mpq.exists():
        _mf = pit_facts(_mpq)
        _mcov_desc = ""
        if (_mdir / "coverage.csv").exists():
            _mcov = pd.read_csv(_mdir / "coverage.csv")
            if not _mcov.empty and "non_null" in _mcov.columns:
                _mcov_desc = f";单期有效股{int(_mcov['non_null'].min())}~{int(_mcov['non_null'].max())}只"
        _mstart = f"{_mf['start'][:4]}-{_mf['start'][4:6]}" if _mf else "2017-01"
        rows.append({
            "factor_id": f"sw2.{_fac_name}",
            "factor_name": _fac_name,
            "source": "sw2",
            "category_cn": "机器学习量价(v2)",
            "frequency": "biweekly(M15+ME)",
            "format": "long-parquet",
            "universe": "全A含退市",
            "history_start": _mstart,
            "pit_status": (
                "日频表双周(ME+M15)采样本地冻结,as-of当日;PIT待隔月diff验证(未闭环);"
                "每日07:55 cron增量补齐(fetch_sw_ml_extra.py)"
            ),
            "query_method": f"factors/{_dir_name}/{_fac_name}.parquet (trade_date/ym/period_type/ts_code/value; 别名sw2.{_alias_cn})",
            "description": trunc(
                f"申万新因子库{_desc_prefix};"
                + (
                    f"窗{_mf['start']}..{_mf['end']}共{_mf['n']}期(ME={_mf['me']}/M15={_mf['m15']},{_mf['rows']}行)"
                    if _mf else "双周(ME+M15)长表"
                )
                + _mcov_desc
            ),
            "warning": "合成前须截面标准化;PIT待隔月diff验证",
        })

# ── sw2 市场情绪与情绪择时（2026-12-14 接入：3 张日频全市场/宽基指数时序表，共 39 列）──
SW2_SENTIMENT_DIR = STORE / "factors/sw_sentiment"
if (SW2_SENTIMENT_DIR / "manifest.json").exists():
    _sman = json.load(open(SW2_SENTIMENT_DIR / "manifest.json", encoding="utf-8"))
    for _tkey, _meta in _sman.get("tables", {}).items():
        _stem = _meta.get("stem", "")
        _src_tbl = _meta.get("source_table", "")
        _sdate = str(_meta.get("start_date") or "")
        _edate = str(_meta.get("end_date") or "")
        _codes = "/".join(_meta.get("codes", []))
        for _col in _meta.get("columns", []):
            rows.append({
                "factor_id": f"sw2.{_col}",
                "factor_name": _col,
                "source": "sw2",
                "category_cn": _meta.get("category_cn", "市场情绪(v2日频)"),
                "frequency": "daily",
                "format": "daily-timeseries",
                "universe": _meta.get("universe", _codes or "全A市场"),
                "history_start": _sdate[:7],
                "pit_status": (
                    "市场/宽基指数日频时序(非个股截面);交易日19:12 cron增量+周日全量核对;"
                    "择时策略仓位T+1生效(TARGET_POSITION当日收盘计算,POSITION次日持仓执行)"
                ),
                "query_method": (
                    f"fmdata.factor_store.FactorStore().sw_sentiment('{_tkey}')"
                    f" 或 GET /data/{_stem} 或 factors/sw_sentiment/{_meta.get('parquet_file','')}"
                    "(非个股截面,禁走cross_section_any)"
                ),
                "description": trunc(
                    f"申万情绪/择时表[{_src_tbl}]指标列{_col};"
                    f"窗{_sdate}..{_edate}共{_meta.get('rows', 0)}行;代码={_codes}"
                ),
                "warning": "全市场/宽基指数日频择时时序(非个股截面因子),勿直接用于个股选股截面",
            })

# ── ts（试用202→付费，2026-11-05 全量物化；源=付费清单）──
ts_paid = pd.read_csv(TS_PAID_CSV)
_ts_n = len(ts_paid)   # 因子个数动态取清单行数,不再写死 272（清单换版目录就错）
for _, f in ts_paid.iterrows():
    rows.append({
        "factor_id": f"ts.{f['factor_name']}", "factor_name": f["factor_name"], "source": "ts",
        "category_cn": TS_CATEGORY_CN.get(str(f["factor_type"]), str(f["factor_type"])),
        "frequency": "biweekly(M15+ME)", "format": "long",
        "universe": "全A~5500(财务比率类剔除金融~113只)",
        "history_start": "2016-01-29(tushare原生2010起,物化窗口)",
        "pit_status": (f"Tushare Pro付费+因子库(2026-11-05),每日06:10 cron自动增量至最新月末"
                       f"(factors/ts202_parquet/ {_ts_n}因子,manifest对账);"
                       "口径混合:部分[0,1]排名标准化/部分原始值,逐因子核对"),
        "query_method": ("fmdata.factor_store.FactorStore().factor_history(<name>) 或 "
                         "factors/ts202_parquet/<name>/(base+delta);ts.* 默认冻结，ts_live.* 显式取上游日频，可能修订"),
        "description": trunc(f.get("factor_desc", "")),
        "warning": "限频实测6.7次/s安全;冻结月末与月中截面，实时回查可能改写历史，请勿混用;code后缀勿写错(.SH/.SZ)",
    })

# ── cons（7因子全窗月度面板已物化，2026-11-06 起目录指向 parquet）──
if CONS7_PQ.exists():
    cons_factors = [c for c in pq.read_schema(CONS7_PQ).names if c not in ("ym", "ts_code")]
else:  # parquet 缺失时退回周快照长表注册名，目录仍可构建
    cons_factors = sorted(set(pd.read_csv(CONS_CSV, usecols=["factor_name"])["factor_name"]))
CONS_RATING = {"rating_buy_ratio", "rating_cover", "rating_rev_1m"}  # 评级类(2026-11-06部分回填)
CONS_LO, CONS_HI, CONS_N = ym_span(CONS7_PQ) if CONS7_PQ.exists() else (None, None, 0)
_cons_span = {}
if CONS7_PQ.exists():
    table = pq.read_table(CONS7_PQ)
    for field in cons_factors:
        periods = sorted({str(v)[:6] for v in pc.unique(pc.filter(table["ym"],pc.is_finite(table[field]))).to_pylist() if v})
        if periods:
            _cons_span[field] = (periods[0][:4]+"-"+periods[0][4:],periods[-1][:4]+"-"+periods[-1][4:],len(periods))
    del table
for f in cons_factors:
    lo,hi,count = _cons_span.get(f, ("未核验","未核验",0))
    warn = "pe_fwd_1y价格与EPS快照日可能差1-3天"
    if f in ("rating_buy_ratio", "rating_cover"):
        warn = ("全窗(2026-11-06 report_rc 回填,重叠月均ρ=0.838/0.965);"
                "2021-01..2026-05=report_rc聚合(6m窗,机构数,券商刻度归一),2026-06起=周快照真值;"
                "两聚合器等级一致非逐位相等")
    elif f == "rating_rev_1m":
        warn = ("评级修正仅有周快照重叠期，早期结构性缺口,"
                "禁用于长窗回测;report_rc 复现失败(ρ=0.255,微差信号SNR<1)")
    rows.append({
        "factor_id": f"cons.{f}", "factor_name": f, "source": "cons",
        "category_cn": CONS_CATEGORY.get(f, "预期"),
        "frequency": "monthly", "format": "wide-panel",
        "universe": f"全A在市含退市(3477~5581只/月;{CONS_LO or '2018-01'}..{CONS_HI or '2026-10'})",
        "history_start": lo,
        "pit_status": (f"按列有效月{lo}到{hi}共{count}月，快照日as-of;"
                       "增速类要求基期EPS>0;口径详见 recipes/consensus_factors.yaml"),
        "query_method": (f"parquet: {CONS7_PQ}(ym+ts_code+7因子宽表);"
                         "cons.* 月末优先本地面板，周快照按精确日期查询"),
        "description": "分析师一致预期因子(预期水平5+预期修正2),月度formation口径",
        "warning": warn,
    })

# ── cjpy（P1 补登 2026-11-06：61 已物化 + 停牌时长 server-broken + 8 纯指数不适用）──
# 源=cjpy70/manifest.json+coverage.csv（本地确定性构建，不再实时拉 list_factors）
CJPY_DIR = STORE / "csi1800_data/cjpy70"
CJPY_PIT = ("围栏已放开(2026-11-26用户确认可用),默认可直接读取;服务端按月度截面取数冻结,"
            "独立层,不与sw/ts/cons同义列续接时序")
cjpy_man = json.load(open(CJPY_DIR / "manifest.json"))
_cjpy_cov = pd.read_csv(CJPY_DIR / "coverage.csv")
_ccol = "factor" if "factor" in _cjpy_cov.columns else _cjpy_cov.columns[0]
_cjpy_cov = _cjpy_cov.set_index(_ccol)
_cjpy_ym = sorted(str(c) for c in _cjpy_cov.columns if str(c).isdigit())      # 窗口看 coverage.csv 的月份列（manifest 的 ym_end 会过期）
_CJPY_WIN = (f"{_cjpy_ym[0][:4]}-{_cjpy_ym[0][4:]}..{_cjpy_ym[-1][:4]}-{_cjpy_ym[-1][4:]}") if _cjpy_ym else "2018-01..2026-10"
for _ent in cjpy_man["factors"]:
    _fname = _ent["factor"]
    if _ent.get("months_done", 0) > 0:  # 已物化（61 个，70/70 月）
        _cov_desc = ""
        if _fname in _cjpy_cov.index:
            _cr = pd.to_numeric(_cjpy_cov.loc[_fname], errors="coerce")
            _cov_desc = f";覆盖min{_cr.min():.4f}/mean{_cr.mean():.3f}({len(_cr.dropna())}月)"
        rows.append({
            "factor_id": f"cjpy.{_fname}", "factor_name": _fname, "source": "cjpy",
            "category_cn": "天软因子(已物化)",
            "frequency": "monthly", "format": "long-parquet",
            "universe": f"全A在市含退市(3477~5581只/月;{_CJPY_WIN})",
            "history_start": (f"{cjpy_man.get('window',{}).get('ym_start','201801')[:4]}-{cjpy_man.get('window',{}).get('ym_start','201801')[4:]}"),
            "pit_status": CJPY_PIT,
            "query_method": (f"fmdata.factor_store.FactorStore().cross_section_by_id('cjpy.{_fname}',ym)"
                             f"(默认已放开直读) 或 {CJPY_DIR}/{_fname}.parquet(ym/ts_code/value)"),
            "description": trunc(f"公式:{_ent.get('formula','')};dtype={_ent.get('dtype','')}{_cov_desc}"),
            "warning": ("围栏已放开(2026-11-26用户确认可用);"
                        "单位为天软原生(量/额/股本/市值未换算);Amihud=1e8×|涨跌幅|/成交额"),
        })
    else:  # server-broken：停牌时长（70/70 格 FAIL，确定性公式损坏）
        _broken_note = next((b for b in cjpy_man.get("server_broken", []) if _fname in b), "")
        rows.append({
            "factor_id": f"cjpy.{_fname}", "factor_name": _fname, "source": "cjpy",
            "category_cn": "天软因子(server-broken)",
            "frequency": "server", "format": "none",
            "universe": "—", "history_start": "",
            "pit_status": CJPY_PIT + ";服务端公式损坏不可得",
            "query_method": "无(70/70格FAIL,确定性编译错,不做重试)",
            "description": trunc(f"公式:{_ent.get('formula','')};{_broken_note}"),
            "warning": trunc(_broken_note or "服务端公式损坏(2026-11-06 probe)"),
        })
for _idx_f, _reason in cjpy_man.get("excluded_factors", {}).items():  # 8 纯指数因子
    rows.append({
        "factor_id": f"cjpy.{_idx_f}", "factor_name": _idx_f, "source": "cjpy",
        "category_cn": "天软因子(不适用)",
        "frequency": "server", "format": "query",
        "universe": "纯指数(非个股)", "history_start": "",
        "pit_status": CJPY_PIT,
        "query_method": "cjpy_live.* 指数口径，需同时给 trade_date 和 ts_code，未物化",
        "description": trunc(_reason),
        "warning": "纯指数因子,不适用CSI1800个股面板,未物化",
    })

# ── htsc（华泰智研金工因子 2026-11-14 接入：3 物化 + 1 覆盖不达标 pending）──
# 源=factors/htsc/manifest.json+coverage.csv（本地确定性构建, 月末截面取数即冻结）。
# 准入门 2026-11-14: 深度>=24月 且 CSI1800覆盖>=95% (截面 2026-10-30 vs spine 202610)。
HTSC_DIR = STORE / "factors/htsc"
HTSC_PIT = ("围栏已放开(2026-11-26用户确认可用),默认可直接读取;"
            "本地月末截面取数即冻结(已有ym键永不重写)")
if (HTSC_DIR / "manifest.json").exists():
    htsc_man = json.load(open(HTSC_DIR / "manifest.json"))
    _htsc_cov = pd.read_csv(HTSC_DIR / "coverage.csv", dtype={"ym": str}) \
        if (HTSC_DIR / "coverage.csv").exists() else pd.DataFrame()
    for _ent in [*htsc_man.get("factors", []), *htsc_man.get("pending", [])]:
        _fname = _ent["factor"]
        if _ent.get("materialized", True) and _ent.get("months_done", 0) > 0:
            _cov_desc = ""
            if not _htsc_cov.empty and (_htsc_cov.factor == _fname).any():
                _cr = pd.to_numeric(_htsc_cov.loc[_htsc_cov.factor == _fname, "coverage"],
                                    errors="coerce").dropna()
                if len(_cr):
                    _cov_desc = f";CSI1800覆盖min{_cr.min():.4f}/mean{_cr.mean():.3f}"
            rows.append({
                "factor_id": f"htsc.{_fname}", "factor_name": _fname, "source": "htsc",
                "category_cn": "华泰金工因子(已物化)",
                "frequency": "monthly", "format": "long-parquet",
                "universe": "全A~5100(含北交所;月末截面)",
                "history_start": _ent.get("materialized_start", "2021-01"),
                "pit_status": HTSC_PIT,
                "query_method": (f"fmdata.factor_store.FactorStore().cross_section_any('htsc.{_fname}',ym)"
                                 f"(默认已放开直读) 或 {HTSC_DIR}/{_fname}.parquet(ym/ts_code/value)"),
                "description": trunc(f"华泰智研MCP金工因子[{_ent.get('cn_name','')}],"
                                     f"get_quant_factor月末最后交易日截面;"
                                     f"server史{ _ent.get('server_history_start','') }起,本地物化窗"
                                     f"{_ent.get('materialized_start','')}..{_ent.get('materialized_end','')}"
                                     f"共{_ent.get('months_done',0)}月;准入{_ent.get('gate','')}{_cov_desc}"),
                "warning": ("围栏已放开(2026-11-26用户确认可用);月末截面口径;"
                            "覆盖北交所行读取时由universe自然过滤"),
            })
        else:  # 覆盖不达标 → 仅日度快照积累(factors/htsc_pending/), 不进 FactorStore
            rows.append({
                "factor_id": f"htsc.{_fname}", "factor_name": _fname, "source": "htsc",
                "category_cn": "华泰金工因子(pending快照)",
                "frequency": "daily", "format": "snapshot",
                "universe": "部分个股(~840只)", "history_start": "",
                "pit_status": HTSC_PIT,
                "query_method": (f"仅快照积累: factors/htsc_pending/{_fname}/<YYYYMMDD>.parquet"
                                 "(取数即冻结,cron日度);未接入FactorStore"),
                "description": trunc(f"华泰智研MCP金工因子[{_ent.get('cn_name','')}],"
                                     f"准入{_ent.get('gate','')};server史"
                                     f"{_ent.get('server_history_start','')}起"),
                "warning": trunc(f"覆盖不达标未接入({_ent.get('gate','')});快照仅研究参照"),
            })

# ── rce（天风金工RCE六因子复现 2026-11-17 接入：6 全物化）──
# 源=factors/rce/manifest.json+coverage.csv（gfclaw冻结层本地确定性构建, 月末截面）。
# PIT-safe: post_day 严格对齐 + 冻结物化(取数即冻结), 无服务端重写 → 不设非PIT围栏。
RCE_DIR = STORE / "factors/rce"
RCE_PIT = ("新研究优先 rce_asof.*，rce.* 仅复现旧结果，有当前ST名单和事后版本风险，禁止视作严格PIT，"
           "月末截面用于下月收益，须核实披露版本")
if (RCE_DIR / "manifest.json").exists():
    rce_man = json.load(open(RCE_DIR / "manifest.json"))
    _rce_cov = pd.read_csv(RCE_DIR / "coverage.csv", dtype={"ym": str}) \
        if (RCE_DIR / "coverage.csv").exists() else pd.DataFrame()
    for _ent in rce_man.get("factors", []):
        _fname = _ent["factor"]
        _cov_desc = ""
        if not _rce_cov.empty and (_rce_cov.factor == _fname).any():
            _cr = pd.to_numeric(_rce_cov.loc[_rce_cov.factor == _fname, "coverage"],
                                errors="coerce").dropna()
            if len(_cr):
                _cov_desc = f";elig覆盖min{_cr.min():.3f}/mean{_cr.mean():.3f}"
        rows.append({
            "factor_id": f"rce.{_fname}", "factor_name": _fname, "source": "rce",
            "category_cn": "天风RCE复现因子(已物化)",
            "frequency": "monthly", "format": "long-parquet",
            "universe": "全A剔次新/ST/停牌/北交所(金融含,因子值自然缺失)",
            "history_start": _ent.get("materialized_start", "201712"),
            "pit_status": RCE_PIT,
            "query_method": (f"fmdata.factor_store.FactorStore().cross_section_any('rce.{_fname}',"
                             f"ym)(按观测期查询) 或 POST /fetch/factor_query "
                             f"{{'params':{{'factor_id':'rce.{_fname}','trade_date':'YYYYMMDD'}}}}"),
            "description": trunc(f"天风金工RCE残余现金收益框架复现[{_ent.get('cn_name','')}],"
                                 f"gfclaw冻结层;"
                                 f"物化窗{_ent.get('materialized_start','')}..{_ent.get('materialized_end','')}"
                                 f"共{_ent.get('months_done',0)}月/{_ent.get('rows',0)}行;"
                                 f"{_ent.get('gate','')}{_cov_desc};"
                                 f"五子因子=raw水平(回测端去极值+标准化+中信一级+lnMV中性化),"
                                 f"composite=三腿中性化残差均值+z(终值)"),
            "warning": ("早期覆盖低(2018~61%,gfclaw证券id迁移致2019前多数股票报表挂内部id),"
                        "继承自复现基线;U因子含Q4单季FY公告前近似(1个月内边缘);"
                        "ST剔除用当前名单全期(复现简化)"),
        })

# ── pit（CSI300 V7 纯 PIT 治理与事件九因子 2026-11-23 接入：双周 M15+ME 全物化）──
_revised=STORE/"factors/rce_asof/manifest.json"
if _revised.exists():
    _entries=json.loads(_revised.read_text())["factors"]
    for ent in _entries:
        f=ent["factor"]
        rows.append(dict(factor_id=f"rce_asof.{f}",factor_name=f,source="rce_asof",
            category_cn="天风RCE按历史披露重算",frequency="monthly",format="long-parquet",
            universe="剔除当期ST、次新、停牌、北交所",
            history_start=ent["materialized_start"],
            pit_status="按已知披露和历史ST重算，未获原始版本存档认证，下一交易日起使用",
            query_method=f"POST /fetch/factor_query params.factor_id=rce_asof.{f} trade_date=YYYYMM",
            description=f"{ent['cn_name']} 有效月份{ent['months_done']}，至{ent['materialized_end']}。固定资产首个披露锚点以前留空，复合因子须三项齐全。",
            warning="与旧 rce.* 口径不同，禁止跨版拼接。单季折旧在一、三季度使用已披露半年度估计。"))

PIT_V7_DIR = STORE / "factors/pit_v7"
PIT_V7_DESC = (
    "按广发公告日过滤，历史更正保留旧版，"
    "支持月末(ME)与月中(M15)双周截面，需核对实际可用日"
)
if (PIT_V7_DIR / "manifest.json").exists():
    pit_man = json.load(open(PIT_V7_DIR / "manifest.json"))
    _pit_cov = pd.read_csv(PIT_V7_DIR / "coverage.csv", dtype={"trade_date": str, "ym": str}) \
        if (PIT_V7_DIR / "coverage.csv").exists() else pd.DataFrame()
    for _ent in pit_man.get("factors", []):
        _fname = _ent["factor"]
        _cov_desc = ""
        if not _pit_cov.empty and (_pit_cov.factor == _fname).any():
            _cr = pd.to_numeric(_pit_cov.loc[_pit_cov.factor == _fname, "coverage"], errors="coerce").dropna()
            if len(_cr):
                _cov_desc = f";全A有效覆盖min{_cr.min():.3f}/mean{_cr.mean():.3f}"
        rows.append({
            "factor_id": f"pit.{_fname}", "factor_name": _fname, "source": "pit",
            "category_cn": f"V7双周因子[{_ent.get('gate', '')}]",
            "frequency": "biweekly(M15+ME)", "format": "long-parquet",
            "universe": (f"全A在市含退市("
                         f"{_ymd_window(_ent.get('materialized_start'), _ent.get('materialized_end'))})"),
            "history_start": str(_ent.get("materialized_start", "20210115")),
            "pit_status": PIT_V7_DESC + ("；SUE 存在复现分歧，查看 observation.review" if _fname=="sue_ded_np" else ""),
            "query_method": (
                f"fmdata.factor_store.FactorStore().cross_section_any('pit.{_fname}',ym_or_date)"
                f"(支持YYYY-MM/YYYY-MM-M15/YYYYMMDD, 按观测期查询) 或 POST /fetch/factor_query "
                f"{{'params':{{'factor_id':'pit.{_fname}','trade_date':'YYYYMMDD'}}}}"
            ),
            "description": trunc(
                f"V7双周因子[{_ent.get('cn_name', '')}],gfclaw实时物化;"
                f"窗{_ent.get('materialized_start', '')}..{_ent.get('materialized_end', '')}"
                f"共{_ent.get('dates_done', 0)}期(ME={_ent.get('me_months', 0)}/M15={_ent.get('m15_months', 0)},"
                f"{_ent.get('rows', 0)}行){_cov_desc}"
            ),
            "warning": "严格按post_day/active_from对齐;仅csi300_rebal_tilt在5月/11月有非零值;不含repurchase快照",
        })

# ── pit_v8（CSI300 V8 DeepResearch 纯 PIT 多模态语义与序列四因子）──
PIT_V8_DIR = STORE / "factors/pit_v8"
PIT_V8_DESC = (
    "问答日期早于截面，V8 月中与月末在月末后一起产出，禁止月中交易使用，"
    "支持月末(ME)与月中(M15)双周截面，需核对实际可用日"
)
if (PIT_V8_DIR / "manifest.json").exists():
    pit8_man = json.load(open(PIT_V8_DIR / "manifest.json"))
    _pit8_cov = pd.read_csv(PIT_V8_DIR / "coverage.csv", dtype={"trade_date": str, "ym": str}) \
        if (PIT_V8_DIR / "coverage.csv").exists() else pd.DataFrame()
    _p8 = {_e["factor"]: pit_facts(PIT_V8_DIR / f"{_e['factor']}.parquet") for _e in pit8_man.get("factors", [])}
    _p8_ok = [f for f in _p8.values() if f]
    _P8_WIN = (f"{min(f['start'] for f in _p8_ok)[:4]}-{min(f['start'] for f in _p8_ok)[4:6]}"
               f"..{max(f['end'] for f in _p8_ok)[:4]}-{max(f['end'] for f in _p8_ok)[4:6]}") if _p8_ok else "2018-01..2026-11"
    for _ent in pit8_man.get("factors", []):
        _fname = _ent["factor"]
        _cov_desc = ""
        if not _pit8_cov.empty and (_pit8_cov.factor == _fname).any():
            _cr = pd.to_numeric(_pit8_cov.loc[_pit8_cov.factor == _fname, "coverage"], errors="coerce").dropna()
            if len(_cr):
                _cov_desc = f";全A有效覆盖min{_cr.min():.3f}/mean{_cr.mean():.3f}"
        _f8 = _p8.get(_fname) or {}
        rows.append({
            "factor_id": f"pit_v8.{_fname}", "factor_name": _fname, "source": "pit_v8",
            "category_cn": f"V8滞后发布因子[{_ent.get('gate', '')}]",
            "frequency": "biweekly(M15+ME)", "format": "long-parquet",
            "universe": f"全A在市含退市({_P8_WIN})",
            "history_start": str(_ent.get("materialized_start", "20201231")),
            "pit_status": PIT_V8_DESC,
            "query_method": (
                f"fmdata.factor_store.FactorStore().cross_section_any('pit_v8.{_fname}',ym_or_date)"
                f"(支持YYYY-MM/YYYY-MM-M15/YYYYMMDD, 按观测期查询) 或 POST /fetch/factor_query "
                f"{{'params':{{'factor_id':'pit_v8.{_fname}','trade_date':'YYYYMMDD'}}}}"
            ),
            "description": trunc(
                f"V8滞后发布因子[{_ent.get('cn_name', '')}];"
                + (f"窗{_f8['start']}..{_f8['end']}"
                   f"共{_f8['n']}期(ME={_f8['me']}/M15={_f8['m15']},{_f8['rows']}行)" if _f8 else
                   f"窗{_ent.get('materialized_start', '')}..{_ent.get('materialized_end', '')}"
                   f"共{_ent.get('dates_done', 0)}期(ME={_ent.get('me_months', 0)}/M15={_ent.get('m15_months', 0)},"
                   f"{_ent.get('rows', 0)}行)")
                + _cov_desc
            ),
            "warning": ("answer_day<td0，发布时间另计;daily_seq_1800_reserve 止于%s(%d期)" % (_p8["daily_seq_1800_reserve"]["end"], _p8["daily_seq_1800_reserve"]["n"])
                        if _p8.get("daily_seq_1800_reserve") else "answer_day<td0，发布时间另计"),
        })

df = pd.DataFrame(rows, columns=[
    "factor_id", "factor_name", "source", "category_cn", "frequency", "format",
    "universe", "history_start", "pit_status", "query_method", "description", "warning",
])
dup = df["factor_id"].duplicated().sum()
if dup:
    print(f"[warn] {dup} duplicated factor_id")

OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
tmp = OUT_CSV.with_name(f".{OUT_CSV.name}.tmp.{os.getpid()}")   # 隐藏 tmp 带 PID, 并发不留残骸
df.to_csv(tmp, index=False)
os.replace(tmp, OUT_CSV)
print(f"factor_catalog: {len(df)} factors "
      f"(sw={sum(1 for r in rows if r['source']=='sw')}, "
      f"sw2={sum(1 for r in rows if r['source']=='sw2')}, "
      f"ts={sum(1 for r in rows if r['source']=='ts')}, "
      f"cons={sum(1 for r in rows if r['source']=='cons')}, "
      f"cjpy={sum(1 for r in rows if r['source']=='cjpy')}, "
      f"htsc={sum(1 for r in rows if r['source']=='htsc')}, "
      f"rce={sum(1 for r in rows if r['source']=='rce')}, "
      f"pit={sum(1 for r in rows if r['source']=='pit')}, "
      f"rce_asof={sum(1 for r in rows if r['source']=='rce_asof')}, pit_v8={sum(1 for r in rows if r['source']=='pit_v8')}) -> {OUT_CSV}")
