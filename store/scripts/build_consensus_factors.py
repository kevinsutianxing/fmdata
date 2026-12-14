#!/usr/bin/env python3
"""构建分析师一致预期因子表（长表结构同 ts_factor_value：factor_name,ts_code,trade_date,factor_value）。

数据源全部本地/fmdata，无外网调用：
- analyst_consensus.csv        当前快照（评级分布 + EPS1-4，当年+未来3年）→ 预期水平类
- consensus_snapshots/*.csv    周快照（同 analyst_consensus 字段）→ 预期修正类 + 评级动量类
- GET /market/daily-matrix     最新收盘价 → 前瞻PE
- consensus_panel.csv          月度面板（ts_code×ym, consensus_fy1, 2017-01→2026-05）
                               仅作 eps_rev_3m 的回退（快照跨度不足 60 天时才读）

因子清单（7个，两类）：
  预期水平: eps_fg_1y / eps_fg_cagr2 / pe_fwd_1y / rating_buy_ratio / rating_cover
  预期修正: eps_rev_3m / rating_rev_1m

口径注意（2026-12-14 更新）：
- 财年口径与 cons7_monthly_refresh.py 对齐：按每行首个 YEAR_MARK{k}=='E' 选预测财年——
  YEAR1=2025(A), YEAR2=2026(E), YEAR3=2027(E), YEAR4=2028(E) 时 fy1=EPS2(2026E)、
  fy2=EPS3(2027E)、fy3=EPS4(2028E)；eps_fg_1y=fy2/fy1-1（2027E/2026E-1）、
  eps_fg_cagr2=(fy3/fy1)**0.5-1、pe_fwd_1y=close/fy1（close/2026E）。
  无 YEAR_MARK 列的旧文件回退 EPS1/EPS2/EPS3。增速类要求 fy1>0（亏损股增速无意义）；
- eps_rev_3m 改从周快照算（修复停在旧 panel 月末、停更 7 个月的问题）：最新快照与
  距其最接近 90 天前（间隔 60~120 天）的历史快照，两边匹配同一个预测财年
  （latest 的首个 E 年），eps_now/eps_prev-1，trade_date=最新快照日；
  仅当快照跨度不足 60 天（或快照缺 YEAR_MARK 列）时才回退旧 panel 口径；
- pe_fwd_1y 价格为 daily-matrix 最新完整日收盘，与 EPS 快照日可能差 1-3 天；
- rating_rev_1m = 最新快照与 ~3 周前快照的看多占比差（实际间隔随快照文件浮动）。

结构：主体封装在 build(fund_dir, daily_matrix_df=None, out_csv=None) 里可离线测试；
写盘一律原子写（隐藏 tmp.<pid> + os.replace），重跑全量覆盖。
"""
import json
import os
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

FUND = Path("~/fmdata/store/fundamentals").expanduser()
OUT_CSV = FUND / "consensus_factors.csv"
DAILY_MATRIX_URL = "http://127.0.0.1:1934/market/daily-matrix"


def add(rows, factor: str, series: pd.Series, trade_date: int):
    """series: index=ts_code, value=float；丢 NaN/inf。"""
    n0 = len(series)
    s = series.replace([np.inf, -np.inf], np.nan).dropna()
    for ts, v in s.items():
        rows.append((factor, ts, trade_date, round(float(v), 8)))
    print(f"  {factor:<18} {len(s):>5} 只 (丢 {n0 - len(s)} NaN/inf)")


def buy_ratio(df: pd.DataFrame) -> pd.Series:
    """买入占比 = RATING_BUY_NUM/RATING_ORG_NUM（纯"买入"评级，不含增持——
    买入+增持在 A 股几乎恒为 1.0 无区分度，实测纯买入 p10=0/中位 0.67）。"""
    org = pd.to_numeric(df["RATING_ORG_NUM"], errors="coerce")
    buy = pd.to_numeric(df["RATING_BUY_NUM"], errors="coerce").fillna(0)
    codes = df["SECUCODE"] if "SECUCODE" in df.columns else df["ts_code"]
    keep = ~codes.duplicated().values          # 源表含整行复制的重复条目
    return (buy / org).where(org >= 1).set_axis(codes)[keep]


def select_fy_eps(cur: pd.DataFrame) -> pd.DataFrame:
    """选预测财年 EPS(纯函数):每行首个 YEAR_MARK{k}=='E' 定为 fy1(当年预测),
    其后两列依次为 fy2(次年)、fy3(后年),与 cons7_monthly_refresh.py 财年口径对齐。
    无 YEAR_MARK1 列的旧口径文件回退 EPS1/EPS2/EPS3。
    返回与输入同 index 的 DataFrame(fy1, fy2, fy3);该行没有 E 标记 → 全 NaN。"""
    idx = cur.index
    nan_s = pd.Series(np.nan, index=idx, dtype="float64")
    eps = {}
    for k in range(1, 5):
        col = f"EPS{k}"
        eps[k] = pd.to_numeric(cur[col], errors="coerce") if col in cur.columns else nan_s

    fy1 = pd.Series(np.nan, index=idx, dtype="float64")
    fy2 = pd.Series(np.nan, index=idx, dtype="float64")
    fy3 = pd.Series(np.nan, index=idx, dtype="float64")

    if "YEAR_MARK1" in cur.columns:
        for k in range(1, 5):
            mc = f"YEAR_MARK{k}"
            if mc not in cur.columns:
                continue
            is_first_e = cur[mc].astype(str).eq("E") & fy1.isna()
            fy1 = fy1.where(~is_first_e, eps.get(k, nan_s))
            fy2 = fy2.where(~is_first_e, eps.get(k + 1, nan_s))
            fy3 = fy3.where(~is_first_e, eps.get(k + 2, nan_s))
    else:
        fy1, fy2, fy3 = eps[1], eps[2], eps[3]

    return pd.DataFrame({"fy1": fy1, "fy2": fy2, "fy3": fy3})


def _snapshot_codes(df: pd.DataFrame) -> pd.Series:
    codes = df["SECUCODE"] if "SECUCODE" in df.columns else df["ts_code"]
    return codes.astype(str)


def _eps_series_by_year(df: pd.DataFrame, year: int) -> pd.Series:
    """快照中每行 YEAR{k}==year 对应的 EPS{k}(行级匹配,该行没这一年 → NaN),
    index=代码、整行重复去重 keep first。"""
    codes = _snapshot_codes(df)
    vals = pd.Series(np.nan, index=df.index, dtype="float64")
    for k in range(1, 5):
        yc, ec = f"YEAR{k}", f"EPS{k}"
        if yc in df.columns and ec in df.columns:
            m = pd.to_numeric(df[yc], errors="coerce") == year
            vals = vals.where(vals.notna(), pd.to_numeric(df[ec], errors="coerce").where(m))
    s = pd.Series(vals.values, index=codes.values)
    return s[~s.index.duplicated(keep="first")]


def _modal_first_e_year(df: pd.DataFrame):
    """快照里「首个 E 年」的众数(=市场主口径的预测财年);无 YEAR_MARK 列或无 E → None。"""
    if "YEAR_MARK1" not in df.columns:
        return None
    years = pd.Series(np.nan, index=df.index, dtype="float64")
    for k in range(1, 5):
        mc, yc = f"YEAR_MARK{k}", f"YEAR{k}"
        if mc in df.columns and yc in df.columns:
            m = df[mc].astype(str).eq("E") & years.isna()
            years = years.where(~m, pd.to_numeric(df[yc], errors="coerce"))
    years = years.dropna()
    if years.empty:
        return None
    return int(years.mode().iloc[0])


def _snapshot_stems(snap_dir: Path) -> list:
    return sorted(p.stem.split("_")[1] for p in snap_dir.glob("snapshot_*.csv"))


def _pick_prev_3m_snapshot(stems: list):
    """距最新快照最接近 90 天前(间隔 60~120 天)的历史快照;没有 → None。"""
    if len(stems) < 2:
        return None, None
    latest = stems[-1]
    latest_ts = pd.Timestamp(latest)
    cands = []
    for s in stems[:-1]:
        gap = (latest_ts - pd.Timestamp(s)).days
        if 60 <= gap <= 120:
            cands.append((abs(gap - 90), s, gap))
    if not cands:
        return None, None
    _, prev_3m, gap = min(cands)
    return prev_3m, gap


def build(fund_dir: Path = FUND, daily_matrix_df: pd.DataFrame | None = None,
          out_csv: Path | None = None) -> pd.DataFrame:
    """构建全部 7 个因子并原子写盘;返回长表 DataFrame。daily_matrix_df 传入即不访问
    DAILY_MATRIX_URL(离线测试用),out_csv 缺省保持生产路径。"""
    fund_dir = Path(fund_dir)
    snap_dir = fund_dir / "consensus_snapshots"
    out_csv = Path(out_csv) if out_csv is not None else OUT_CSV
    rows = []  # (factor_name, ts_code, trade_date, factor_value)

    # ── 1. 预期水平类（当前快照 analyst_consensus）──────────────────────────
    cur = pd.read_csv(fund_dir / "analyst_consensus.csv").rename(columns={"SECUCODE": "ts_code"})
    cur = cur[~cur["ts_code"].duplicated()].set_index("ts_code")   # 源表含整行复制的重复条目
    fy = select_fy_eps(cur)
    snap_date = int(pd.to_datetime(os.path.getmtime(fund_dir / "analyst_consensus.csv"), unit="s", utc=True)
                    .tz_convert("Asia/Shanghai").strftime("%Y%m%d"))

    add(rows, "eps_fg_1y", (fy["fy2"] / fy["fy1"] - 1).where(fy["fy1"] > 0), snap_date)   # 当年预测→次年预测增速(首个E年口径)
    add(rows, "eps_fg_cagr2", ((fy["fy3"] / fy["fy1"]) ** 0.5 - 1).where((fy["fy1"] > 0) & (fy["fy3"] > 0)), snap_date)
    add(rows, "rating_buy_ratio", buy_ratio(cur.reset_index()), snap_date)
    add(rows, "rating_cover", np.log1p(pd.to_numeric(cur["RATING_ORG_NUM"], errors="coerce")), snap_date)

    # 前瞻PE：最新收盘 / fy1(当年预测 EPS)
    if daily_matrix_df is None:
        with urllib.request.urlopen(DAILY_MATRIX_URL, timeout=60) as r:
            dm = pd.DataFrame(json.load(r)["data"])[["ts_code", "close"]]
    else:
        dm = daily_matrix_df[["ts_code", "close"]]
    close = dm.set_index("ts_code")["close"]
    close = close[~close.index.duplicated()]
    px_eps = pd.concat({"close": close, "fy1": fy["fy1"]}, axis=1, join="inner").dropna()
    add(rows, "pe_fwd_1y", (px_eps["close"] / px_eps["fy1"]).where(px_eps["fy1"] > 0), snap_date)  # 价格另注，见 docstring

    # ── 2. 预期修正类 eps_rev_3m（周快照同财年口径,停更 7 个月的修复）────────
    stems = _snapshot_stems(snap_dir)
    eps_rev_done = False
    prev_3m, gap = _pick_prev_3m_snapshot(stems)
    if prev_3m is not None:
        latest = stems[-1]
        snap_now = pd.read_csv(snap_dir / f"snapshot_{latest}.csv")
        snap_prev = pd.read_csv(snap_dir / f"snapshot_{prev_3m}.csv")
        target_year = _modal_first_e_year(snap_now)
        if target_year is not None:
            eps_now = _eps_series_by_year(snap_now, target_year)
            eps_prev = _eps_series_by_year(snap_prev, target_year)
            both = pd.concat({"now": eps_now, "prev": eps_prev}, axis=1, join="inner").dropna()
            rev = (both["now"] / both["prev"] - 1).where(both["prev"] > 0)
            add(rows, "eps_rev_3m", rev, int(latest))
            print(f"  eps_rev_3m 窗口(快照同财年 {target_year}E): {prev_3m} → {latest} (间隔 {gap} 天)")
            eps_rev_done = True
    if not eps_rev_done:
        # 快照跨度不足 60 天(或缺 YEAR_MARK 列)才回退旧 panel 口径
        panel = pd.read_csv(fund_dir / "consensus_panel.csv")
        pv = panel.pivot_table(index="ts_code", columns="ym", values="consensus_fy1", aggfunc="last")
        cols = sorted(pv.columns)
        last_m = pd.Period(cols[-1], freq="M")
        prev_m = last_m - 3
        prev_col = next((c for c in reversed(cols) if pd.Period(c, freq="M") <= prev_m), None)
        if prev_col:
            fy1_last, fy1_prev = pv[cols[-1]], pv[prev_col]
            rev = (fy1_last / fy1_prev - 1).where(fy1_prev > 0)
            add(rows, "eps_rev_3m", rev, int(last_m.end_time.strftime("%Y%m%d")))
            print(f"  eps_rev_3m 窗口(panel 回退): {prev_col} → {cols[-1]}")

    # ── 3. 评级动量（周快照：最新 vs ~3周前 看多占比差）────────────────────
    if len(stems) >= 2:
        latest = stems[-1]
        target = pd.Timestamp(latest) - pd.Timedelta(days=21)
        earlier = min((s for s in stems[:-1] if pd.Timestamp(s) < pd.Timestamp(latest) - pd.Timedelta(days=10)),
                      key=lambda s: abs((pd.Timestamp(s) - target).days), default=None)
        if earlier:
            r_now = buy_ratio(pd.read_csv(snap_dir / f"snapshot_{latest}.csv"))
            r_prev = buy_ratio(pd.read_csv(snap_dir / f"snapshot_{earlier}.csv"))
            gap_days = (pd.Timestamp(latest) - pd.Timestamp(earlier)).days
            add(rows, "rating_rev_1m", (r_now - r_prev).dropna(), int(latest))
            print(f"  rating_rev_1m 窗口: {earlier} → {latest} (间隔 {gap_days} 天)")

    # ── 落盘（原子写）───────────────────────────────────────────────────────
    out = pd.DataFrame(rows, columns=["factor_name", "ts_code", "trade_date", "factor_value"])
    tmp = out_csv.with_name(f".{out_csv.name}.tmp.{os.getpid()}")
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(tmp, index=False)
    os.replace(tmp, out_csv)
    print(f"\n✅ {out_csv}  {len(out)} 行, {out.factor_name.nunique()} 因子, "
          f"{out.ts_code.nunique()} 只票, trade_date {sorted(out.trade_date.unique())}")
    return out


if __name__ == "__main__":
    build()
