#!/usr/bin/env python3
"""Materialize V7 Pure-PIT Factors (pit.*) into SZ81 Unified FactorStore.

Writes bi-weekly (M15 + ME) long-parquet files under /data/fmdata/store/factors/pit_v7/
using 100% live gfclaw market/fundamental/membership data with zero static CSV dependency:
  - pit.shareholder_yield_gov  : Composite of net buyback yield + 365d PIT dividend yield YoY chg (V7 Adopted)
  - pit.csi300_rebal_tilt      : Causal May/Nov CSI300 rebalance predictor (+1 add, -1 del) (V7 Adopted)
  - pit.cons_eps_rev_60d       : FTTM rolling consensus 60-calendar-day EPS/NP revision (V7 Priority Reserve)
  - pit.div_yield_chg_pit      : Trailing 365d corp_dividend_event DPS / close YoY change
  - pit.treasury_buyback_yield : fdm_balance_core treasury_share_deduction_amt YoY delta / full MV
  - pit.share_shrink_yoy       : eq_derivative_daily -(total_share_qty_t / total_share_qty_{t-365d} - 1)
  - pit.net_buyback_yield      : Cancellation-invariant treasury_buyback_yield + share_shrink_yoy
  - pit.aog_pead_event         : Earnings announcement overnight excess open gap (event window)
  - pit.sue_ded_np             : Causal single-quarter split deducted net profit SUE (Stage 1 eliminated control)

Cross-sectional standardisation scope (2026-12-06, SZ3-104): the two z-scored factors, pit.sue_ded_np and
pit.shareholder_yield_gov, are standardised the way the research line defined them - CSI1800 members within the
CSI1800 cross-section, every other stock on the full all-A cross-section. Widening the cross-section from the
1,800 index members to all A (SZ3-099) silently turned both into "all-A z-scores", which is not the factor the
V7..V12 research validated (CSI300 monthly IC 0.0235 -> 0.0142).

Strictly excludes repurchase_raw_flag (snapshot table with look-ahead risk).
Supports --full (rebuild all completed dates; default start 2018-01 unless --start-ym given)
and default incremental mode (start 2021-01; computes only newly completed M15/ME dates with
keep="first" immutable history freeze).
"""
from __future__ import annotations

import argparse
import calendar
import ctypes
import gc
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

os.environ.setdefault("OMP_NUM_THREADS", "1")
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("MKL_NUM_THREADS", "1")
os.environ.setdefault("NUMEXPR_NUM_THREADS", "1")

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

GF_ROOT = Path(os.environ.get("GFCLAW_ROOT", "/data/gfclaw/local_market_data"))
PIT_DIR = Path(os.environ.get("PIT_V7_DIR", "/data/fmdata/store/factors/pit_v7"))
CATALOG_BUILDER = Path("/data/fmdata/store/scripts/build_factor_catalog.py")

PIT_SCHEMA = pa.schema([
    ("trade_date", pa.int32()),
    ("ym", pa.int32()),
    ("period_type", pa.string()),
    ("ts_code", pa.string()),
    ("value", pa.float64()),
])

FACTOR_SPECS = [
    ("shareholder_yield_gov", "股东回报治理复合(V7采纳)", "V7_ADOPTED"),
    ("csi300_rebal_tilt", "沪深300调仓预测倾斜(V7采纳)", "V7_ADOPTED"),
    ("cons_eps_rev_60d", "FTTM一致预期60日上修(储备)", "RESERVE_PRIORITY"),
    ("div_yield_chg_pit", "PIT股息率同比变化", "SUB_GOV"),
    ("treasury_buyback_yield", "库存股回购变动/市值", "SUB_GOV"),
    ("share_shrink_yoy", "总股本一年收缩率", "SUB_GOV"),
    ("net_buyback_yield", "净回购+缩股收益率", "SUB_GOV"),
    ("aog_pead_event", "财报次日跳空缺口事件", "RESEARCH_CONTROL"),
    ("sue_ded_np", "单季扣非净利润SUE(对照)", "RESEARCH_ELIMINATED"),
]
FACTOR_NAMES = [f for f, _, _ in FACTOR_SPECS]

T0 = time.time()
PEAK_RSS_MB = 0.0
_LIBC = None
try:
    _LIBC = ctypes.CDLL("libc.so.6")
except Exception:
    _LIBC = None


def _proc_mem_mb() -> tuple[float, float]:
    rss, hwm = -1.0, -1.0
    try:
        with open("/proc/self/status") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) / 1024.0
                elif line.startswith("VmHWM:"):
                    hwm = int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return rss, hwm


def log(msg: str) -> None:
    global PEAK_RSS_MB
    rss, hwm = _proc_mem_mb()
    PEAK_RSS_MB = max(PEAK_RSS_MB, rss, hwm)
    print(f"[{time.time() - T0:6.1f}s | RSS={rss:.0f}MB | Peak={PEAK_RSS_MB:.0f}MB] {msg}", flush=True)


def release_mem() -> None:
    gc.collect()
    try:
        pa.default_memory_pool().release_unused()
    except Exception:
        pass
    if _LIBC is not None:
        try:
            _LIBC.malloc_trim(0)
        except Exception:
            pass


def read_pq_filtered(
    path: Path | str,
    cols: list[str],
    code_pa: pa.Array | None = None,
    eq_col: str | None = None,
    eq_val: str | None = None,
) -> pd.DataFrame:
    """Read Parquet with Arrow C++ predicate pushdown before converting to Pandas."""
    tbl = pq.read_table(path, columns=cols)
    mask = None
    if eq_col is not None and eq_val is not None and eq_col in tbl.column_names:
        mask = pc.equal(tbl[eq_col], eq_val)
    if code_pa is not None and "ticker_id" in tbl.column_names:
        m_c = pc.is_in(tbl["ticker_id"], value_set=code_pa)
        mask = m_c if mask is None else pc.and_(mask, m_c)
    if mask is not None:
        tbl = tbl.filter(mask)
    df = tbl.to_pandas()
    del tbl
    return df


def read_gfclaw_range(
    table: str,
    cols: list[str],
    start_ym: str,
    end_ym: str,
    code_set: set[str] | None = None,
    row_filter=None,
    eq_col: str | None = None,
    eq_val: str | None = None,
) -> pd.DataFrame:
    """Stream gfclaw parquet partitions by period with column projection & immediate filtering.

    2026-12-14 fail-closed：不再吞所有异常。分区文件不存在（FileNotFoundError）才跳过；
    已存在但读不了的损坏 Parquet 显式抛 RuntimeError —— 静默 continue 会把该分区当成
    「没有分红/回购」，0 值随后被冻结成不可变历史（台账 Batch2A）。
    """
    base = GF_ROOT / table
    frames = []
    code_pa = pa.array(sorted(code_set)) if code_set is not None else None
    for i_p, p in enumerate(sorted(base.glob("period=*/part-*.parquet"))):
        pname = p.parent.name.replace("period=", "")
        if pname == "undated":
            continue
        if pname.startswith("pre2020"):
            if start_ym >= "2020-01":
                continue
        elif pname < start_ym or pname > end_ym:
            continue
        try:
            avail = set(pq.read_schema(p).names)
        except FileNotFoundError:
            continue
        except Exception as e:
            raise RuntimeError(f"gfclaw 分区损坏不可读: {p}: {e}") from e
        use = [c for c in cols if c in avail]
        if not use:
            continue
        try:
            df_p = read_pq_filtered(p, use, code_pa=code_pa, eq_col=eq_col, eq_val=eq_val)
        except FileNotFoundError:
            continue
        except Exception as e:
            raise RuntimeError(f"gfclaw 分区损坏不可读: {p}: {e}") from e
        if row_filter is not None and not df_p.empty:
            df_p = row_filter(df_p)
        if not df_p.empty:
            frames.append(df_p)
        if (i_p + 1) % 16 == 0:
            release_mem()
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=cols)


def zscore_vec(x: np.ndarray) -> np.ndarray:
    arr = np.asarray(x, dtype=float)
    mask = np.isfinite(arr)
    if mask.sum() < 5:
        return np.zeros_like(arr)
    med = np.median(arr[mask])
    mad = np.median(np.abs(arr[mask] - med))
    if np.isfinite(mad) and mad > 0:
        arr = np.clip(arr, med - 3.0 * 1.4826 * mad, med + 3.0 * 1.4826 * mad)
    mu = float(np.nanmean(arr[mask]))
    sd = float(np.nanstd(arr[mask]))
    if not np.isfinite(sd) or sd <= 1e-8:
        return np.zeros_like(arr)
    out = np.where(mask, (arr - mu) / sd, 0.0)
    return np.clip(out, -3.5, 3.5)


def csi1800_mask(codes: list[str], members: set[str]) -> np.ndarray:
    """哪些股票是（当天的）中证 1800 成分股。"""
    return np.fromiter((c in members for c in codes), dtype=bool, count=len(codes))


def zscore_scoped(x: np.ndarray, in_scope: np.ndarray) -> np.ndarray:
    """带截面标准化的因子按研究线的口径做：指数成分股（中证 1800）自己成一个截面，截面里其余股票用全截面的标准化值。

    研究线（V7 第一阶段审计、V7～V12 各版回测）用的股票池是中证 1800 成分股；因子库 2026-11-30 以前的历史值也是
    成分股在成分股里标准化、其余股票在全 A 里标准化（2026-12-06 抽 6 个锚点逐格对过，再拿 140 个锚点和研究线信号
    逐期对过，排序完全一致）。2026-12-06 上午截面股票池从 1,800 只成分股扩成全 A 以后，sue_ded_np、
    shareholder_yield_gov 这两条带截面标准化的因子被连带改成了「全 A 里标准化」，和研究线验证过的不是同一个因子
    （中证 300 里月度 IC 0.0235 掉到 0.0142；台账 SZ3-104）。x 是全截面上的原值，in_scope 标出哪些是成分股。"""
    arr = np.asarray(x, dtype=float)
    m = np.asarray(in_scope, dtype=bool)
    out = zscore_vec(arr)
    if m.any() and not m.all():
        out[m] = zscore_vec(arr[m])
    return out


def calendar_anchors_for_month(ym: str) -> tuple[str | None, str | None]:
    """统一交易日历里这个月真实的月中(M15)/月末(ME)交易日 ('YYYYMMDD','YYYYMMDD')；日历不可用返回 (None, None)。"""
    try:
        if "/home/ubuntu/fmdata/store/scripts" not in sys.path:
            sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
        import trade_calendar  # noqa: WPS433 (懒加载; 测试环境可 stub)
        y, m = int(ym[:4]), int(ym[5:7])
        last = f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}"
        days = [str(d).replace("-", "") for d in
                trade_calendar.trading_days("A_SHARE", f"{y}-{m:02d}-01", last)]
        if not days:
            return None, None
        m15 = [d for d in days if int(d[6:8]) <= 15]
        return (m15[-1] if m15 else None, days[-1])
    except Exception:
        return None, None


def resolve_start_ym(start_ym: str | None, full: bool) -> str:
    """--start-ym 未显式给时的回退：增量=2021-01（保持向后兼容），--full=2018-01。

    旧版 --start-ym 写死 "2021-01"，--full 全量重建时会把 2018–2020 三年历史删掉只重物化 2021 起。"""
    if start_ym:
        return start_ym
    return "2018-01" if full else "2021-01"


def scan_completed_biweekly_dates(end_ym_limit: str | None = None, start_ym_limit: str = "2021-01") -> tuple[list[dict], dict[str, str]]:
    """Scan eq_quote_daily partitions for all A-share trading days and completed M15/ME anchors."""
    td_set: set[str] = set()
    scan_lo = f"{int(start_ym_limit[:4]) - 1}-01"
    base = GF_ROOT / "eq_quote_daily"
    for i_p, p in enumerate(sorted(base.glob("period=*/part-*.parquet"))):
        pname = p.parent.name.replace("period=", "")
        if pname == "undated" or pname.startswith("pre2020") or pname < scan_lo:
            continue
        if end_ym_limit is not None and pname > end_ym_limit:
            continue
        tbl = pq.read_table(p, columns=["mark_day"])
        mds = pd.to_datetime(tbl["mark_day"].to_pandas(), errors="coerce").dropna().dt.strftime("%Y%m%d").unique()
        td_set.update(mds.tolist())
        del tbl
        if (i_p + 1) % 24 == 0:
            release_mem()

    if not td_set:
        raise RuntimeError("No trading days found in gfclaw eq_quote_daily >= 2020-01")

    all_tds = sorted(td_set)
    max_td = all_tds[-1]
    today_cst = datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")

    tds_by_ym: dict[str, list[str]] = {}
    for td in all_tds:
        ym = f"{td[:4]}-{td[4:6]}"
        tds_by_ym.setdefault(ym, []).append(td)

    mids_all: dict[str, str] = {}
    completed: list[dict] = []
    for ym in sorted(tds_by_ym):
        tds_m = tds_by_ym[ym]
        m15_cands = [t for t in tds_m if int(t[6:8]) <= 15]
        if m15_cands:
            mids_all[ym] = m15_cands[-1]
        if ym < start_ym_limit:
            continue
        ym_c = ym.replace("-", "")
        ym_int = int(ym_c)
        # 统一交易日历里这个月真实的月中/月末交易日；日历读不到时为 None（无缝回退原逻辑）
        cal_m15, cal_me = calendar_anchors_for_month(ym)

        # Completed M15: later day >= 16 exists in market bars OR later month exists OR CST clock passed 16th of month
        if m15_cands:
            td_m15 = m15_cands[-1]
            m15_done = (
                max_td[:6] > ym_c
                or (max_td[:6] == ym_c and int(max_td[6:8]) >= 16)
                or today_cst[:6] > ym_c
                or (today_cst[:6] == ym_c and int(today_cst[6:8]) >= 16 and td_m15 <= max_td)
            )
            # gfclaw 分区比日历晚 1 天时（还没出月中最后一个交易日），会把前一天冻成 M15 —— 等到齐再判完成
            if m15_done and cal_m15 is not None and td_m15 != cal_m15:
                m15_done = False
            if m15_done:
                completed.append({"td": td_m15, "ym": ym, "ym_int": ym_int, "period_type": "M15"})

        # Completed ME: strictly later month exists in market bars OR CST clock rolled into next month
        td_me = tds_m[-1]
        me_done = max_td[:6] > ym_c or today_cst[:6] > ym_c
        # gfclaw 晚 1 天时会把倒数第二个交易日冻成 ME，次日再追加真正的 ME → 同月重复 ts_code；
        # 只有行情里已有日历真实月末交易日才判完成
        if me_done and cal_me is not None and td_me != cal_me:
            me_done = False
        if me_done:
            completed.append({"td": td_me, "ym": ym, "ym_int": ym_int, "period_type": "ME"})

    completed.sort(key=lambda x: x["td"])
    return completed, mids_all


def cross_section_universe(td: str) -> list[str]:
    """截面股票池取当月首日至锚点日已有行情的证券，不提前引入下半月新股。
    研究线物化的 213 期用的就是这个口径（2026-12-06 逐期对账：可比的 212 期里 211 期完全相等，另一期差 1 只）。
    原先这里放的是沪深 300 + 中证 500 + 中证 1000 的在役成员（恒为 1,800 只），cron 第一次真追加新的一期
    （2026-12-02 追加 11-30）就只写出 1,800 行、缺 3,782 只（SZ3-099）。分区读不到就报错，不退回 1,800。"""
    ym = f"{td[:4]}-{td[4:6]}"
    codes: set[str] = set()
    for p in sorted((GF_ROOT / "eq_quote_daily").glob(f"period={ym}/part-*.parquet")):
        t = pq.ParquetFile(p).read(columns=["ticker_id", "mark_day"], use_threads=False)
        dates = pc.strftime(pc.cast(t["mark_day"], pa.date32()), format="%Y%m%d")
        mask = pc.and_(pc.greater_equal(dates, td[:6]+"01"), pc.less_equal(dates, td))
        codes.update(pc.unique(t["ticker_id"].filter(mask)).to_pylist())
    codes.discard(None)
    if not codes:
        raise RuntimeError(f"{td}: eq_quote_daily period={ym} 里一个股票都没有，截面股票池无从确定")
    return sorted(codes)


def load_pit_universes(
    target_tds: list[str],
) -> tuple[dict[str, list[str]], dict[str, set[str]], set[str], dict[str, set[str]]]:
    """截面股票池（每天：当月行情分区里出现过的全部股票）、当天的沪深 300 成分、股票并集、当天的中证 1800 成分，
    后两样读 idx_member_event 的在役区间。中证 1800 成分只用来给带截面标准化的两条因子定截面（zscore_scoped）。"""
    df = pq.read_table(
        GF_ROOT / "idx_member_event/snapshot/part-current.parquet",
        columns=["bench_id", "ticker_id", "active_from", "active_to"],
    ).to_pandas()
    df = df[df["bench_id"].isin(["000300.SH", "000905.SH", "000852.SH"])].copy()
    df["af"] = pd.to_datetime(df["active_from"], errors="coerce").dt.date
    df["at"] = pd.to_datetime(df["active_to"], errors="coerce").dt.date

    univ_1800: dict[str, list[str]] = {}
    csi300_set: dict[str, set[str]] = {}
    csi1800_set: dict[str, set[str]] = {}
    all_codes: set[str] = set()
    for td in target_tds:
        d = datetime.strptime(td, "%Y%m%d").date()
        act = df[(df["af"] <= d) & (df["at"].isna() | (df["at"] >= d))]
        sizes = act.groupby("bench_id").ticker_id.nunique().to_dict()
        if sizes != {"000300.SH": 300, "000905.SH": 500, "000852.SH": 1000} or act.ticker_id.nunique() != 1800:
            raise RuntimeError(f"{td}: 成分区间异常 {sizes}, 拒绝冻结")
        c300 = set(act.loc[act["bench_id"] == "000300.SH", "ticker_id"].tolist())
        csi1800_set[td] = set(act["ticker_id"].tolist())
        univ_1800[td] = cross_section_universe(td)
        csi300_set[td] = c300
        all_codes.update(univ_1800[td])
    del df
    release_mem()
    return univ_1800, csi300_set, all_codes, csi1800_set


def compute_csi300_rebal_tilt(
    todo_items: list[dict],
    univ_1800: dict[str, list[str]],
    csi300_set: dict[str, set[str]],
    mids_all: dict[str, str],
) -> dict[str, pd.Series]:
    """Causal May/Nov CSI300 semi-annual rebalance predictor (+1 add, -1 del)."""
    eval_items = [x for x in todo_items if x["td"][4:6] in ("05", "11")]
    eval_tds = sorted({x["td"] for x in eval_items})
    out: dict[str, pd.Series] = {}
    if not eval_tds:
        for x in todo_items:
            td = x["td"]
            out[td] = pd.Series(0.0, index=univ_1800[td], dtype="float64")
        return out

    log(f"Computing pit.csi300_rebal_tilt for {len(eval_tds)} May/Nov date(s)...")
    min_ev_dt = pd.Timestamp(f"{min(eval_tds)[:4]}-{min(eval_tds)[4:6]}-{min(eval_tds)[6:8]}")
    max_ev_dt = pd.Timestamp(f"{max(eval_tds)[:4]}-{max(eval_tds)[4:6]}-{max(eval_tds)[6:8]}")
    start_ym = (min_ev_dt - pd.Timedelta(days=430)).strftime("%Y-%m")
    end_ym = max_ev_dt.strftime("%Y-%m")

    prof = pq.read_table(
        GF_ROOT / "eq_security_profile/snapshot/part-current.parquet",
        columns=["ticker_id", "debut_day"],
    ).to_pandas()
    prof = prof[prof["ticker_id"].str.endswith((".SH", ".SZ")) & ~prof["ticker_id"].str.startswith("A")]
    prof["debut_ymd"] = pd.to_datetime(prof["debut_day"], errors="coerce").dt.strftime("%Y%m%d")
    debut_map = prof.drop_duplicates("ticker_id").set_index("ticker_id")["debut_ymd"].to_dict()
    all_a_set = set(debut_map.keys())
    del prof

    st_df = read_gfclaw_range("eq_st_event", ["ticker_id", "active_from", "active_to"], "1995-01", end_ym, code_set=all_a_set)
    if not st_df.empty:
        st_df["af"] = pd.to_datetime(st_df["active_from"], errors="coerce").dt.strftime("%Y%m%d").fillna("00000000")
        st_df["at"] = pd.to_datetime(st_df["active_to"], errors="coerce").dt.strftime("%Y%m%d").fillna("99999999")
    release_mem()

    all_yms_q = [p.strftime("%Y-%m") for p in pd.period_range(start_ym, end_ym, freq="M")]
    slots = []
    for ym in all_yms_q:
        slots.append(f"{ym}_H1")
        slots.append(f"{ym}_H2")
    slot_idx_map = {s: i for i, s in enumerate(slots)}

    all_a_pa = pa.array(sorted(all_a_set))
    q_slot_agg: dict[str, pd.DataFrame] = {}
    trading_tds: set[str] = set()
    for i_p, p_pq in enumerate(sorted((GF_ROOT / "eq_quote_daily").glob("period=*/part-*.parquet"))):
        pname = p_pq.parent.name.replace("period=", "")
        if pname < start_ym or pname > end_ym or pname == "undated":
            continue
        df_p = read_pq_filtered(p_pq, ["ticker_id", "mark_day", "deal_cash_sum"], code_pa=all_a_pa)
        if df_p.empty:
            continue
        df_p["td"] = pd.to_datetime(df_p["mark_day"]).dt.strftime("%Y%m%d")
        trading_tds.update(df_p["td"].unique().tolist())
        df_p["amt"] = pd.to_numeric(df_p["deal_cash_sum"], errors="coerce")
        df_p = df_p[df_p["amt"] > 0].drop_duplicates(["ticker_id", "td"], keep="last")
        if df_p.empty:
            continue
        m_cut = mids_all.get(pname, pname.replace("-", "") + "15")
        df_p["half_tag"] = np.where(df_p["td"] <= m_cut, "_H1", "_H2")
        for htag, g in df_p.groupby("half_tag"):
            agg = g.groupby("ticker_id")["amt"].agg(["sum", "count"])
            agg["sum"] = agg["sum"].astype("float64")
            agg["count"] = agg["count"].astype("int32")
            q_slot_agg[pname + htag] = agg
        del df_p
        if (i_p + 1) % 12 == 0:
            release_mem()
    release_mem()

    d_slot_agg: dict[str, pd.DataFrame] = {}
    for i_p, p_pq in enumerate(sorted((GF_ROOT / "eq_derivative_daily").glob("period=*/part-*.parquet"))):
        pname = p_pq.parent.name.replace("period=", "")
        if pname < start_ym or pname > end_ym or pname == "undated":
            continue
        df_p = read_pq_filtered(p_pq, ["ticker_id", "mark_day", "full_size_value"], code_pa=all_a_pa)
        if df_p.empty:
            continue
        df_p["td"] = pd.to_datetime(df_p["mark_day"]).dt.strftime("%Y%m%d")
        df_p = df_p[df_p["td"].isin(trading_tds)]
        df_p["mv"] = pd.to_numeric(df_p["full_size_value"], errors="coerce")
        df_p = df_p[df_p["mv"] > 0].drop_duplicates(["ticker_id", "td"], keep="last")
        if df_p.empty:
            continue
        m_cut = mids_all.get(pname, pname.replace("-", "") + "15")
        df_p["half_tag"] = np.where(df_p["td"] <= m_cut, "_H1", "_H2")
        for htag, g in df_p.groupby("half_tag"):
            agg = g.groupby("ticker_id")["mv"].agg(["sum", "count"])
            agg["sum"] = agg["sum"].astype("float64")
            agg["count"] = agg["count"].astype("int32")
            d_slot_agg[pname + htag] = agg
        del df_p
        if (i_p + 1) % 12 == 0:
            release_mem()
    del trading_tds, all_a_pa
    release_mem()

    pred_adds_by_td: dict[str, set[str]] = {}
    pred_dels_by_td: dict[str, set[str]] = {}
    for item in eval_items:
        td, ym, pt = item["td"], item["ym"], item["period_type"]
        end_slot = f"{ym}_H1" if pt == "M15" else f"{ym}_H2"
        if end_slot not in slot_idx_map:
            pred_adds_by_td[td], pred_dels_by_td[td] = set(), set()
            continue
        end_i = slot_idx_map[end_slot]
        win_slots = slots[max(0, end_i - 23) : end_i + 1]
        q_frames = [q_slot_agg[s] for s in win_slots if s in q_slot_agg]
        d_frames = [d_slot_agg[s] for s in win_slots if s in d_slot_agg]
        if not q_frames or not d_frames:
            pred_adds_by_td[td], pred_dels_by_td[td] = set(), set()
            continue

        qt = pd.concat(q_frames).groupby(level=0).sum()
        qt = qt[qt["count"] >= 60]
        adv_s = (qt["sum"] / qt["count"]).dropna()

        dt_agg = pd.concat(d_frames).groupby(level=0).sum()
        dt_agg = dt_agg[dt_agg["count"] >= 60]
        mv_s = (dt_agg["sum"] / dt_agg["count"]).dropna()

        common = adv_s.index.intersection(mv_s.index)
        if len(common) < 400:
            pred_adds_by_td[td], pred_dels_by_td[td] = set(), set()
            continue

        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")
        cut_1y = (td_dt - pd.Timedelta(days=365)).strftime("%Y%m%d")
        cut_3m = (td_dt - pd.Timedelta(days=90)).strftime("%Y%m%d")

        st_active = set()
        if not st_df.empty:
            st_active = set(st_df[(st_df["af"] <= td) & (st_df["at"] >= td)]["ticker_id"])

        mv_common = mv_s.loc[common].sort_values(ascending=False)
        top30_cutoff = float(mv_common.iloc[29]) if len(mv_common) >= 30 else np.inf

        eligible = []
        for c in common:
            if c in st_active:
                continue
            deb = debut_map.get(c)
            if not deb:
                continue
            if deb <= cut_1y:
                eligible.append(c)
            elif deb <= cut_3m and float(mv_s.loc[c]) >= top30_cutoff:
                eligible.append(c)

        if len(eligible) < 400:
            pred_adds_by_td[td], pred_dels_by_td[td] = set(), set()
            continue

        adv_el = adv_s.loc[eligible]
        liq_cut = float(adv_el.quantile(0.50))
        liq_pool = adv_el[adv_el >= liq_cut].index
        mv_ranked = mv_s.loc[liq_pool].sort_values(ascending=False).index.tolist()
        rank_map = {c: r + 1 for r, c in enumerate(mv_ranked)}

        cur_300 = csi300_set.get(td, set())
        prio_add = [c for c in mv_ranked[:240] if c not in cur_300]
        keep_360 = [c for c in cur_300 if rank_map.get(c, 99999) <= 360]
        buf_add = [c for c in mv_ranked[240:360] if c not in cur_300]
        out_360 = sorted([c for c in cur_300 if rank_map.get(c, 99999) > 360], key=lambda c: rank_map.get(c, 99999))

        target = set(keep_360)
        n_adds = 0
        for c in prio_add:
            if len(target) < 300 or n_adds < 30:
                if c not in target:
                    target.add(c)
                    n_adds += 1
            if n_adds >= 30:
                break
        for c in buf_add:
            if len(target) >= 300 or n_adds >= 30:
                break
            if c not in target:
                target.add(c)
                n_adds += 1
        for c in out_360:
            if len(target) >= 300:
                break
            target.add(c)
        if len(target) > 300:
            target = set(sorted(target, key=lambda c: rank_map.get(c, 99999))[:300])

        pred_add = target - cur_300
        pred_del = cur_300 - target
        if len(pred_add) > 30:
            pred_add = set(sorted(pred_add, key=lambda c: rank_map.get(c, 99999))[:30])
        if len(pred_del) > 30:
            pred_del = set(sorted(pred_del, key=lambda c: rank_map.get(c, 99999), reverse=True)[:30])
        pred_adds_by_td[td] = pred_add
        pred_dels_by_td[td] = pred_del

    del q_slot_agg, d_slot_agg, st_df
    release_mem()

    for x in todo_items:
        td = x["td"]
        codes = univ_1800[td]
        if td in pred_adds_by_td:
            pa_s, pd_s = pred_adds_by_td[td], pred_dels_by_td[td]
            vals = [1.0 if c in pa_s else (-1.0 if c in pd_s else 0.0) for c in codes]
            out[td] = pd.Series(vals, index=codes, dtype="float64")
        else:
            out[td] = pd.Series(0.0, index=codes, dtype="float64")
    return out


def stream_quote_and_gap(
    todo_items: list[dict],
    univ_1800: dict[str, list[str]],
    all_codes: set[str],
) -> tuple[dict[str, pd.Series], pd.DataFrame]:
    """Stream eq_quote_daily & idx_benchmark_quote_daily for raw_close_by_td and excess overnight gap."""
    min_td = min(x["td"] for x in todo_items)
    max_td = max(x["td"] for x in todo_items)
    min_dt = pd.Timestamp(f"{min_td[:4]}-{min_td[4:6]}-{min_td[6:8]}")
    q_start_ym = (min_dt - pd.Timedelta(days=75)).strftime("%Y-%m")
    q_end_ym = f"{max_td[:4]}-{max_td[4:6]}"
    all_codes_sorted = sorted(all_codes)

    log(f"Streaming 000300.SH open gap & eq_quote_daily ({q_start_ym}..{q_end_ym})...")
    hs_df = read_gfclaw_range(
        "idx_benchmark_quote_daily",
        ["bench_id", "mark_day", "day_first_px", "day_last_px"],
        q_start_ym, q_end_ym,
        eq_col="bench_id", eq_val="000300.SH",
    )
    hs_df["td"] = pd.to_datetime(hs_df["mark_day"], errors="coerce").dt.strftime("%Y%m%d")
    hs_df = hs_df.dropna(subset=["td"]).sort_values("td").drop_duplicates("td", keep="last")
    hs_o = pd.to_numeric(hs_df["day_first_px"], errors="coerce")
    hs_c_prev = pd.to_numeric(hs_df["day_last_px"], errors="coerce").shift(1)
    hs_gap = ((hs_o / hs_c_prev.where(hs_c_prev > 0)) - 1.0).clip(-0.12, 0.12)
    hs_open_gap = pd.Series(hs_gap.to_numpy(dtype=float), index=hs_df["td"].tolist())
    del hs_df

    need_raw_tds = {x["td"] for x in todo_items}
    raw_close_by_td: dict[str, pd.Series] = {}
    gap_frames: list[pd.DataFrame] = []
    prev_adj_c: pd.Series | None = None
    code_pa = pa.array(all_codes_sorted)

    for i_p, p_pq in enumerate(sorted((GF_ROOT / "eq_quote_daily").glob("period=*/part-*.parquet"))):
        pname = p_pq.parent.name.replace("period=", "")
        if pname < q_start_ym or pname > q_end_ym or pname == "undated":
            continue
        df_p = read_pq_filtered(
            p_pq, ["ticker_id", "mark_day", "restated_first_px", "restated_last_px", "day_last_px"], code_pa=code_pa
        )
        if df_p.empty:
            continue
        df_p["td"] = pd.to_datetime(df_p["mark_day"]).dt.strftime("%Y%m%d")
        df_p = df_p.drop(columns=["mark_day"]).drop_duplicates(["ticker_id", "td"], keep="last")
        for c in ["restated_first_px", "restated_last_px", "day_last_px"]:
            df_p[c] = pd.to_numeric(df_p[c], errors="coerce").astype("float32")

        sub_raw = df_p[df_p["td"].isin(need_raw_tds)]
        for td_r, grp_r in sub_raw.groupby("td"):
            codes_r = univ_1800[td_r]
            raw_close_by_td[td_r] = grp_r.set_index("ticker_id")["day_last_px"].reindex(codes_r).astype("float64")

        adj_c_m = df_p.pivot(index="td", columns="ticker_id", values="restated_last_px").reindex(columns=all_codes_sorted).sort_index().astype("float32")
        adj_o_m = df_p.pivot(index="td", columns="ticker_id", values="restated_first_px").reindex_like(adj_c_m).astype("float32")

        prev_m = adj_c_m.shift(1)
        if prev_adj_c is not None and not adj_c_m.empty:
            prev_m.iloc[0] = prev_adj_c
        if not adj_c_m.empty:
            prev_adj_c = adj_c_m.iloc[-1].copy()

        raw_gap_m = (adj_o_m / prev_m.where(prev_m > 0) - 1.0).where((adj_o_m > 0) & (prev_m > 0)).clip(-0.22, 0.22)
        hs_gap_m = hs_open_gap.reindex(raw_gap_m.index).fillna(0.0).to_numpy(dtype="float32")[:, None]
        gap_frames.append((raw_gap_m - hs_gap_m).astype("float32"))
        del df_p, adj_c_m, adj_o_m, prev_m, raw_gap_m
        if (i_p + 1) % 12 == 0:
            release_mem()
    del code_pa, prev_adj_c
    release_mem()

    gap_d = pd.concat(gap_frames).sort_index().astype("float32") if gap_frames else pd.DataFrame(columns=all_codes_sorted)
    del gap_frames
    release_mem()
    return raw_close_by_td, gap_d


def compute_sue_and_aog_event(
    todo_items: list[dict],
    univ_1800: dict[str, list[str]],
    code_set: set[str],
    gap_d: pd.DataFrame,
    csi1800_set: dict[str, set[str]],
) -> tuple[dict[str, pd.Series], dict[str, pd.Series]]:
    """Compute pure-PIT SUE (single-quarter split) and AOG event signal."""
    min_td = min(x["td"] for x in todo_items)
    max_td = max(x["td"] for x in todo_items)
    min_dt = pd.Timestamp(f"{min_td[:4]}-{min_td[4:6]}-{min_td[6:8]}")
    end_ym = f"{max_td[:4]}-{max_td[4:6]}"
    # 2020-12 及以后的锚点，取数窗口照研究线原稿（stage1_signal_audit.py：指标表从 2017-01 起、快报和预告从 2020-01 起，
    # 不读 2020 年以前的分区）。原先按「最早锚点所在年往前 4 年 / 往前 460 天」取，窗口比研究线窄（或读进了 2020 年
    # 以前的分区）时，少数报表稀疏的股票 SUE 原值会不一样，整条截面标准化后跟着偏一点。2026-12-06 实测：照研究线取，
    # 修好的脚本算出来的 SUE 和研究线原稿今天重跑的信号逐格相等（台账 SZ3-104）。更早的锚点库里是另一段物化、
    # cron 也不会再碰，这里不动它们的窗口。快报 / 预告的起点不能改成「锚点往前 460 天」：表里有少数带远期截止日的
    # 预告（如 601399.SH 2020-05-30 发布、截止日 2022-12-31），研究线的窗口读得到、窄窗口读不到，2022～2023 年
    # 二到四月的 8 个锚点上 SUE 就会跟着差一点（库里历史值和研究线一致）。
    if min_td >= "20201201":
        ind_start_ym = "2017-01"
        fb_start_ym = "2020-01"     # 必须和研究线一样从 2020-01 读到底，见上
    else:
        ind_start_ym = f"{min_dt.year - 4}-01"
        fb_start_ym = (min_dt - pd.Timedelta(days=460)).strftime("%Y-%m")
    ann_min_cut = (min_dt - pd.Timedelta(days=60)).strftime("%Y%m%d")

    log(f"Loading SUE/AOG fundamentals (ind {ind_start_ym}..{end_ym}, fb {fb_start_ym}..{end_ym})...")
    ind = read_gfclaw_range(
        "fdm_indicator_core",
        ["ticker_id", "post_day", "cutoff_day", "scope_tag", "net_profit_ded_nr_amt"],
        ind_start_ym, end_ym, code_set=code_set,
        row_filter=lambda d: d[d["scope_tag"].astype(str) == "合并报表"] if "scope_tag" in d.columns else d,
    )
    ind["pday"] = pd.to_datetime(ind["post_day"], errors="coerce").dt.strftime("%Y%m%d")
    ind["cday"] = pd.to_datetime(ind["cutoff_day"], errors="coerce").dt.strftime("%Y%m%d")
    ind["np_cum"] = pd.to_numeric(ind["net_profit_ded_nr_amt"], errors="coerce")
    ind = ind.dropna(subset=["pday", "cday", "np_cum"]).copy()
    ind["qtag"] = ind["cday"].str[4:8]
    ind = ind[ind["qtag"].isin(["0331", "0630", "0930", "1231"])].copy()
    ind["yr"] = ind["cday"].str[:4].astype(int)
    ind = ind.sort_values("pday")[["ticker_id", "pday", "cday", "yr", "qtag", "np_cum"]]

    exp = read_gfclaw_range(
        "fdm_profit_express",
        ["ticker_id", "post_day", "cutoff_day", "net_profit_ded_yoy", "net_profit_parent_amt", "prior_year_net_profit_parent_amt"],
        fb_start_ym, end_ym, code_set=code_set,
    )
    exp["pday"] = pd.to_datetime(exp["post_day"], errors="coerce").dt.strftime("%Y%m%d")
    exp["cday"] = pd.to_datetime(exp["cutoff_day"], errors="coerce").dt.strftime("%Y%m%d")
    ded_yoy = pd.to_numeric(exp.get("net_profit_ded_yoy"), errors="coerce") / 100.0
    np_cur = pd.to_numeric(exp.get("net_profit_parent_amt"), errors="coerce")
    np_pri = pd.to_numeric(exp.get("prior_year_net_profit_parent_amt"), errors="coerce")
    calc_yoy = (np_cur - np_pri) / np.maximum(np.abs(np_pri), 1e6)
    exp["yoy_fb"] = ded_yoy.where(ded_yoy.notna(), calc_yoy).clip(-3.0, 3.0)
    exp = exp.dropna(subset=["pday", "cday"]).sort_values("pday")[["ticker_id", "pday", "cday", "yoy_fb"]]

    ntc = read_gfclaw_range(
        "fdm_profit_notice",
        ["ticker_id", "alert_day", "cutoff_day", "profit_change_min_pct", "profit_change_max_pct",
         "net_profit_ded_change_min_pct", "net_profit_ded_change_max_pct"],
        fb_start_ym, end_ym, code_set=code_set,
    )
    ntc["pday"] = pd.to_datetime(ntc["alert_day"], errors="coerce").dt.strftime("%Y%m%d")
    ntc["cday"] = pd.to_datetime(ntc["cutoff_day"], errors="coerce").dt.strftime("%Y%m%d")
    dmin = pd.to_numeric(ntc.get("net_profit_ded_change_min_pct"), errors="coerce")
    dmax = pd.to_numeric(ntc.get("net_profit_ded_change_max_pct"), errors="coerce")
    pmin = pd.to_numeric(ntc.get("profit_change_min_pct"), errors="coerce")
    pmax = pd.to_numeric(ntc.get("profit_change_max_pct"), errors="coerce")
    ded_mid = 0.5 * (dmin.fillna(dmax) + dmax.fillna(dmin)) / 100.0
    par_mid = 0.5 * (pmin.fillna(pmax) + pmax.fillna(pmin)) / 100.0
    ntc["yoy_fb"] = ded_mid.where(ded_mid.notna(), par_mid).clip(-3.0, 3.0)
    ntc = ntc.dropna(subset=["pday", "cday"]).sort_values("pday")[["ticker_id", "pday", "cday", "yoy_fb"]]

    # Part A: AOG PEAD Event
    ann_all = pd.concat([
        ind[ind["pday"] >= ann_min_cut][["ticker_id", "pday"]].rename(columns={"pday": "ann_day"}),
        exp[exp["pday"] >= ann_min_cut][["ticker_id", "pday"]].rename(columns={"pday": "ann_day"}),
        ntc[ntc["pday"] >= ann_min_cut][["ticker_id", "pday"]].rename(columns={"pday": "ann_day"}),
    ], ignore_index=True).drop_duplicates(["ticker_id", "ann_day"])

    gap_cols = set(gap_d.columns)
    ann_records = []
    for tk, grp in ann_all.groupby("ticker_id", sort=False):
        if tk not in gap_cols:
            continue
        g_s = gap_d[tk]
        valid_tds = g_s.index[g_s.notna()].to_numpy()
        if len(valid_tds) == 0:
            continue
        for aday in grp["ann_day"]:
            pos = int(np.searchsorted(valid_tds, aday, side="left"))
            if pos >= len(valid_tds):
                continue
            t_react = str(valid_tds[pos])
            gap_days = (pd.Timestamp(f"{t_react[:4]}-{t_react[4:6]}-{t_react[6:8]}")
                        - pd.Timestamp(f"{aday[:4]}-{aday[4:6]}-{aday[6:8]}")).days
            if gap_days > 10:
                continue
            ann_records.append((tk, aday, t_react, float(g_s.loc[t_react])))

    ann_ev_df = pd.DataFrame(ann_records, columns=["ticker_id", "ann_day", "t_react", "ex_gap"])
    ann_ev_df["ann_dt"] = pd.to_datetime(ann_ev_df["ann_day"], format="%Y%m%d")
    ann_ev_df = ann_ev_df.sort_values(["ann_day", "t_react"])
    del ann_all, ann_records

    aog_ev_panel: dict[str, pd.Series] = {}
    for x in todo_items:
        td = x["td"]
        codes = univ_1800[td]
        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")
        win_start = (td_dt - pd.Timedelta(days=45)).strftime("%Y%m%d")
        sub = ann_ev_df[(ann_ev_df["t_react"] <= td) & (ann_ev_df["ann_day"] >= win_start)]
        if sub.empty:
            aog_ev_panel[td] = pd.Series(np.nan, index=codes, dtype="float64")
            continue
        sub = sub.drop_duplicates("ticker_id", keep="last").copy()
        days_since = (td_dt - sub["ann_dt"]).dt.days.clip(lower=0, upper=45)
        sub["val"] = sub["ex_gap"] * np.maximum(0.0, 1.0 - days_since / 45.0)
        aog_ev_panel[td] = sub.set_index("ticker_id")["val"].reindex(codes).astype("float64")
    del ann_ev_df

    # Part B: SUE (single-quarter split inside post_day <= td)
    sue_panel: dict[str, pd.Series] = {}
    for x in todo_items:
        td = x["td"]
        codes = univ_1800[td]
        in_scope = csi1800_mask(codes, csi1800_set.get(td, set()))
        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")
        stale_cut = (td_dt - pd.Timedelta(days=420)).strftime("%Y%m%d")

        sub_i = ind[ind["pday"] <= td].drop_duplicates(["ticker_id", "cday"], keep="last").copy()
        prev_lookup = sub_i[["ticker_id", "yr", "qtag", "np_cum"]].copy()
        prev_q_inv = {"0331": "0630", "0630": "0930", "0930": "1231"}
        prev_lookup["next_qtag"] = prev_lookup["qtag"].map(prev_q_inv)
        prev_lookup = prev_lookup.dropna(subset=["next_qtag"])[
            ["ticker_id", "yr", "next_qtag", "np_cum"]
        ].rename(columns={"next_qtag": "qtag", "np_cum": "np_prev_q"})

        sub_i = sub_i.merge(prev_lookup, on=["ticker_id", "yr", "qtag"], how="left")
        sub_i["np_sq"] = np.where(sub_i["qtag"] == "0331", sub_i["np_cum"], sub_i["np_cum"] - sub_i["np_prev_q"])
        sub_i = sub_i.dropna(subset=["np_sq"])

        lag4 = sub_i[["ticker_id", "yr", "qtag", "np_sq"]].copy()
        lag4["yr"] = lag4["yr"] + 1
        lag4 = lag4.rename(columns={"np_sq": "np_sq_lag4"})
        sub_i = sub_i.merge(lag4, on=["ticker_id", "yr", "qtag"], how="inner")
        sub_i["d_np"] = sub_i["np_sq"] - sub_i["np_sq_lag4"]
        sub_i = sub_i.sort_values(["ticker_id", "cday"])

        prim_s, sq_fb_s, latest_cday_map = {}, {}, {}
        for tk, grp in sub_i.groupby("ticker_id", sort=False):
            c_last = grp["cday"].iloc[-1]
            if c_last < stale_cut:
                continue
            latest_cday_map[tk] = c_last
            d_vals = grp["d_np"].to_numpy(dtype=float)
            d_cur = d_vals[-1]
            sq_p4 = float(grp["np_sq_lag4"].iloc[-1])
            hist = d_vals[:-1][-8:]
            if len(hist) >= 4:
                sd_h = float(np.std(hist, ddof=1))
                denom = max(sd_h, 0.05 * abs(sq_p4), 1e6)
                prim_s[tk] = float(np.clip(d_cur / denom, -6.0, 6.0))
            else:
                sq_fb_s[tk] = float(np.clip(d_cur / max(abs(sq_p4), 1e6), -3.0, 3.0))

        sub_e = exp[(exp["pday"] <= td) & (exp["cday"] >= stale_cut)].drop_duplicates("ticker_id", keep="last").set_index("ticker_id")
        sub_n = ntc[(ntc["pday"] <= td) & (ntc["cday"] >= stale_cut)].drop_duplicates("ticker_id", keep="last").set_index("ticker_id")

        prim_arr = np.array([prim_s.get(c, np.nan) for c in codes], dtype=float)
        fb_arr = np.full(len(codes), np.nan, dtype=float)
        use_fb = np.zeros(len(codes), dtype=bool)
        for i, c in enumerate(codes):
            core_cd = latest_cday_map.get(c, "")
            has_e = c in sub_e.index and pd.notna(sub_e.loc[c, "yoy_fb"])
            has_n = c in sub_n.index and pd.notna(sub_n.loc[c, "yoy_fb"])
            e_cd = str(sub_e.loc[c, "cday"]) if has_e else ""
            n_cd = str(sub_n.loc[c, "cday"]) if has_n else ""
            if has_e and (not np.isfinite(prim_arr[i]) or e_cd > core_cd):
                fb_arr[i] = float(sub_e.loc[c, "yoy_fb"])
                use_fb[i] = True
            elif has_n and (not np.isfinite(prim_arr[i]) or n_cd > core_cd):
                fb_arr[i] = float(sub_n.loc[c, "yoy_fb"])
                use_fb[i] = True
            elif not np.isfinite(prim_arr[i]) and c in sq_fb_s:
                fb_arr[i] = sq_fb_s[c]
                use_fb[i] = True

        z_prim = zscore_scoped(prim_arr, in_scope)      # 成分股在成分股里标准化（研究线口径，SZ3-104）
        z_fb = zscore_scoped(fb_arr, in_scope)
        merged = np.where(use_fb, z_fb, np.where(np.isfinite(prim_arr), z_prim, np.nan))
        sue_panel[td] = pd.Series(merged, index=codes, dtype="float64")

    del ind, exp, ntc
    release_mem()
    return sue_panel, aog_ev_panel


def compute_share_shrink_and_mv(
    todo_items: list[dict],
    univ_1800: dict[str, list[str]],
    code_set: set[str],
) -> tuple[dict[str, pd.Series], dict[str, pd.Series]]:
    """Stream eq_derivative_daily for full_size_value and 365d share_shrink_yoy."""
    min_td = min(x["td"] for x in todo_items)
    max_td = max(x["td"] for x in todo_items)
    min_dt = pd.Timestamp(f"{min_td[:4]}-{min_td[4:6]}-{min_td[6:8]}")
    deriv_start_ym = (min_dt - pd.Timedelta(days=385)).strftime("%Y-%m")
    deriv_end_ym = f"{max_td[:4]}-{max_td[4:6]}"

    log(f"Streaming eq_derivative_daily ({deriv_start_ym}..{deriv_end_ym})...")
    target_asofs: dict[str, dict[str, tuple[str, float, float]]] = {}
    win_specs = []
    for x in todo_items:
        td = x["td"]
        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")
        c365 = (td_dt - pd.Timedelta(days=365)).strftime("%Y%m%d")
        for key_dt in (td, c365):
            if key_dt not in target_asofs:
                target_asofs[key_dt] = {}
                k_dt = pd.Timestamp(f"{key_dt[:4]}-{key_dt[4:6]}-{key_dt[6:8]}")
                win_specs.append((key_dt, (k_dt - pd.Timedelta(days=10)).strftime("%Y%m%d")))

    code_pa_d = pa.array(sorted(code_set))
    for i_p, p_pq in enumerate(sorted((GF_ROOT / "eq_derivative_daily").glob("period=*/part-*.parquet"))):
        pname = p_pq.parent.name.replace("period=", "")
        if pname < deriv_start_ym or pname > deriv_end_ym or pname == "undated":
            continue
        df_p = read_pq_filtered(
            p_pq, ["ticker_id", "mark_day", "full_size_value", "total_share_qty"], code_pa=code_pa_d
        )
        if df_p.empty:
            continue
        df_p["td"] = pd.to_datetime(df_p["mark_day"]).dt.strftime("%Y%m%d")
        df_p = df_p.sort_values("td")
        smin, smax = str(df_p["td"].iloc[0]), str(df_p["td"].iloc[-1])
        df_p["mv"] = pd.to_numeric(df_p["full_size_value"], errors="coerce").astype("float64")
        df_p["sq"] = pd.to_numeric(df_p["total_share_qty"], errors="coerce").astype("float64")
        for kdt, klo in win_specs:
            if smax >= klo and smin <= kdt:
                sub = df_p[(df_p["td"] >= klo) & (df_p["td"] <= kdt)].drop_duplicates("ticker_id", keep="last")
                d_map = target_asofs[kdt]
                for tk, td_v, mv_v, sq_v in zip(sub["ticker_id"], sub["td"], sub["mv"], sub["sq"]):
                    prev_t = d_map.get(tk)
                    if prev_t is None or td_v >= prev_t[0]:
                        d_map[tk] = (td_v, mv_v, sq_v)
        del df_p
        if (i_p + 1) % 12 == 0:
            release_mem()
    del code_pa_d
    release_mem()

    full_mv_by_td: dict[str, pd.Series] = {}
    share_shrink_by_td: dict[str, pd.Series] = {}
    for x in todo_items:
        td = x["td"]
        codes = univ_1800[td]
        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")
        c_365 = (td_dt - pd.Timedelta(days=365)).strftime("%Y%m%d")
        d_cur = target_asofs[td]
        d_prv = target_asofs[c_365]

        full_mv_by_td[td] = pd.Series([d_cur[c][1] if c in d_cur else np.nan for c in codes], index=codes, dtype="float64")
        q_cur = pd.Series([d_cur[c][2] if c in d_cur else np.nan for c in codes], index=codes, dtype="float64")
        q_prv = pd.Series([d_prv[c][2] if c in d_prv else np.nan for c in codes], index=codes, dtype="float64")
        shrink = (-(q_cur / q_prv.where(q_prv > 0) - 1.0)).where((q_cur > 0) & (q_prv > 0)).clip(-0.20, 0.20)
        share_shrink_by_td[td] = shrink.astype("float64")
    del target_asofs, win_specs
    release_mem()
    return full_mv_by_td, share_shrink_by_td


def compute_governance(
    todo_items: list[dict],
    univ_1800: dict[str, list[str]],
    code_set: set[str],
    full_mv_by_td: dict[str, pd.Series],
    raw_close_by_td: dict[str, pd.Series],
    share_shrink_by_td: dict[str, pd.Series],
    csi1800_set: dict[str, set[str]],
) -> tuple[dict[str, pd.Series], dict[str, pd.Series], dict[str, pd.Series], dict[str, pd.Series]]:
    """Compute pure-PIT shareholder_yield_gov and all 3 sub-components + net_buyback_yield."""
    min_td = min(x["td"] for x in todo_items)
    max_td = max(x["td"] for x in todo_items)
    min_dt = pd.Timestamp(f"{min_td[:4]}-{min_td[4:6]}-{min_td[6:8]}")
    end_ym = f"{max_td[:4]}-{max_td[4:6]}"
    bal_start_ym = f"{min_dt.year - 2}-01"
    div_start_ym = (min_dt - pd.Timedelta(days=760)).strftime("%Y-%m")

    log(f"Loading balance ({bal_start_ym}..{end_ym}) & dividend ({div_start_ym}..{end_ym})...")
    bal = read_gfclaw_range(
        "fdm_balance_core",
        ["ticker_id", "post_day", "cutoff_day", "scope_tag", "treasury_share_deduction_amt"],
        bal_start_ym, end_ym, code_set=code_set,
        row_filter=lambda d: d[d["scope_tag"].astype(str).isin(["合并报表", "408001000"])] if "scope_tag" in d.columns else d,
    )
    bal["pday"] = pd.to_datetime(bal["post_day"], errors="coerce").dt.strftime("%Y%m%d")
    bal["cday"] = pd.to_datetime(bal["cutoff_day"], errors="coerce").dt.strftime("%Y%m%d")
    # fdm_balance_core 2020 年以前的分区没有 treasury_share_deduction_amt 这一列。窗口里的分区全都没有时（2018、2019 年的锚点）
    # 拼出来的表就没有它，原先到这里 KeyError；现在当空值、下面照旧记 0，和对 2020 年及以后的锚点里缺列的老分区是同一条规矩（SZ3-102）
    if "treasury_share_deduction_amt" not in bal.columns:
        bal["treasury_share_deduction_amt"] = np.nan
    bal["ts_amt"] = pd.to_numeric(bal["treasury_share_deduction_amt"], errors="coerce").fillna(0.0)
    bal = bal.dropna(subset=["pday", "cday"]).copy()
    bal["qtag"] = bal["cday"].str[4:8]
    bal = bal[bal["qtag"].isin(["0331", "0630", "0930", "1231"])].copy()
    bal["yr"] = bal["cday"].str[:4].astype(int)
    bal = bal.sort_values("pday")[["ticker_id", "pday", "cday", "yr", "qtag", "ts_amt"]]

    div = read_gfclaw_range(
        "corp_dividend_event",
        ["ticker_id", "post_day", "cutoff_day", "cash_dividend_per_share_pretax"],
        div_start_ym, end_ym, code_set=code_set,
    )
    div["pday"] = pd.to_datetime(div["post_day"], errors="coerce").dt.strftime("%Y%m%d")
    div["dps"] = pd.to_numeric(div["cash_dividend_per_share_pretax"], errors="coerce").fillna(0.0)
    div = div[(div["dps"] > 0) & div["pday"].notna()][["ticker_id", "pday", "dps"]].sort_values("pday")

    tb_panel, dy_panel, net_bb_panel, gov_panel = {}, {}, {}, {}
    for x in todo_items:
        td = x["td"]
        codes = univ_1800[td]
        in_scope = csi1800_mask(codes, csi1800_set.get(td, set()))
        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")

        sub_b = bal[bal["pday"] <= td].drop_duplicates(["ticker_id", "cday"], keep="last")
        b_lag4 = sub_b[["ticker_id", "yr", "qtag", "ts_amt"]].copy()
        b_lag4["yr"] = b_lag4["yr"] + 1
        b_lag4 = b_lag4.rename(columns={"ts_amt": "ts_amt_lag4"})
        sub_b = sub_b.merge(b_lag4, on=["ticker_id", "yr", "qtag"], how="left")
        sub_b["d_ts"] = sub_b["ts_amt"] - sub_b["ts_amt_lag4"].fillna(0.0)
        latest_b = sub_b.sort_values(["ticker_id", "cday"]).drop_duplicates("ticker_id", keep="last").set_index("ticker_id")["d_ts"]
        mv_yuan = full_mv_by_td[td].reindex(codes) * 10000.0
        tb_y = (latest_b.reindex(codes) / mv_yuan.where(mv_yuan > 1e8)).clip(-0.10, 0.20)
        tb_panel[td] = tb_y.astype("float64")

        c_365 = (td_dt - pd.Timedelta(days=365)).strftime("%Y%m%d")
        c_730 = (td_dt - pd.Timedelta(days=730)).strftime("%Y%m%d")
        d_cur = div[(div["pday"] > c_365) & (div["pday"] <= td)].groupby("ticker_id")["dps"].sum()
        d_prv = div[(div["pday"] > c_730) & (div["pday"] <= c_365)].groupby("ticker_id")["dps"].sum()
        px = raw_close_by_td[td].reindex(codes).where(lambda s: s > 0)
        dy_cur = d_cur.reindex(codes).fillna(0.0) / px
        dy_prv = d_prv.reindex(codes).fillna(0.0) / px
        dy_chg = (dy_cur - dy_prv).clip(-0.10, 0.10)
        dy_panel[td] = dy_chg.astype("float64")

        ss_s = share_shrink_by_td[td].reindex(codes)
        net_bb = np.where(
            tb_y.notna() | ss_s.notna(),
            np.clip(tb_y.fillna(0.0).to_numpy(dtype=float) + ss_s.fillna(0.0).to_numpy(dtype=float), -0.20, 0.20),
            np.nan,
        )
        net_bb_panel[td] = pd.Series(net_bb, index=codes, dtype="float64")

        has_any = np.isfinite(net_bb) | dy_chg.notna().to_numpy()
        z_nb = zscore_scoped(net_bb, in_scope)                # 成分股在成分股里标准化（研究线口径，SZ3-104）
        z_dy = zscore_scoped(dy_chg.to_numpy(dtype=float), in_scope)
        comp_gov = np.where(has_any, 0.65 * z_nb + 0.35 * z_dy, np.nan)
        gov_panel[td] = pd.Series(comp_gov, index=codes, dtype="float64")

    del bal, div
    release_mem()
    return tb_panel, dy_panel, net_bb_panel, gov_panel


def compute_cons_rev_60d(
    todo_items: list[dict],
    univ_1800: dict[str, list[str]],
    code_set: set[str],
) -> dict[str, pd.Series]:
    """Stream ana_consensus_rolling_daily (FTTM) for 60d EPS/NP revision."""
    min_td = min(x["td"] for x in todo_items)
    max_td = max(x["td"] for x in todo_items)
    min_dt = pd.Timestamp(f"{min_td[:4]}-{min_td[4:6]}-{min_td[6:8]}")
    start_ym = (min_dt - pd.Timedelta(days=85)).strftime("%Y-%m")
    end_ym = f"{max_td[:4]}-{max_td[4:6]}"

    log(f"Streaming ana_consensus_rolling_daily FTTM ({start_ym}..{end_ym})...")
    win_meta = []
    for x in todo_items:
        td = x["td"]
        td_dt = pd.Timestamp(f"{td[:4]}-{td[4:6]}-{td[6:8]}")
        win_meta.append(dict(
            td=td,
            cur_lo=(td_dt - pd.Timedelta(days=15)).strftime("%Y%m%d"),
            prv_lo=(td_dt - pd.Timedelta(days=75)).strftime("%Y%m%d"),
            prv_hi=(td_dt - pd.Timedelta(days=45)).strftime("%Y%m%d"),
        ))

    best_cur: dict[str, dict[str, tuple[str, float, float]]] = {w["td"]: {} for w in win_meta}
    best_prv: dict[str, dict[str, tuple[str, float, float]]] = {w["td"]: {} for w in win_meta}
    code_pa = pa.array(sorted(code_set))

    for i_p, p_pq in enumerate(sorted((GF_ROOT / "ana_consensus_rolling_daily").glob("period=*/part-*.parquet"))):
        pname = p_pq.parent.name.replace("period=", "")
        if pname < start_ym or pname > end_ym or pname == "undated":
            continue
        df_p = read_pq_filtered(
            p_pq,
            ["ticker_id", "sample_day", "rolling_type_tag", "net_profit_value", "eps_value"],
            code_pa=code_pa, eq_col="rolling_type_tag", eq_val="FTTM",
        )
        if df_p.empty:
            continue
        df_p["sday"] = pd.to_datetime(df_p["sample_day"], errors="coerce").dt.strftime("%Y%m%d")
        df_p = df_p.dropna(subset=["sday"]).sort_values("sday")
        if df_p.empty:
            continue
        smin, smax = str(df_p["sday"].iloc[0]), str(df_p["sday"].iloc[-1])
        df_p["eps"] = pd.to_numeric(df_p["eps_value"], errors="coerce").astype("float64")
        df_p["np"] = pd.to_numeric(df_p["net_profit_value"], errors="coerce").astype("float64")
        for w in win_meta:
            td = w["td"]
            if smax > w["cur_lo"] and smin <= td:
                sub = df_p[(df_p["sday"] > w["cur_lo"]) & (df_p["sday"] <= td)].drop_duplicates("ticker_id", keep="last")
                d_map = best_cur[td]
                for tk, sd_v, ep_v, np_v in zip(sub["ticker_id"], sub["sday"], sub["eps"], sub["np"]):
                    prev_t = d_map.get(tk)
                    if prev_t is None or sd_v >= prev_t[0]:
                        d_map[tk] = (sd_v, ep_v, np_v)
            if smax > w["prv_lo"] and smin <= w["prv_hi"]:
                sub = df_p[(df_p["sday"] > w["prv_lo"]) & (df_p["sday"] <= w["prv_hi"])].drop_duplicates("ticker_id", keep="last")
                d_map = best_prv[td]
                for tk, sd_v, ep_v, np_v in zip(sub["ticker_id"], sub["sday"], sub["eps"], sub["np"]):
                    prev_t = d_map.get(tk)
                    if prev_t is None or sd_v >= prev_t[0]:
                        d_map[tk] = (sd_v, ep_v, np_v)
        del df_p
        if (i_p + 1) % 8 == 0:
            release_mem()
    del code_pa
    release_mem()

    out: dict[str, pd.Series] = {}
    for w in win_meta:
        td = w["td"]
        codes = univ_1800[td]
        dc, dp = best_cur[td], best_prv[td]
        e1 = pd.Series([dc[c][1] if c in dc else np.nan for c in codes], index=codes, dtype="float64")
        e0 = pd.Series([dp[c][1] if c in dp else np.nan for c in codes], index=codes, dtype="float64")
        rev_e = ((e1 - e0) / np.maximum(e0.abs(), 0.05)).clip(-2.0, 2.0)
        n1 = pd.Series([dc[c][2] if c in dc else np.nan for c in codes], index=codes, dtype="float64")
        n0 = pd.Series([dp[c][2] if c in dp else np.nan for c in codes], index=codes, dtype="float64")
        rev_n = ((n1 - n0) / np.maximum(n0.abs(), 1e7)).clip(-2.0, 2.0)
        out[td] = rev_e.where(rev_e.notna(), rev_n).astype("float64")
    del best_cur, best_prv
    release_mem()
    return out


def existing_frozen_dates() -> set[str]:
    """Return trade_dates (YYYYMMDD str) present across ALL 9 pit_v7 parquets."""
    common: set[str] | None = None
    for fname in FACTOR_NAMES:
        p = PIT_DIR / f"{fname}.parquet"
        if not p.exists():
            return set()
        t = pq.read_table(p, columns=["trade_date"])
        tds = {str(x) for x in t.column("trade_date").to_pylist()}
        common = tds if common is None else (common & tds)
    return common or set()


def atomic_write_factor_parquet(fname: str, new_df: pd.DataFrame, full: bool) -> dict:
    p = PIT_DIR / f"{fname}.parquet"
    if not full and p.exists():
        old_df = pd.read_parquet(p)
        merged = pd.concat([old_df, new_df], ignore_index=True)
        # Keep existing frozen rows intact (immutable freeze semantic)
        merged = merged.drop_duplicates(["trade_date", "ts_code"], keep="first")
    else:
        merged = new_df.drop_duplicates(["trade_date", "ts_code"], keep="first")

    merged["trade_date"] = merged["trade_date"].astype("int32")
    merged["ym"] = merged["ym"].astype("int32")
    merged["period_type"] = merged["period_type"].astype(str)
    merged["ts_code"] = merged["ts_code"].astype(str)
    merged["value"] = pd.to_numeric(merged["value"], errors="coerce").astype("float64")
    merged = merged.sort_values(["trade_date", "ts_code"], kind="mergesort").reset_index(drop=True)

    tbl = pa.Table.from_pandas(merged[["trade_date", "ym", "period_type", "ts_code", "value"]], schema=PIT_SCHEMA, preserve_index=False)
    tmp = PIT_DIR / f"{fname}.parquet.tmp"
    pq.write_table(tbl, tmp, compression="zstd", compression_level=3, use_dictionary=["period_type", "ts_code"], write_statistics=True)
    os.replace(tmp, p)

    me_tds = merged.loc[merged["period_type"] == "ME", "trade_date"].nunique()
    m15_tds = merged.loc[merged["period_type"] == "M15", "trade_date"].nunique()
    d_min, d_max = int(merged["trade_date"].min()), int(merged["trade_date"].max())
    return {
        "factor": fname,
        "materialized_start": str(d_min),
        "materialized_end": str(d_max),
        "dates_done": int(merged["trade_date"].nunique()),
        "me_months": int(me_tds),
        "m15_months": int(m15_tds),
        "rows": int(len(merged)),
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", action="store_true", help="Rebuild all completed dates (default start 2018-01)")
    ap.add_argument("--skip-catalog", action="store_true", help="Skip refreshing factor_catalog.csv")
    ap.add_argument("--start-ym", default=None,
                    help="Optional min YYYY-MM start (default: 2021-01 incremental / 2018-01 with --full)")
    ap.add_argument("--end-ym", default=None, help="Optional YYYY-MM cutoff")
    args = ap.parse_args()
    start_ym = resolve_start_ym(args.start_ym, args.full)

    PIT_DIR.mkdir(parents=True, exist_ok=True)
    completed, mids_all = scan_completed_biweekly_dates(end_ym_limit=args.end_ym, start_ym_limit=start_ym)
    have_tds = set() if args.full else existing_frozen_dates()
    todo_items = [x for x in completed if x["td"] not in have_tds]

    log(f"Completed bi-weekly grid: {len(completed)} dates ({completed[0]['td']}..{completed[-1]['td']}), already frozen={len(have_tds)}, todo={len(todo_items)}")
    if not todo_items:
        print("0 todo dates — pit_v7 already up to date.", flush=True)
        return

    todo_tds = [x["td"] for x in todo_items]
    univ_1800, csi300_set, todo_codes, csi1800_set = load_pit_universes(todo_tds)
    log(f"Loaded cross-section universes (all A, month through anchor) for {len(todo_tds)} todo date(s), union={len(todo_codes)} stocks")
    # 成分股名单读不到或明显不对时，带截面标准化的两条因子（sue_ded_np、shareholder_yield_gov）的截面就错了；
    # 宁可这一班失败，也不写出另一种口径的值（SZ3-104）
    bad_members = {td: len(csi1800_set[td]) for td in todo_tds if len(csi1800_set[td]) != 1800}
    if bad_members:
        raise SystemExit(f"CSI1800 成分股数不对（应在 1500～1900 之间）：{bad_members}；不往下跑")
    log(f"CSI1800 members per date: min={min(len(csi1800_set[td]) for td in todo_tds)}, max={max(len(csi1800_set[td]) for td in todo_tds)}")

    rebal_panel = compute_csi300_rebal_tilt(todo_items, univ_1800, csi300_set, mids_all)
    raw_close_by_td, gap_d = stream_quote_and_gap(todo_items, univ_1800, todo_codes)
    sue_panel, aog_ev_panel = compute_sue_and_aog_event(todo_items, univ_1800, todo_codes, gap_d, csi1800_set)
    del gap_d
    release_mem()

    full_mv_by_td, share_shrink_by_td = compute_share_shrink_and_mv(todo_items, univ_1800, todo_codes)
    tb_panel, dy_panel, net_bb_panel, gov_panel = compute_governance(
        todo_items, univ_1800, todo_codes, full_mv_by_td, raw_close_by_td, share_shrink_by_td, csi1800_set
    )
    del full_mv_by_td, raw_close_by_td
    release_mem()

    cons_rev_panel = compute_cons_rev_60d(todo_items, univ_1800, todo_codes)

    panels: dict[str, dict[str, pd.Series]] = {
        "shareholder_yield_gov": gov_panel,
        "csi300_rebal_tilt": rebal_panel,
        "cons_eps_rev_60d": cons_rev_panel,
        "div_yield_chg_pit": dy_panel,
        "treasury_buyback_yield": tb_panel,
        "share_shrink_yoy": share_shrink_by_td,
        "net_buyback_yield": net_bb_panel,
        "aog_pead_event": aog_ev_panel,
        "sue_ded_np": sue_panel,
    }

    cov_new_rows = []
    manifest_entries = []
    cov_path = PIT_DIR / "coverage.csv"
    old_cov = pd.read_csv(cov_path, dtype={"trade_date": str, "ym": str}) if (not args.full and cov_path.exists()) else pd.DataFrame()

    for fname, cn_name, gate in FACTOR_SPECS:
        pdict = panels[fname]
        frames = []
        for x in todo_items:
            td, ym_int, pt = x["td"], x["ym_int"], x["period_type"]
            codes = univ_1800[td]
            s = pdict[td].reindex(codes)
            n_u = len(codes)
            n_v = int(s.notna().sum())
            cov_new_rows.append({
                "factor": fname,
                "trade_date": td,
                "ym": str(ym_int),
                "period_type": pt,
                "n_universe": n_u,
                "n_valid": n_v,
                "coverage": round(n_v / max(n_u, 1), 6),
            })
            frames.append(pd.DataFrame({
                "trade_date": int(td),
                "ym": int(ym_int),
                "period_type": pt,
                "ts_code": codes,
                "value": s.to_numpy(dtype="float64"),
            }))
        new_df = pd.concat(frames, ignore_index=True)
        meta_f = atomic_write_factor_parquet(fname, new_df, full=args.full)
        meta_f["cn_name"] = cn_name
        meta_f["gate"] = gate
        manifest_entries.append(meta_f)
        log(f"Wrote pit.{fname}: rows={meta_f['rows']:,}, dates={meta_f['dates_done']} (ME={meta_f['me_months']}, M15={meta_f['m15_months']}), span={meta_f['materialized_start']}..{meta_f['materialized_end']}")

    cov_df = pd.DataFrame(cov_new_rows)
    if not old_cov.empty:
        cov_df = pd.concat([old_cov, cov_df], ignore_index=True).drop_duplicates(["factor", "trade_date"], keep="first")
    cov_df = cov_df.sort_values(["factor", "trade_date"]).reset_index(drop=True)
    cov_tmp = PIT_DIR / "coverage.csv.tmp"
    cov_df.to_csv(cov_tmp, index=False)
    os.replace(cov_tmp, cov_path)

    manifest = {
        "updated_at": datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(),
        "pit_status": "PIT_SAFE(gfclaw严格as-of+post_day对齐, 冻结物化, 支持ME月末与M15月中双周截面)",
        "source": "CSI300 V7 DeepResearch Stage1/Stage2 纯PIT因子层 (不含repurchase_raw_flag快照)",
        "convention": "长表 trade_date(int YYYYMMDD)/ym(int YYYYMM)/period_type(ME|M15)/ts_code/value; 已有键永不覆盖(keep=first)",
        "factors": manifest_entries,
    }
    prev=PIT_DIR/"manifest.json"
    if prev.exists():
        old=json.loads(prev.read_text())
        for k in ["release","sue_review","pit_status","revisions"]:
            if k in old and old.get("release"): manifest[k]=old[k]
    man_tmp = PIT_DIR / "manifest.json.tmp"
    with open(man_tmp, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2)
    os.replace(man_tmp, PIT_DIR / "manifest.json")

    if not args.skip_catalog and CATALOG_BUILDER.exists():
        log("Refreshing factor_catalog.csv...")
        subprocess.run([sys.executable, str(CATALOG_BUILDER)], check=False)

    log(f"DONE V7 PIT materialization. Peak RSS={PEAK_RSS_MB:.0f} MB")


if __name__ == "__main__":
    main()
