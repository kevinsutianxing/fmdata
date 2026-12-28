#!/usr/bin/env python3
"""cons7 月度增量重导（cron 每月 7 日 07:17 CST；2026-11-06 P1 立线）。

对刚结束的月份 M-1：按 rev3 冻结管线口径（见 .checkpoints/cons7-derive-20261106.md，
69/69 月 71,947 格逐位对账坐实）重导 7 因子 × CSI1800 当月脊柱，追加进
data/cons7_monthly_*.parquet（append-only，扩展 spine 与 coverage 同步）。

口径（与 derive_cons7.py 逐条一致）：
- fy 锚定：快照月(>=202606) = 该月最后一个 snapshot_*.csv，第一 E 年启发式
  (YEAR_MARK{i}=='E' 且 EPS{i} 非空的第 1/2/3 个年份 = fy0/fy1/fy2；整行复制按 SECUCODE 保留首行)
- eps_fg_1y = fy1/fy0-1 (fy0>0)；eps_fg_cagr2 = (fy2/fy0)**0.5-1 (fy0>0 且 fy2>0)
- eps_rev_3m = clip(fy0(t)/同一预测财年EPS(t-3)-1, -1, 1)，同一预测财年EPS(t-3)>0.05 噪声门
- pe_fwd_1y = 月末收盘/fy1 (fy1>0)；月末收盘 ← .openclaw daily_matrix.csv.bak.* 链
  (raw close，月内最后实际交易日；旧 p3_data/daily 冻结止 2026-10，此后以矩阵链为源)
- rating_buy_ratio = buy/org (org>=1)；rating_cover = log1p(org)；
  rating_rev_1m = buy_ratio(t) - buy_ratio(距21天最近快照, 间隔>=10天)
- 脊柱月 = 300∪500∪1000 PIT 权重并集（index_weight_000*_full.csv，须恰 1800 只）

幂等：目标月已在 parquet 中 → 校验后 no-op 退出 0。
断言：新月行数==1800；rating 覆盖>0；pe_fwd_1y 覆盖>0。失败非零退出（由 .sh 发飞书告警）。
用法：python3 cons7_monthly_refresh.py [YYYYMM]（缺省=运行日上月，TZ=Asia/Shanghai）
"""
import calendar
import glob
import json
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # sw_pull_common 与本脚本同目录

import numpy as np
import pandas as pd

from sw_pull_common import prune_old_backups

DATA_DIR = os.environ.get("FMDATA_CSI1800_DATA", "/data/fmdata/store/csi1800_data")
FUND = os.path.expanduser("~/fmdata/store/fundamentals")
SNAP = FUND + "/consensus_snapshots"
MKT = os.path.expanduser("~/fmdata/store/market")
MATRIX_DIR = os.path.expanduser("~/.openclaw/shared/a-share-tech-stocks")
FACTORS = ["eps_fg_1y", "eps_fg_cagr2", "pe_fwd_1y", "rating_buy_ratio",
           "rating_cover", "eps_rev_3m", "rating_rev_1m"]
PANEL_END = "202605"  # 面板月止于 202605，其后一律月末快照


def die(msg):
    print(f"[FAIL] {msg}")
    sys.exit(1)


def prev_n(ym, n):
    y, m = int(ym[:4]), int(ym[4:]) - n
    while m <= 0:
        y, m = y - 1, m + 12
    return f"{y}{m:02d}"


# ── 快照：第一 E 年启发式 + 评级 ──────────────────────────────────────
def load_snap(datestr):
    s = pd.read_csv(f"{SNAP}/snapshot_{datestr}.csv")
    s = s[~s.SECUCODE.duplicated()].set_index("SECUCODE")
    fy = [pd.Series(np.nan, index=s.index) for _ in range(3)]
    cnt = pd.Series(0, index=s.index)
    for i in (1, 2, 3, 4):
        eps = pd.to_numeric(s[f"EPS{i}"], errors="coerce")
        isE = (s[f"YEAR_MARK{i}"].astype(str).str.upper() == "E") & eps.notna()
        for k in (1, 2, 3):
            fy[k - 1][isE & (cnt == k - 1)] = eps[isE & (cnt == k - 1)]
        cnt = cnt + isE.astype(int)
    org = pd.to_numeric(s["RATING_ORG_NUM"], errors="coerce")
    buy = pd.to_numeric(s["RATING_BUY_NUM"], errors="coerce")
    br = (buy.fillna(0) / org).where(org >= 1)
    return fy[0], fy[1], fy[2], br, np.log1p(org)


_snap_files = None
_last_of_month = None
_snap_cache = {}


def _refresh_snap_index():
    """惰性建立月末快照索引（每月最后一份 snapshot_YYYYMMDD.csv）。

    2026-12-14 起不在 import 时 listdir 生产目录（离线单测要先 import 本模块再 monkeypatch）。"""
    global _snap_files, _last_of_month
    if _last_of_month is None:
        _snap_files = sorted(p[9:-4] for p in os.listdir(SNAP) if p.startswith("snapshot_"))
        _last_of_month = {}
        for _d in _snap_files:
            _last_of_month[_d[:6]] = _d  # 后写覆盖 => 每月最后
    return _snap_files, _last_of_month



def forecast_years(frame):
    # Match each security by its actual forecast year. Never use a reported actual.
    s=frame.drop_duplicates("SECUCODE").set_index("SECUCODE")
    result={}
    first=pd.Series(np.nan,index=s.index)
    for i in range(1,5):
        years=pd.to_numeric(s[f"YEAR{i}"],errors="coerce")
        values=pd.to_numeric(s[f"EPS{i}"],errors="coerce")
        ok=s[f"YEAR_MARK{i}"].astype(str).str.strip().str.upper().eq("E") & np.isfinite(values)
        if (ok & (~years.between(1990,2100) | years.mod(1).ne(0))).any():
            raise RuntimeError("invalid consensus forecast year")
        first=first.fillna(years.where(ok))
        for y in years.loc[ok].unique():
            col=values.where(ok & years.eq(y))
            if y in result and (col.notna() & result[y].notna()).any():
                raise RuntimeError("ambiguous forecast year")
            result[y]=col if y not in result else result[y].fillna(col)
    return first,result


def revision_same_year(now,prior):
    years,cur=forecast_years(now)
    _,base=forecast_years(prior)
    result=pd.Series(np.nan,index=years.index)
    for y in cur.keys() & base.keys():
        den=base[y].reindex(years.index)
        value=(cur[y]/den.where(den>.05)-1).clip(-1,1)
        result=result.fillna(value.where(years.eq(y)))
    return result,years


def snapshot_revision(ym):
    _,dates=_refresh_snap_index()
    lag=prev_n(ym,3)
    if ym not in dates or lag not in dates:
        raise RuntimeError("monthly EPS snapshots missing")
    result,years=revision_same_year(*[pd.read_csv(f"{SNAP}/snapshot_{dates[k]}.csv") for k in (ym,lag)])
    if not result.notna().any():
        raise RuntimeError("no comparable EPS forecast years")
    return result,years

def fy_source(ym):
    """(fy0, fy1, fy2) 按月取；面板月用面板，否则月末快照。"""
    if ym <= PANEL_END:
        j = json.load(open(FUND + "/consensus_panel_full_history.csv"))
        pdf = pd.DataFrame(j["data"])
        pdf["ym"] = pdf["ym"].str.replace("-", "")
        piv = {f: pdf.pivot_table(index="ym", columns="ts_code", values=f, aggfunc="first")
               for f in ("consensus_fy0", "consensus_fy1", "consensus_fy2")}
        if ym not in piv["consensus_fy0"].index:
            die(f"panel has no ym={ym}")
        return (piv["consensus_fy0"].loc[ym], piv["consensus_fy1"].loc[ym],
                piv["consensus_fy2"].loc[ym], "panel")
    _, lom = _refresh_snap_index()
    if ym not in lom:
        die(f"目标月 {ym} 无月末快照(consensus_snapshots 周日 cron 产出)——不补假数据,失败告警")
    d = lom[ym]
    if d not in _snap_cache:
        _snap_cache[d] = load_snap(d)
    f0, f1, f2, _, _ = _snap_cache[d]
    return f0, f1, f2, f"snap{d}"


# ── 月末收盘（daily_matrix.csv.bak.* 链，raw close）──────────────────
def month_end_close(ym):
    def shift(ym_, k):
        y, m = int(ym_[:4]), int(ym_[4:]) + k
        while m > 12:
            y, m = y + 1, m - 12
        return f"{y}{m:02d}"

    nxt, nxt2 = shift(ym, 1), shift(ym, 2)
    pat = sorted(glob.glob(f"{MATRIX_DIR}/daily_matrix.csv.bak.{ym}??") +
                 glob.glob(f"{MATRIX_DIR}/daily_matrix.csv.bak.{nxt}??") +
                 glob.glob(f"{MATRIX_DIR}/daily_matrix.csv.bak.{nxt2}0?"))
    frames = []
    for f in pat:
        d = pd.read_csv(f, usecols=["ts_code", "trade_date", "close"], dtype={"ts_code": str})
        d = d[d.trade_date.astype(str).str[:6] == ym]
        if len(d):
            frames.append(d.assign(src=os.path.basename(f)))
    if not frames:
        die(f"{ym} 无 daily_matrix.bak 数据链(ashare-tech-daily 18:00 cron 产物)")
    allx = pd.concat(frames, ignore_index=True)
    allx = allx.sort_values("src").drop_duplicates(["ts_code", "trade_date"], keep="last")
    last_day = allx.trade_date.max()
    me = allx[allx.trade_date == last_day].set_index("ts_code")["close"]
    return me, last_day


# ── 加固辅助（2026-12-14 Batch 2A）────────────────────────────────────
def calendar_month_end_trading_day(ym):
    """统一交易日历里这个月最后一个交易日('YYYYMMDD')；日历读不到返回 None（回退原逻辑）。"""
    try:
        if "/home/ubuntu/fmdata/store/scripts" not in sys.path:
            sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
        import trade_calendar as tc
        y, m = int(ym[:4]), int(ym[4:])
        last = f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}"
        days = [str(d).replace("-", "") for d in
                tc.trading_days("A_SHARE", f"{y}-{m:02d}-01", last)]
        return days[-1] if days else None
    except Exception:
        return None


def idempotence_status(ym, cons, spine):
    """目标月幂等判定：'noop'（cons 且 spine 都已有该月）/ 'repair'（上次写盘中断遗留，
    cons 有但 spine 缺或脊柱行数不足——绝不静默 NO-OP）/ 'fresh'（两边都没有，正常新增）。"""
    n = int((cons.ym == ym).sum()) if len(cons) else 0
    nsp = int((spine.ym == ym).sum()) if len(spine) else 0
    if n and nsp >= 1800:
        if n < 1800:
            die(f"{ym} 已存在但行数={n} < 1800")
        return "noop"
    if n:
        return "repair"
    return "fresh"


def atomic_write_parquet(df, path):
    """tmp(带 PID) + os.replace 原子写 parquet，写盘中断不留半截文件。"""
    tmp = f"{path}.tmp.{os.getpid()}"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def atomic_write_csv(df, path):
    """tmp(带 PID) + os.replace 原子写 CSV。"""
    tmp = f"{path}.tmp.{os.getpid()}"
    df.to_csv(tmp, index=False)
    os.replace(tmp, path)


def try_rebuild_catalog():
    """重建 factor_catalog.csv；失败只记日志，不影响主流程与退出码。"""
    try:
        if "/home/ubuntu/fmdata/store/scripts" not in sys.path:
            sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
        import factor_refresh_common
        factor_refresh_common.rebuild_catalog()
        print("[catalog] factor_catalog.csv 重建 OK", flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"[catalog] 重建失败(不影响数据): {str(e)[:140]}", flush=True)


# ── 脊柱月（300∪500∪1000 PIT 并集）──────────────────────────────────
def spine_month(ym):
    union = set()
    for f in ("index_weight_000300_full.csv", "index_weight_000905_full.csv",
              "index_weight_000852_full.csv"):
        d = pd.read_csv(f"{MKT}/{f}", dtype=str)
        ycol = "ym" if "ym" in d.columns else None
        if ycol is None:
            d["ym"] = d["trade_date"].str[:6]
            ycol = "ym"
        codes = set(d[d[ycol] == ym]["con_code"])
        if not codes:
            die(f"{f} 无 {ym} 权重行(指数权重源未刷新)——先补权重再重导,不静默跳过")
        union |= codes
    if len(union) != 1800:
        die(f"{ym} 脊柱并集={len(union)} != 1800(须三指数零重叠精确1800)")
    return sorted(union)


def main():
    os.environ["TZ"] = "Asia/Shanghai"
    import time
    time.tzset()
    if len(sys.argv) > 1:
        ym = sys.argv[1]
    else:
        ym = time.strftime("%Y%m")                       # 运行日所在月
        ym = prev_n(ym, 1)                               # 目标=刚结束的上月
    print(f"[cons7-refresh] target ym={ym}")

    pq_hits = sorted(glob.glob(f"{DATA_DIR}/cons7_monthly_*.parquet"))
    if len(pq_hits) != 1:
        die(f"cons7 parquet 定位异常: {pq_hits}")
    cons_pq = pq_hits[0]
    sp_hits = sorted(glob.glob(f"{DATA_DIR}/spine_1800_*.parquet"))
    if len(sp_hits) != 1:
        die(f"spine parquet 定位异常: {sp_hits}")
    spine_pq = sp_hits[0]
    cons = pd.read_parquet(cons_pq)
    spine = pd.read_parquet(spine_pq)

    # 幂等：cons 与 spine（脊柱 ≥1800 行）都有目标月 → 校验后 no-op；
    # cons 有而 spine 缺/不足 = 上次写盘中断遗留 → repair 重导并补写脊柱，绝不静默 NO-OP
    status = idempotence_status(ym, cons, spine)
    if status == "noop":
        n = int((cons.ym == ym).sum())
        nsp = int((spine.ym == ym).sum())
        print(f"[NO-OP] {ym} 已在 cons7 parquet (rows={n}, spine rows={nsp}) — 幂等退出")
        return
    if status == "repair":
        print(f"[REPAIR] {ym} cons 已有当月但 spine 缺当月/不足 1800 行(上次写盘中断遗留) — 本班重导并补写脊柱")

    spine_codes = spine_month(ym)
    me, last_day = month_end_close(ym)
    # 日历可用时核对：日矩阵链的月末收盘必须停在当月真实月末交易日（缺最后一天会把前一日收盘价冻结进去）
    cal_me = calendar_month_end_trading_day(ym)
    if cal_me is not None and str(last_day) != cal_me:
        die(f"{ym} 日矩阵月末收盘停在 {last_day},日历真实月末交易日是 {cal_me}"
            f"(daily_matrix 缺最后一天)——先补日矩阵再重导,不冻结前一日收盘价")
    codes = sorted(set(me.index) | set(spine_codes))  # 全A在市+CSI1800脊柱并集
    f0, f1, f2, src = fy_source(ym)
    row = {
        "eps_fg_1y": f1 / f0.where(f0 > 0) - 1,
        "eps_fg_cagr2": (f2 / f0.where((f0 > 0) & (f2 > 0))).pow(0.5) - 1,
    }
    if prev_n(ym,3)>PANEL_END:
        row["eps_rev_3m"],revision_year=snapshot_revision(ym)
    else:
        pf0, _, _, _ = fy_source(prev_n(ym,3))
        row["eps_rev_3m"]=(f0/pf0.where(pf0>.05)-1).clip(-1,1)

    _refresh_snap_index()   # 惰性索引: 面板月分支不经 fy_source 建索引, 这里显式建一次
    d = _last_of_month[ym]
    _, _, _, br, cover = _snap_cache[d]
    row["rating_buy_ratio"] = br
    row["rating_cover"] = cover
    target = pd.Timestamp(d) - pd.Timedelta(days=21)
    cands = [s for s in _snap_files if pd.Timestamp(s) < pd.Timestamp(d) - pd.Timedelta(days=10)]
    if cands:
        earlier = min(cands, key=lambda s: abs((pd.Timestamp(s) - target).days))
        _, _, _, pbr, _ = load_snap(earlier)
        row["rating_rev_1m"] = br - pbr
    else:
        row["rating_rev_1m"] = pd.Series(np.nan, index=br.index)

    fdf = pd.DataFrame(row).reindex(columns=FACTORS)
    f1s = f1.reindex(codes)
    close = me.reindex(codes)
    fdf["pe_fwd_1y"] = (close / f1s.where(f1s > 0)).where(f1s > 0)
    print(f"[src] fy={src} 月末交易日={last_day} 快照={d}")

    out = fdf.reindex(codes).assign(ym=ym, ts_code=codes)[["ym", "ts_code"] + FACTORS]
    # 断言（cons7 全A ≥3000 只；spine 仍精确 1800 只保持 FactorStore.universe 兼容）
    if len(out) < 3000:
        die(f"新月全A行数={len(out)} < 3000")
    cov = out[FACTORS].notna().mean()
    print("[cov] " + " ".join(f"{k}={v:.4f}" for k, v in cov.items()))
    if cov["rating_buy_ratio"] <= 0 or cov["pe_fwd_1y"] <= 0 or cov["eps_fg_1y"] <= 0:
        die(f"覆盖异常(全A历史参照: rating~0.35+/eps~0.35+/pe~0.35+): {cov.to_dict()}")

    # 备份 + append-only 重写（parquet 不可原位追加；全部原子写 + 旧备份轮换 + 完成后重建因子目录）
    for p in (cons_pq, spine_pq):
        shutil.copy2(p, f"{p}.bak.{ym}")
    cons_base = out.iloc[0:0] if status == "repair" else out   # repair: cons 当月行已在,只补 spine
    cons_new = pd.concat([cons, cons_base], ignore_index=True)[["ym", "ts_code"] + FACTORS]
    spine_base = spine[spine.ym != ym] if status == "repair" else spine   # repair: 丢弃残缺脊柱行重写
    spine_new = pd.concat([spine_base, pd.DataFrame({"ym": [ym] * len(spine_codes), "ts_code": spine_codes})],
                          ignore_index=True)
    cov_path = f"{DATA_DIR}/cons7_monthly_coverage.csv"
    if prev_n(ym,3)>PANEL_END and status!="repair":
        tags=revision_year.reindex(codes).rename("forecast_year").rename_axis("ts_code").reset_index()
        tags["ym"]=ym
        tags["current_snapshot"]=d
        tags["prior_snapshot"]=_last_of_month[prev_n(ym,3)]
        atomic_write_parquet(tags,f"{DATA_DIR}/cons7_revision_year_{ym}.parquet")
    atomic_write_parquet(cons_new, cons_pq)
    atomic_write_parquet(spine_new, spine_pq)
    cov_all = cons_new.groupby("ym")[FACTORS].apply(lambda g: g.notna().mean())
    atomic_write_csv(cov_all, cov_path)
    prune_old_backups(cons_pq, keep=3)
    prune_old_backups(spine_pq, keep=3)
    prune_old_backups(cov_path, keep=3)
    try_rebuild_catalog()

    print(f"[OK] {ym} cons7 追加 {len(out)} 行(全A): cons7={len(cons_new)}行/{cons_new.ym.nunique()}月, "
          f"spine={len(spine_new)}行(+{len(spine_codes)}); 备份 .bak.{ym}; coverage 重生成")


if __name__ == "__main__":
    main()
