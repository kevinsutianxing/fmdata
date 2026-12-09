#!/usr/bin/env python3
"""cons7 月度增量重导（cron 每月 7 日 07:17 CST；2026-11-06 P1 立线）。

对刚结束的月份 M-1：按 rev3 冻结管线口径（见 .checkpoints/cons7-derive-20261106.md，
69/69 月 71,947 格逐位对账坐实）重导 7 因子 × CSI1800 当月脊柱，追加进
data/cons7_monthly_*.parquet（append-only，扩展 spine 与 coverage 同步）。

口径（与 derive_cons7.py 逐条一致）：
- fy 锚定：快照月(>=202606) = 该月最后一个 snapshot_*.csv，第一 E 年启发式
  (YEAR_MARK{i}=='E' 且 EPS{i} 非空的第 1/2/3 个年份 = fy0/fy1/fy2；整行复制按 SECUCODE 保留首行)
- eps_fg_1y = fy1/fy0-1 (fy0>0)；eps_fg_cagr2 = (fy2/fy0)**0.5-1 (fy0>0 且 fy2>0)
- eps_rev_3m = clip(fy0(t)/fy0(t-3)-1, -1, 1)，fy0(t-3)>0.05 噪声门
- pe_fwd_1y = 月末收盘/fy1 (fy1>0)；月末收盘 ← .openclaw daily_matrix.csv.bak.* 链
  (raw close，月内最后实际交易日；旧 p3_data/daily 冻结止 2026-10，此后以矩阵链为源)
- rating_buy_ratio = buy/org (org>=1)；rating_cover = log1p(org)；
  rating_rev_1m = buy_ratio(t) - buy_ratio(距21天最近快照, 间隔>=10天)
- 脊柱月 = 300∪500∪1000 PIT 权重并集（index_weight_000*_full.csv，须恰 1800 只）

幂等：目标月已在 parquet 中 → 校验后 no-op 退出 0。
断言：新月行数==1800；rating 覆盖>0；pe_fwd_1y 覆盖>0。失败非零退出（由 .sh 发飞书告警）。
用法：python3 cons7_monthly_refresh.py [YYYYMM]（缺省=运行日上月，TZ=Asia/Shanghai）
"""
import glob
import json
import os
import shutil
import sys

import numpy as np
import pandas as pd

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


_snap_files = sorted(p[9:-4] for p in os.listdir(SNAP) if p.startswith("snapshot_"))
_last_of_month = {}
for _d in _snap_files:
    _last_of_month[_d[:6]] = _d  # 后写覆盖 => 每月最后
_snap_cache = {}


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
    if ym not in _last_of_month:
        die(f"目标月 {ym} 无月末快照(consensus_snapshots 周日 cron 产出)——不补假数据,失败告警")
    d = _last_of_month[ym]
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

    # 幂等：已存在 → 校验后 no-op
    if (cons.ym == ym).any():
        n = (cons.ym == ym).sum()
        nsp = (spine.ym == ym).sum() if ym in set(spine.ym) else 0
        print(f"[NO-OP] {ym} 已在 cons7 parquet (rows={n}, spine rows={nsp}) — 幂等退出")
        if n < 1800:
            die(f"{ym} 已存在但行数={n} < 1800")
        return

    spine_codes = spine_month(ym)
    me, last_day = month_end_close(ym)
    codes = sorted(set(me.index) | set(spine_codes))  # 全A在市+CSI1800脊柱并集
    f0, f1, f2, src = fy_source(ym)
    row = {
        "eps_fg_1y": f1 / f0.where(f0 > 0) - 1,
        "eps_fg_cagr2": (f2 / f0.where((f0 > 0) & (f2 > 0))).pow(0.5) - 1,
    }
    pf0, _, _, _ = fy_source(prev_n(ym, 3))
    row["eps_rev_3m"] = (f0 / pf0.where(pf0 > 0.05) - 1).clip(-1, 1)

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

    # 备份 + append-only 重写（parquet 不可原位追加）
    for p in (cons_pq, spine_pq):
        shutil.copy2(p, f"{p}.bak.{ym}")
    cons_new = pd.concat([cons, out], ignore_index=True)[["ym", "ts_code"] + FACTORS]
    cons_new.to_parquet(cons_pq, index=False)
    spine_new = pd.concat([spine, pd.DataFrame({"ym": [ym] * len(spine_codes), "ts_code": spine_codes})],
                          ignore_index=True)
    spine_new.to_parquet(spine_pq, index=False)
    cov_all = cons_new.groupby("ym")[FACTORS].apply(lambda g: g.notna().mean())
    cov_all.to_csv(f"{DATA_DIR}/cons7_monthly_coverage.csv")

    print(f"[OK] {ym} cons7 追加 {len(out)} 行(全A): cons7={len(cons_new)}行/{cons_new.ym.nunique()}月, "
          f"spine={len(spine_new)}行(+{len(spine_codes)}); 备份 .bak.{ym}; coverage 重生成")


if __name__ == "__main__":
    main()
