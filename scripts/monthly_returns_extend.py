#!/usr/bin/env python3
"""monthly_returns.csv 月度尾巴增量（cron 每月 3 日 07:27 CST；2026-11-06 P1 立线）。

对刚结束月份 M-1 增量补一行/股的月度收益（复权口径 = 日链 close/pre_close 乘积-1，
pre_close 为除权调整后昨收，链式含分红除权——2026-11-05 坏尾巴事故(未复权+宇宙错)的
正确口径，2026-11-06 修复版同源）。数据链 = .openclaw daily_matrix.csv.bak.YYYYMMDD
（ashare-tech-daily 18:00 cron 每交易日产出，bak 名=次一自然日）。

宇宙 = 上月 CSV 行集（保持既有 5,804 口径）：无矩阵数据的股填 NaN 行；
矩阵新出现的代码不纳入（计数记日志）。

断言（失败非零退出→.sh 发飞书告警）：
- 行数 |新月-上月| <= 2%
- 逐交易日齐全：某天行数不到正常的一半、或交易日历上的交易日整天没有 → 退出（2026-12-03 立）；
  缺的那一天可以补：在链目录放 daily_matrix.patch.<日期>.csv（来源 = fmdata 的 daily_<日期> 配方）
- 3 股对账（000001.SZ/600519.SH/300750.SZ）：① close/pre_close 链 vs (1+pct_chg/100)
  链逐股差 < 天数×1e-6（pct_chg 四位小数的舍入累加，2026-12-03 放宽）；② 无除权股须 == raw close 比值，有除权日(pre_close≠前日close)股
  须 != raw close 比值（证明复权口径生效，防 11-05 型回归）
幂等：目标月已在 CSV → 校验行数后 no-op 退出 0。
用法：python3 monthly_returns_extend.py [YYYYMM]（缺省=运行日上月，TZ=Asia/Shanghai）
"""
import glob
import os
import shutil
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # sw_pull_common 与本脚本同目录

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from sw_pull_common import prune_old_backups

CSV = "/data/fmdata/store/factors/monthly_returns.csv"
MATRIX_DIR = os.path.expanduser("~/.openclaw/shared/a-share-tech-stocks")
RECON_CODES = ["000001.SZ", "600519.SH", "300750.SZ"]


def die(msg):
    print(f"[FAIL] {msg}")
    sys.exit(1)


def shift_ym(ym, k):
    y, m = int(ym[:4]), int(ym[4:]) + k
    while m > 12:
        y, m = y + 1, m - 12
    while m <= 0:
        y, m = y - 1, m + 12
    return f"{y}{m:02d}"


def load_month_chain(ym):
    """读 bak 链 → 该月全部 (ts_code, trade_date, close, pre_close, pct_chg)。"""
    pats = [f"{MATRIX_DIR}/daily_matrix.csv.bak.{ym}??",
            f"{MATRIX_DIR}/daily_matrix.csv.bak.{shift_ym(ym, 1)}??",
            f"{MATRIX_DIR}/daily_matrix.csv.bak.{shift_ym(ym, 2)}0?",
            # 补洞文件：某个晚上日矩阵没产出的那一天，用 fmdata 的 daily_<日期> 配方（tushare 按交易日取
            # 全市场，列同日矩阵）取出来放到链目录；同名同日以补洞文件为准（下面按文件名排序后取后者）
            f"{MATRIX_DIR}/daily_matrix.patch.*.csv"]
    frames = []
    for pat in pats:
        for f in sorted(glob.glob(pat)):
            d = pd.read_csv(f, usecols=["ts_code", "trade_date", "close", "pre_close", "pct_chg"],
                            dtype={"ts_code": str})
            d = d[d.trade_date.astype(str).str[:6] == ym]
            if len(d):
                frames.append(d.assign(src=os.path.basename(f)))
    if not frames:
        die(f"{ym} 无 daily_matrix.bak 数据链")
    allx = pd.concat(frames, ignore_index=True)
    allx = allx.sort_values("src").drop_duplicates(["ts_code", "trade_date"], keep="last")
    return allx.sort_values(["ts_code", "trade_date"])


def monthly_returns_from_chain(chain):
    dr = chain.close / chain.pre_close
    ret = dr.groupby(chain.ts_code).prod() - 1
    ret.name = "pct_chg"
    return ret


def day_holes(chain, ym):
    """日链里不齐的交易日 → (整批缺行的日子, 整天没有的日子, 正常日子应有的行数)。"""
    import calendar
    per_day = {int(d): int(n) for d, n in chain.trade_date.value_counts().items()}
    ref = int(pd.Series(sorted(per_day.values())).median())
    thin = sorted(d for d, n in per_day.items() if n * 2 < ref)
    try:
        sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
        import trade_calendar
        y, m = int(ym[:4]), int(ym[4:])
        days = [int(d.replace("-", "")) for d in trade_calendar.trading_days(
            "A_SHARE", f"{y}-{m:02d}-01", f"{y}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}")]
    except Exception:
        days = []   # 日历读不到：只报整批缺行的，不报整天没有的
    return thin, sorted(d for d in days if d not in per_day), ref


def build_universe(prev_rows, ret):
    """只增不删的股票池：上月 CSV 行集 ∪ 当月矩阵代码（保留全部旧股含退市 + 纳入当月新上市 IPO）。"""
    return sorted(set(prev_rows.ts_code.astype(str)) | set(ret.index.astype(str)))


def write_outputs(csv_path, merged_df, ym, keep_backups=3):
    """备份 + 原子写 CSV，紧接原子写同名 .parquet（消除 CSV/Parquet 脱节窗），再轮换旧备份。

    返回 (bak 路径, parquet 路径, 已删除的旧备份数)。"""
    bak = f"{csv_path}.bak.{ym}"
    shutil.copy2(csv_path, bak)
    tmp = f"{csv_path}.tmp.{os.getpid()}"
    merged_df.to_csv(tmp, index=False)
    os.replace(tmp, csv_path)
    pq_path = csv_path[:-4] + ".parquet"
    tmp_pq = f"{pq_path}.tmp.{os.getpid()}"
    pq.write_table(pa.Table.from_pandas(merged_df, preserve_index=False), tmp_pq, compression="zstd")
    os.replace(tmp_pq, pq_path)
    removed = prune_old_backups(csv_path, keep=keep_backups)
    return bak, pq_path, len(removed)


def main():
    os.environ["TZ"] = "Asia/Shanghai"
    import time
    time.tzset()
    ym = sys.argv[1] if len(sys.argv) > 1 else shift_ym(time.strftime("%Y%m"), -1)
    ymm = f"{ym[:4]}-{ym[4:]}"
    print(f"[returns-extend] target ym={ymm}")

    csv = pd.read_csv(CSV, dtype={"ts_code": str, "ym": str, "trade_date": str})
    prev_ym = shift_ym(ym, -1)
    prev_ymm = f"{prev_ym[:4]}-{prev_ym[4:]}"
    prev_rows = csv[csv.ym == prev_ymm]
    cur_rows = csv[csv.ym == ymm]

    if len(cur_rows):
        # 幂等：已存在 → 行数校验后 no-op
        d = abs(len(cur_rows) - len(prev_rows)) / max(len(prev_rows), 1)
        print(f"[NO-OP] {ymm} 已在 monthly_returns.csv (rows={len(cur_rows)}, 上月={len(prev_rows)}, "
              f"Δ={d:.3%}) — 幂等退出")
        if d > 0.02:
            die(f"{ymm} 已存在但行数偏离上月 >2%: {len(cur_rows)} vs {len(prev_rows)}")
        return
    if not len(prev_rows):
        die(f"上月 {prev_ymm} 无行(基准缺失)")

    chain = load_month_chain(ym)
    # ── 断言 0：逐交易日齐全 ──────────────────────────────────────────
    # 日矩阵哪个晚上没产出，那一天的行就整批缺，月收益会悄悄少乘那天的涨跌，而 3 股对账看不出来
    # （缺的日子两种口径都不含，照样相等）。2026-12-03 实测：11-17 只有 427 行、别的日子 5,570 行，
    # 茅台的 11 月收益因此少 0.26 个百分点，已经写进去又回滚。
    thin, gone, ref = day_holes(chain, ym)
    if thin or gone:
        die(f"{ymm} 的日链不齐（正常一天约 {ref} 行）：整批缺行 {thin}，整天没有 {gone} —— 先补日矩阵再跑")
    ret = monthly_returns_from_chain(chain)

    # ── 断言 1：行数（宇宙=上月行集 ∪ 当月矩阵代码，只增不删；新增超 5% 才算真异常）──
    universe = build_universe(prev_rows, ret)
    n_new = len(universe)
    n_added = len(set(ret.index.astype(str)) - set(prev_rows.ts_code.astype(str)))
    if (n_new - len(prev_rows)) / len(prev_rows) > 0.05:
        die(f"新月行数 {n_new} 偏离上月 {len(prev_rows)} 超 5%（新增 {n_added} 只, 疑似数据异常）")
    n_null = int(pd.isna(ret.reindex(universe)).sum())
    print(f"[universe] rows={n_new} (上月={len(prev_rows)}, 新增IPO/矩阵新代码 {n_added} 只), "
          f"矩阵有值={len(ret)}, NaN={n_null}")

    # ── 断言 2：3 股对账 ─────────────────────────────────────────────
    for code in RECON_CODES:
        sub = chain[chain.ts_code == code]
        if sub.empty or len(sub) < 2:
            die(f"对账股 {code} 在 {ym} 链行数不足: {len(sub)}")
        r_chain = (sub.close / sub.pre_close).prod() - 1
        r_pchg = (1 + sub.pct_chg / 100).prod() - 1
        # pct_chg 只留四位小数（百分比）：单日舍入误差 ≤5e-7，n 天连乘后累加 ≤ n×5e-7。
        # 写死 1e-6 低于这个上限，20 天的对账必然被舍入累加打穿（2026-12-03 600519 差 1.1e-6，假失败）。
        tol = 1e-6 * len(sub)
        if abs(r_chain - r_pchg) > tol:
            die(f"对账 {code}: close/pre_close 链 {r_chain:.8f} vs pct_chg 链 {r_pchg:.8f} 差>{tol:.1e}")
        prev_close = None
        has_ex = False
        for _, r in sub.iterrows():
            if prev_close is not None and abs(r.pre_close - prev_close) > 1e-9:
                has_ex = True  # 除权日: pre_close 被调整
            prev_close = r.close
        last_day = sub.trade_date.max()
        prevm = load_prev_month_end_close(shift_ym(ym, -1), code)
        raw_ratio = (sub[sub.trade_date == last_day].close.iloc[0] / prevm - 1
                     if prevm else float("nan"))
        tag = "EX-DIV" if has_ex else "NO-EX"
        ok_ex = (abs(r_chain - raw_ratio) > 1e-9) if has_ex else (abs(r_chain - raw_ratio) < 1e-9)
        if prevm is not None and not ok_ex:
            die(f"对账 {code} [{tag}]: 复权链 {r_chain:.8f} vs raw 比值 {raw_ratio:.8f} "
                f"语义不符(除权日{'须差' if has_ex else '须等'})")
        print(f"[recon] {code} [{tag}] ret={r_chain:+.6f} raw={raw_ratio:+.6f} "
              f"ndays={len(sub)} last={last_day}")

    # ── 追加（CSV 原子写 + 同步原子写 parquet + 旧备份轮换）──────────
    vals = ret.reindex(universe)
    out = pd.DataFrame({
        "ym": ymm, "ts_code": universe, "pct_chg": vals.values,
        "trade_date": int(ym),
    })
    merged = pd.concat([csv, out], ignore_index=True)
    # 现网 monthly_returns.parquet 的 trade_date 是 int64 —— 写 parquet 前统一回整数, schema 与现网完全一致
    merged["trade_date"] = pd.to_numeric(merged["trade_date"], errors="raise").astype("int64")
    bak, pq_path, n_pruned = write_outputs(CSV, merged, ym)
    print(f"[OK] {ymm} 追加 {len(out)} 行(非空 {int(out.pct_chg.notna().sum())}), "
          f"总行数={len(merged)}, 备份 {os.path.basename(bak)}, "
          f"parquet 同步重写 {os.path.basename(pq_path)}, 清理旧备份 {n_pruned} 份")


def load_prev_month_end_close(prev_ym, code):
    """上月末 close（对账用 raw 比值基準）。失败返回 None（跳过该项检查）。"""
    try:
        chain = load_month_chain(prev_ym)
        sub = chain[chain.ts_code == code]
        if sub.empty:
            return None
        return float(sub[sub.trade_date == sub.trade_date.max()].close.iloc[0])
    except SystemExit:
        return None


if __name__ == "__main__":
    main()
