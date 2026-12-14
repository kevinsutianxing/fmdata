#!/usr/bin/env python3
"""IND_ROT(行业轮动4列)月度 catch-up —— sw_v2_monthly_refresh.sh 第 3 步(2026-11-06 立)。

通道: 复用 11-04 的 sw_ind_tables.py(factorlib_query_factor)增量拉 → store/industry/sw_ind_rot.csv
行业级: 只取**完整月末**快照(TRADE_DATE=日历月末 且 该月已完结)——月内进行中快照(如 20261102)
        分数会变,PIT 不安全,按设计排除;断言每新增月恰 30 行业、4 得分列全非空、行业名可映射;
        append 进 store/factors/sw_ind_rot_monthend_v2.parquet(改前备份 .bak.{ym})。
个股级: 使用月末交易日有效的 SW2021 重述分类，非历史发布版本。不从未来补值。
幂等: 目标月已在对应 parquet → no-op 退出 0;拉取层按 CSV 已有 TRADE_DATE 跳过。
失败(断言违例/该到未到/意外异常)→ 非零退出,由 sw_v2_monthly_refresh.sh 的 run_pull 发飞书告警。
用法: python3 sw_indrot_monthly_catchup.py  (无参数,每次全量扫描缺口;TZ 钉 Asia/Shanghai)
"""
import glob
import os
import shutil
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, "/home/ubuntu/fmdata/scripts")
sys.path.insert(0, "/home/ubuntu/fmdata")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # sw_pull_common 与本脚本同目录
from sw_ind_tables import pull_table, OUTDIR  # 复用通道: 5000行超限自动对半降级 + CSV 断点续跑
from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_URL, SW_MCP_CODE
from sw_pull_common import prune_old_backups

CSI1800_DATA = os.environ.get("FMDATA_CSI1800_DATA", "/data/fmdata/store/csi1800_data")
MKT = os.path.expanduser("~/fmdata/store/market")
PTS_CSV = os.path.expanduser("~/fmdata/store/fundamentals/sw_industry_pts.csv")
SW_CLASS_PIT = os.path.expanduser("~/fmdata/store/market/all_a_sw_class_pit.parquet")
SW_STOCK_MAP = os.path.expanduser("~/fmdata/store/market/stock_sw_industry_map.csv")
SW_RAW_CSV = os.path.expanduser("~/fmdata/store/factors/sw_raw_monthend_v2.csv")
MATRIX_DIR = os.path.expanduser("~/.openclaw/shared/a-share-tech-stocks")
V1_FROZEN = os.path.expanduser("~/fmdata/store/factors/sw_factor_value_v1_frozen.parquet")  # 2026-11-17 v1活CSV退役,改读冻结快照(行业轮动列,末月202607;此后月无v1grp层,按层级降级)
IND_PQ = os.path.expanduser("~/fmdata/store/factors/sw_ind_rot_monthend_v2.parquet")
SRC_COLS = ["CN_ASHARE_IND_ROT", "CN_ASHARE_IND_ROT__FUND",
            "CN_ASHARE_IND_ROT__CAP", "CN_ASHARE_IND_ROT__MOM"]
RENAME = {"CN_ASHARE_IND_ROT": "IND_ROT", "CN_ASHARE_IND_ROT__FUND": "IND_ROT_FUND",
          "CN_ASHARE_IND_ROT__CAP": "IND_ROT_CAP", "CN_ASHARE_IND_ROT__MOM": "IND_ROT_MOM"}
SCORE_COLS = list(RENAME.values())
MIN_STOCKS_ALLA = 3000  # 全A在市含退市下限(当前~5570+只/月)


def log(msg):
    print(f"[{time.strftime('%F %T')}] {msg}", flush=True)


def die(msg):
    print(f"[FAIL] {msg}", flush=True)
    sys.exit(1)


def month_end(ym):
    return pd.Period(f"{ym[:4]}-{ym[4:]}", freq="M").end_time.strftime("%Y%m%d")


def next_month(ym):
    y, m = int(ym[:4]), int(ym[4:]) + 1
    if m > 12:
        y, m = y + 1, 1
    return f"{y}{m:02d}"


def prev_month(ym):
    y, m = int(ym[:4]), int(ym[4:]) - 1
    if m < 1:
        y, m = y - 1, 12
    return f"{y}{m:02d}"


def single_glob(pattern):
    hits = sorted(glob.glob(pattern))
    if len(hits) != 1:
        die(f"parquet 定位异常({len(hits)}): {hits}")
    return hits[0]


def atomic_write_parquet(df, path):
    """tmp(带 PID) + os.replace 原子写 parquet，写盘中断不留半截文件（2026-12-14 Batch 2A）。"""
    tmp = f"{path}.tmp.{os.getpid()}"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


# ── ① 行业级: 拉 → 完整月末筛选 → 断言 → append ──────────────────────
def catchup_industry():
    ind = pd.read_parquet(IND_PQ)
    have_ym = sorted(set(ind.ym))
    last_ym = max(have_ym)
    today = time.strftime("%Y%m%d")
    cur_ym = today[:6]

    cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
    start = f"{next_month(last_ym)}01"
    if start <= today:
        pull_table(cli, "CN_ASHARE_INDUSTRY/CN_ASHARE_IND_ROT", "sw_ind_rot.csv",
                   start, today, False)

    stored = pd.read_csv(OUTDIR / "sw_ind_rot.csv", dtype={"TRADE_DATE": str, "CODE": str})
    me = stored[stored.TRADE_DATE.map(lambda d: d == month_end(d[:6]))]  # 日历月末
    me = me[me.TRADE_DATE.str[:6] < cur_ym]                              # 已完结月(排除进行中快照)
    new_ym = sorted(set(me.TRADE_DATE.str[:6]) - set(have_ym))

    # 该到未到守门: 上一完结月缺 = 发布延迟或通道故障 → 重试一次, 仍缺则告警
    due_ym = prev_month(cur_ym)
    if due_ym not in set(have_ym) | set(new_ym):
        log(f"due {due_ym} 缺失, 60s 后重拉一次")
        time.sleep(60)
        pull_table(cli, "CN_ASHARE_INDUSTRY/CN_ASHARE_IND_ROT", "sw_ind_rot.csv",
                   f"{due_ym}01", today, False)
        stored = pd.read_csv(OUTDIR / "sw_ind_rot.csv", dtype={"TRADE_DATE": str, "CODE": str})
        me = stored[stored.TRADE_DATE.map(lambda d: d == month_end(d[:6]))]
        me = me[me.TRADE_DATE.str[:6] < cur_ym]
        new_ym = sorted(set(me.TRADE_DATE.str[:6]) - set(have_ym))
        if due_ym not in new_ym:
            die(f"上一完结月 {due_ym} 月末分仍未发布/不可得(通道故障或发布延迟>D+4)")

    if not new_ym:
        log(f"[NO-OP] 行业级无缺月(已含 {have_ym[0]}..{last_ym} 共 {len(have_ym)} 月)")
        return ind

    pts = pd.read_csv(PTS_CSV, dtype={"stock_code": str, "in_date": str, "out_date": str})
    l1map = pts.groupby("l1_code")["l1_name"].agg(lambda s: s.mode().iat[0]).to_dict()
    parts = []
    for ym in new_ym:
        sub = me[me.TRADE_DATE == month_end(ym)]
        if len(sub) != 30:
            die(f"{ym}: 行业数 {len(sub)} != 30")
        # 2026-12-05: pandas 3.x CoW 下对布尔切片 .copy() 再逐列赋值, 后续 __getitem__ 偶发看不到新列
        # (12-04 cron KeyError 'ym' not in index). 改为一次性构造新 DataFrame, 不在切片上做列赋值。
        sub = pd.DataFrame({
            "industry_code": sub["CODE"].astype(str).to_numpy(),
            "industry_name": sub["CODE"].astype(str).map(l1map).to_numpy(),
            "ym": ym,
            **{RENAME[c]: pd.to_numeric(sub[c], errors="coerce").to_numpy() for c in SRC_COLS},
        })
        if sub.industry_name.isna().any() or sub.duplicated("industry_code").any():
            die(f"{ym}: 行业名映射失败或行业代码重复")
        if not sub[list(RENAME.values())].notna().all().all():
            die(f"{ym}: 4 得分列存在空值")
        log(f"{ym}: +30 行业(总得分范围 {sub.IND_ROT.min():.2f}..{sub.IND_ROT.max():.2f})")
        parts.append(sub)

    add = pd.concat(parts, ignore_index=True).sort_values(["ym", "industry_code"]).reset_index(drop=True)
    shutil.copy2(IND_PQ, f"{IND_PQ}.bak.{new_ym[0]}")
    ind_new = pd.concat([ind, add], ignore_index=True)
    atomic_write_parquet(ind_new, IND_PQ)
    prune_old_backups(IND_PQ, keep=3)
    log(f"[OK] 行业级 +{len(add)} 行({','.join(new_ym)}): {len(ind_new)} 行/{ind_new.ym.nunique()} 月, "
        f"备份 .bak.{new_ym[0]}")
    return ind_new


# ── ② 个股级: 缺月全A重导(v1grp→sw_pit→ptswin→stock_map→carry) ───────
def all_a_codes_for_ym(ym):
    """全A当月活跃股网格: sw_raw_monthend_v2 + daily_matrix.bak + spine/指数权重并集。"""
    union = set()
    srcs = []
    ym_dash = f"{ym[:4]}-{ym[4:]}"
    if os.path.exists(SW_RAW_CSV):
        sw_codes = set()
        for ch in pd.read_csv(SW_RAW_CSV, usecols=["date", "ts_code"], dtype=str, chunksize=200000):
            sub = ch[ch["date"].str.startswith(ym_dash)]
            if len(sub):
                sw_codes |= set(sub["ts_code"].dropna())
        if sw_codes:
            union |= sw_codes
            srcs.append(f"sw_raw:{len(sw_codes)}")

    nxt = next_month(ym)
    nxt2 = next_month(nxt)
    pats = sorted(glob.glob(f"{MATRIX_DIR}/daily_matrix.csv.bak.{ym}??")
                  + glob.glob(f"{MATRIX_DIR}/daily_matrix.csv.bak.{nxt}??")
                  + glob.glob(f"{MATRIX_DIR}/daily_matrix.csv.bak.{nxt2}0?"))
    dm_codes = set()
    for f in pats:
        d = pd.read_csv(f, usecols=["ts_code", "trade_date"], dtype=str)
        d = d[d["trade_date"].str[:6] == ym]
        if len(d):
            dm_codes |= set(d["ts_code"].dropna())
    if dm_codes:
        union |= dm_codes
        srcs.append(f"daily_matrix:{len(dm_codes)}")

    sp = pd.read_parquet(single_glob(f"{CSI1800_DATA}/spine_1800_*.parquet"))
    sp_codes = set(sp.loc[sp.ym == ym, "ts_code"].tolist())
    if sp_codes:
        union |= sp_codes
        srcs.append(f"spine:{len(sp_codes)}")
    else:
        for f in ("index_weight_000300_full.csv", "index_weight_000905_full.csv",
                  "index_weight_000852_full.csv"):
            fp = f"{MKT}/{f}"
            if not os.path.exists(fp):
                continue
            d = pd.read_csv(fp, dtype=str)
            if "ym" not in d.columns:
                d["ym"] = d["trade_date"].str[:6]
            union |= set(d.loc[d["ym"] == ym, "con_code"].dropna())

    if len(union) >= MIN_STOCKS_ALLA:
        return sorted(union), "+".join(srcs) or "weights"
    return None, ""


def assign_l1(target_ym, codes, me_dates, ind):
    """Use effective intervals only. Do not backfill from future or static groups."""
    pts = pd.read_csv(PTS_CSV, dtype=str)
    day = me_dates[target_ym]
    valid = pts[(pts.in_date <= day) & (pts.out_date.fillna("99999999") > day)]
    if valid.stock_code.duplicated().any():
        raise ValueError("conflicting SW membership")
    assign = pd.DataFrame({"ym": target_ym, "ts_code": codes, "D": day})
    assign["g_l1"] = assign.ts_code.str[:6].map(valid.set_index("stock_code").l1_code)
    assign["src"] = "sw2021_effective"
    assign.loc[assign.g_l1.isna(), "src"] = "missing"
    return assign


def catchup_stock(ind):
    stock_pq = single_glob(f"{CSI1800_DATA}/sw2_indrot_stock_*.parquet")
    stock = pd.read_parquet(stock_pq)
    targets = [ym for ym in sorted(set(ind.ym))
               if ym > "202012" and ym not in set(stock.ym)]
    if not targets:
        log(f"[NO-OP] 个股级无缺月(已含 {stock.ym.min()}..{stock.ym.max()} 共 {stock.ym.nunique()} 月)")
        return
    cal = pd.read_csv(os.path.join(MKT, "a_trade_calendar.csv"), dtype=str)
    days = cal.loc[(cal.exchange == "SSE") & (cal.is_open == "1"), "cal_date"]
    me_dates = days.groupby(days.str[:6]).max().to_dict()
    ind_scores = ind[["ym", "industry_code"] + SCORE_COLS]
    deferred = []
    for ym in targets:
        codes, src = all_a_codes_for_ym(ym)
        if codes is None:
            deferred.append(ym)
            log(f"[DEFER] {ym} 个股级: sw_raw/daily_matrix 均未含足量全A股(<{MIN_STOCKS_ALLA})")
            continue
        assign = assign_l1(ym, codes, me_dates, ind)
        st = assign.merge(ind_scores, left_on=["ym", "g_l1"],
                          right_on=["ym", "industry_code"], how="left")
        st_out = st[["ym", "ts_code"] + SCORE_COLS].sort_values(
            ["ym", "ts_code"]).reset_index(drop=True)
        nn = int(st_out.IND_ROT.notna().sum())
        min_nn = int(0.90 * len(st_out))
        if len(st_out) < MIN_STOCKS_ALLA or nn < min_nn:
            die(f"{ym} 个股级: rows={len(st_out)} non-null={nn} (断言 ≥{MIN_STOCKS_ALLA} 行且 ≥{min_nn})")
        log(f"{ym}: +{len(st_out)} 行 non-null={nn} (网格源={src}, 归属 "
            + ",".join(f"{k}:{v}" for k, v in st.src.value_counts(dropna=False).items()) + ")")
        shutil.copy2(stock_pq, f"{stock_pq}.bak.{ym}")
        stock = pd.concat([stock, st_out], ignore_index=True)
        atomic_write_parquet(stock, stock_pq)
        prune_old_backups(stock_pq, keep=3)
    if stock.ym.nunique() > 0 and not deferred:
        log(f"[OK] 个股级: {stock.ym.min()}..{stock.ym.max()} 共 {stock.ym.nunique()} 月")
    overdue = [ym for ym in deferred if ym < prev_month(time.strftime("%Y%m"))]
    if overdue:
        die(f"个股级缺口 {overdue} 落后超 1 月(全A源链断裂, 查 sw_raw 与 daily_matrix cron)")


def main():
    os.environ["TZ"] = "Asia/Shanghai"
    time.tzset()
    log(f"IND_ROT catchup start (tz={time.strftime('%Z')})")
    ind = catchup_industry()
    catchup_stock(ind)
    log("IND_ROT catchup done")


if __name__ == "__main__":
    main()
