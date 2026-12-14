#!/usr/bin/env python3
"""sw_v2 月度刷新落盘验证：列数齐一 + 最新完成月 raw/chip/IND_ROT 三链同网格有数。

PASS 条件（fail-closed）：
  1. raw 列数 == 41（FIXED_COLS），chip 列数 == 9
  2. 两表最新月末 >= 上上月末（允许一个发布周期滞后），且最新月行数 >= 3000
  3. IND_ROT 行业级（sw_ind_rot_monthend_v2.parquet）最新月 >= floor，30 行业且 4 得分列全非空；
     个股级（sw2_indrot_stock_*.parquet）最新月与行业级一致，行数 >= 3000 且非空 >= 90%
"""
import glob
import os
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

CST = ZoneInfo("Asia/Shanghai")
RAW = os.environ.get("SW_V2_RAW", "/home/ubuntu/fmdata/store/factors/sw_raw_monthend_v2.csv")
CHIP = os.environ.get("SW_V2_CHIP", "/home/ubuntu/fmdata/store/factors/sw_chip_monthend_v2.csv")
IND_PQ = os.environ.get("SW_V2_IND_PQ", "/home/ubuntu/fmdata/store/factors/sw_ind_rot_monthend_v2.parquet")
STOCK_GLOB = os.environ.get(
    "SW_V2_STOCK_GLOB",
    "/data/fmdata/store/csi1800_data/sw2_indrot_stock_*.parquet",
)
IND_SCORE_COLS = ["IND_ROT", "IND_ROT_FUND", "IND_ROT_CAP", "IND_ROT_MOM"]

def month_end_str(period_offset=1, now=None):
    """上一个完成月的月末日期串（CST）。offset=1 即上个月、2 即上上个月。
    旧版先减 28*offset 天又减 (offset-1) 个月，月份被减了两次（offset=2 给出上上上个月末，
    3 月 31 日跑 offset=1 还停在 3 月末）；2026-12-14 改成只按 Period 减 offset 个月。
    now 便于单测传固定日期。"""
    now = now if now is not None else datetime.now(CST)
    p = pd.Period(now.strftime("%Y-%m"), freq="M") - int(period_offset)
    return str(p.end_time.date())

def check(path, expect_cols, label):
    header = pd.read_csv(path, nrows=0)
    ncols = len(header.columns)
    if ncols != expect_cols:
        print(f"FAIL {label}: 列数 {ncols} != {expect_cols}（列错位事故特征）")
        return None
    dates = set()
    for ch in pd.read_csv(path, usecols=["date"], chunksize=200000):
        dates |= set(ch["date"])
    if not dates:
        print(f"FAIL {label}: 零数据")
        return None
    latest = max(dates)
    # 最新月末的行数
    n_latest = 0
    for ch in pd.read_csv(path, usecols=["date"], chunksize=200000):
        n_latest += int((ch["date"] == latest).sum())
    print(f"{label}: cols={ncols} latest={latest} rows_latest={n_latest} months={len(dates)}")
    if n_latest < 3000:
        print(f"FAIL {label}: 最新月 {latest} 仅 {n_latest} 行 (<3000)")
        return None
    return latest

def check_indrot(floor_str, ind_pq=IND_PQ, stock_glob=STOCK_GLOB):
    """核对 IND_ROT 行业级与个股级最新月、行数与非空率（2026-12-04 补盲区）。"""
    floor_ym = floor_str[:7].replace("-", "")
    if not os.path.exists(ind_pq):
        print(f"FAIL indrot: 找不到行业级文件 {ind_pq}")
        return False
    ind = pd.read_parquet(ind_pq)
    if ind.empty or "ym" not in ind.columns:
        print("FAIL indrot: 行业级为空或缺少 ym 列")
        return False
    ind_latest = str(ind["ym"].max())
    sub_ind = ind[ind["ym"] == ind_latest]
    if ind_latest < floor_ym:
        print(f"FAIL indrot: 行业级过旧 latest={ind_latest} < floor={floor_ym}")
        return False
    if len(sub_ind) != 30 or not sub_ind[IND_SCORE_COLS].notna().all().all():
        print(f"FAIL indrot: {ind_latest} 行业数={len(sub_ind)}(应30) 或 4 得分列存在空值")
        return False
    hits = sorted(glob.glob(stock_glob))
    if len(hits) != 1:
        print(f"FAIL indrot: 个股级 parquet 定位异常({len(hits)}): {hits}")
        return False
    st = pd.read_parquet(hits[0])
    if st.empty or "ym" not in st.columns:
        print("FAIL indrot: 个股级为空或缺少 ym 列")
        return False
    st_latest = str(st["ym"].max())
    if st_latest != ind_latest:
        print(f"FAIL indrot: 个股级最新月 {st_latest} != 行业级 {ind_latest}")
        return False
    sub_st = st[st["ym"] == st_latest]
    nn = int(sub_st["IND_ROT"].notna().sum())
    if len(sub_st) < 3000 or nn < int(0.90 * len(sub_st)):
        print(f"FAIL indrot: {st_latest} 个股行={len(sub_st)} non-null={nn} (下限 3000 且 ≥90%)")
        return False
    print(f"indrot: ind_latest={ind_latest}(30行业) stock_latest={st_latest} rows_latest={len(sub_st)} non_null={nn} months={ind['ym'].nunique()}/{st['ym'].nunique()}")
    return True


def main():
    latest_raw = check(RAW, 41, "raw")
    latest_chip = check(CHIP, 9, "chip")

    if latest_raw is None or latest_chip is None:
        sys.exit(1)

    floor = month_end_str(2)  # 允许一个发布周期滞后：不早于上上月末
    if latest_raw < floor or latest_chip < floor:
        print(f"FAIL: 数据过旧 raw={latest_raw} chip={latest_chip} floor={floor}")
        sys.exit(1)
    if latest_raw[:7] != latest_chip[:7]:
        print(f"WARN: raw/chip 最新月份不一致 {latest_raw} vs {latest_chip}（不阻断，需人工看）")

    if not check_indrot(floor):
        sys.exit(1)

    print("VERIFY PASS")


if __name__ == "__main__":
    main()
