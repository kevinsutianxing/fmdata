#!/usr/bin/env python3
"""SW 筹码 7 列月末截面全量(含新增 ADJUSTED_HOLDING_COST/ADJUSTED_COMPOSITE_CHIP_FACTOR/INDUSTRY_MV_NEUTRAL_SCORE)。

来源: CN_ASHARE_CHIP_MONTHLY(2015-01→2026-08) + CN_ASHARE_CHIP(日频表取 2026-09 起月末, 月度表停更后补位)。
用法: setsid nohup python3 sw_chip_full.py >> ~/fmdata/logs/sw_chip_full.log 2>&1 &
断点续跑: 已有 (date,code) 跳过。codes 对半分批规避 5000 行上限。
"""
import os
import sys
import time
from datetime import datetime

import pandas as pd

sys.path.insert(0, "/home/ubuntu/fmdata")
sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # sw_pull_common 与本脚本同目录
from fmdata.config import STORE_DIR
from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_URL, SW_MCP_CODE
from sw_pull_common import fetch_batches_fail_closed, sync_sw_universe

import trade_calendar as tcal

OUT = STORE_DIR / "factors/sw_chip_monthend_v2.csv"
UNI = STORE_DIR / "factors/sw_universe.csv"
SLEEP = 0.25


def log(msg):
    print(f"[{datetime.now().strftime('%F %T')}] {msg}", flush=True)


def fetch(cli, table, start, end, codes):
    for attempt in range(3):
        try:
            d = cli.call("factorlib_query_factor",
                         {"name": table, "start": start, "end": end, "codes": codes}, 120)
            return d.get("data", [])
        except Exception as e:
            log(f"ERROR {table} {start}-{end} try{attempt+1}: {str(e)[:120]}")
            time.sleep(5 * (attempt + 1))
    return None


def append(df):
    if df.empty:
        return 0
    header = not OUT.exists()
    df.to_csv(OUT, mode="a", header=header, index=False)
    return len(df)


def publish_guarded(m):
    """这个月要不要按「只认统一日历的月末交易日」取：只管上一个完整月——只有它可能还没发完（台账 SZ3-065）。
    更早的月份早已发齐，保持原来的逐日回走（2020-01 的筹码在服务端记在 01-31，不是交易日）。"""
    return m == pd.Period.now(freq="M") - 1


def month_end_trading_day(m):
    """统一交易日历里这个月最后一个交易日（'YYYYMMDD'）；日历读不到或没覆盖到返回 None。"""
    try:
        d = tcal.last_trading_day("A_SHARE", m.end_time.date())
    except Exception:
        d = None
    return tcal.to_yyyymmdd(d) if d else None


def month_grid():
    """回填月份范围（默认 2016-01..上个完整月；SW_CHIP_START / SW_CHIP_END 环境变量可覆盖，演练/测试用）。"""
    return pd.period_range(os.environ.get("SW_CHIP_START", "2016-01"),
                           os.environ.get("SW_CHIP_END", str(pd.Period.now(freq="M") - 1)), freq="M")


def main():
    cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
    # 股票池并集刷新：stock_list 里有而 universe 没有的新上市代码以 status=L 追加（只增不删）。
    # stock_list 由 UNI 相对推导（生产 UNI=/data/fmdata/store/factors/sw_universe.csv 时正好是
    # store/reference/stock_list.csv）；UNI 被测试指到 tmp 时它不存在 → 静默回退只读 UNI，彻底隔离。
    codes = sync_sw_universe(UNI, UNI.parents[1] / "reference/stock_list.csv")
    half = (len(codes) + 1) // 2
    halves = [codes[:half], codes[half:]]
    have = set()
    if OUT.exists():
        try:
            for chunk in pd.read_csv(OUT, chunksize=200000):
                have |= set(zip(chunk["date"], chunk["ts_code"]))
        except Exception:
            pass
    # 已有年月集合：整个月已在 OUT 里就整月跳过，不再每月重拉全部历史月
    have_months = {str(d)[:7] for d, _ in have}
    log(f"universe={len(codes)} 已有对={len(have)} 已有月={len(have_months)}")

    # 1) 全部走日频表 CN_ASHARE_CHIP(2016-01 起月度采样; 月度表 CHIP_MONTHLY 已实测为空壳, 弃用)
    #    上个完整月只查统一日历的月末交易日（没数=还没发布，整月跳过）；其余月份从日历月末往前逐日单日查询,
    #    首个非空日=月末实际交易日(单日×半宇宙≈2950行<5000)
    for m in month_grid():
        if str(m) in have_months:
            continue   # 该月已在 OUT，整月跳过（不再重拉）
        cal_day = month_end_trading_day(m) if publish_guarded(m) else None
        got = None
        days = [cal_day] if cal_day else [(m.end_time - pd.Timedelta(days=o)).strftime("%Y%m%d") for o in range(7)]
        for d in days:
            # 双半批 fail-closed：任一半批空返回而他半有数 → 重握手重试一次，仍失败返回 None → 该日/月不写
            rows = fetch_batches_fail_closed(
                lambda h, _d=d: fetch(cli, "CN_ASHARE_CHIP/CN_ASHARE_CHIP", _d, _d, h), halves,
                reset_fn=lambda: setattr(cli, "_session", None),
                retries=1, sleep_sec=2.0, label=f"{m} day{d}",
            )
            if rows is None:
                log(f"SKIP {m} day{d}: 拉取失败或半批静默空返回,留待续跑")
                break
            if rows:
                got = rows
                break
        if got is None:
            if cal_day:
                log(f"{m}: 月末交易日 {cal_day} 没取到数（服务端还没发布，或拉取失败），跳过")
            continue
        df = pd.DataFrame(got)
        df = df.rename(columns={"TRADE_DATE": "date", "CODE": "ts_code"})
        df["date"] = pd.to_datetime(df["date"], format="%Y%m%d").dt.date.astype(str)
        df = df[~df.apply(lambda x: (x["date"], x["ts_code"]) in have, axis=1)]
        n = append(df)
        have |= set(zip(df["date"], df["ts_code"]))
        log(f"{m}: +{n} 行")
        time.sleep(SLEEP)

    # 合并去重排序(单次; 原子写: tmp 带 PID + os.replace, 中断不留半截文件)
    if OUT.exists():
        df = pd.read_csv(OUT)
        df = df.drop_duplicates(subset=["date", "ts_code"], keep="last")
        df = df.sort_values(["date", "ts_code"]).reset_index(drop=True)
        tmp = OUT.with_name(OUT.name + f".tmp.{os.getpid()}")
        df.to_csv(tmp, index=False)
        os.replace(tmp, OUT)
        log(f"consolidate: {len(df)} rows -> {OUT}")
    log("CHIP V2 DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
