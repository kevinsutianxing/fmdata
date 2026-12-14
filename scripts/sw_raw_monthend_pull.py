#!/usr/bin/env python3
"""SW 新因子库原始值月度宽表: 24 张表 → sw_raw_monthend_v2.csv (43 列, 原始值非z)。

背景: get_factor_value 临时停用且替代 get_factor_series 与其口径又不一致(一天两换) —
放弃服务端z口径, 统一原始值(研究层 RankIC/池内z 都不依赖服务端z; R26 实战即值上再z)。
筹码 7 列已有 sw_chip_monthend_v2.csv; 行业轮动走行业层测试, 不在本表。
用法: setsid nohup python3 sw_raw_monthend_pull.py >> ~/fmdata/logs/sw_raw_monthend_pull.log 2>&1 &
月末交易日: 上个完整月按统一交易日历取(没数=服务端还没发布, 整月跳过); 更早的月份逐日回走。codes 对半; 断点续跑按 (date,ts_code)。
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

OUT = STORE_DIR / os.environ.get("SW_OUT", "factors/sw_raw_monthend_v2.csv")
UNI = STORE_DIR / "factors/sw_universe.csv"
SLEEP = 0.15

# 表名 -> {原始列名后缀: 中文短列名}
TABLES = {
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_VALUE": {"__EP": "EP", "__BP": "BP", "__SP": "SP", "__CFP": "CFP"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_VOLATILITY": {"__IVOL20": "IVOL20", "__IVOL60": "IVOL60", "__IRSQ20": "IRSQ20", "__IRSQ60": "IRSQ60"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_LIQUIDITY": {"__TURN20": "TURN20", "__TURN60": "TURN60", "__AMIHUD20": "AMIHUD20"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_MOMENTUM": {"": "MOMENTUM"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_REVERSE": {"__REV1M": "REV1M", "__REV3M": "REV3M"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_SIZE": {"": "SIZE"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_GROWTH": {"__INCOME_GROWTH": "INCOME_GROWTH", "__PROFIT_GROWTH": "PROFIT_GROWTH"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_ROE": {"__ROE": "ROE", "__ROA": "ROA", "__DELTA_ROE": "DELTA_ROE", "__DELTA_ROA": "DELTA_ROA"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_SUE": {"__SUE": "SUE", "__SUR": "SUR"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_ANALYST": {"__UP_RATIO": "UP_RATIO", "__CHG_CONSENSUS": "CHG_CONSENSUS"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_DIVIDEND": {"": "DIVIDEND"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Value": {"": "估值"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Volatility": {"": "低波"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Liquidity": {"": "低流动性"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Analyst": {"": "分析师"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Momentum": {"": "动量"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Reverse": {"": "反转"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Size": {"": "市值"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Growth": {"": "成长"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Profitable": {"": "盈利"},
    "CN_ASHARE_STYLE/CN_ASHARE_STYLE_COMPOSITE_Dividend": {"": "红利"},
    "CN_ASHARE_ML/CN_ASHARE_ML_LGBM": {"": "GBM量价"},
    "CN_ASHARE_ML/CN_ASHARE_ML_RF": {"": "RF量价"},
    "CN_ASHARE_ML/CN_ASHARE_ML_XGB": {"": "XGB量价"},
}


FIXED_COLS = ["date", "ts_code"] + [short for m in TABLES.values() for short in m.values()]


def log(msg):
    print(f"[{datetime.now().strftime('%F %T')}] {msg}", flush=True)


def fetch(cli, table, d, codes):
    for attempt in range(3):
        try:
            r = cli.call("factorlib_query_factor", {"name": table, "start": d, "end": d, "codes": codes}, 120)
            return r.get("data", [])
        except Exception as e:
            log(f"ERROR {table} {d} try{attempt+1}: {str(e)[:100]}")
            time.sleep(4 * (attempt + 1))
    return None


SIZE_TABLE = "CN_ASHARE_STYLE/CN_ASHARE_STYLE_SIZE"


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
            for chunk in pd.read_csv(OUT, usecols=["date", "ts_code"], chunksize=200000):
                have |= set(zip(chunk["date"], chunk["ts_code"]))
        except Exception:
            pass
    log(f"universe={len(codes)} 已有对={len(have)} tables={len(TABLES)}")

    months = pd.period_range(os.environ.get("SW_START", "2016-01"),
                         os.environ.get("SW_END", str(pd.Period.now(freq="M") - 1)), freq="M")
    for m in months:
        date_str = str(m.end_time.date())
        if sum(1 for c in codes[:50] if (date_str, c) in have) >= 30:
            log(f"{m}: 已有,跳过")
            continue
        # 上个完整月只认统一日历的月末交易日：没数就是服务端还没发布，整月跳过，不往前找
        # （往前找会把前一个交易日的值记成月末，台账 SZ3-065）。日历读不到、或不是上个完整月，才逐日回走。
        cal_day = month_end_trading_day(m) if publish_guarded(m) else None
        month_day = cal_day
        if cal_day is not None:
            probe = fetch(cli, SIZE_TABLE, cal_day, codes[:50])
            if probe is None:
                log(f"{m}: 月末交易日 {cal_day} 探测失败,跳过")
                continue
            if not probe:
                log(f"{m}: 月末交易日 {cal_day} 服务端还没出,跳过")
                continue
        else:
            # 逐日回走找月末实际交易日
            for day_off in range(10):
                d = (m.end_time - pd.Timedelta(days=day_off)).strftime("%Y%m%d")
                probe = fetch(cli, SIZE_TABLE, d, codes[:50])
                if probe:
                    month_day = d
                    break
                if probe is None:
                    break
            if month_day is None:
                log(f"{m}: 找不到月末交易日,跳过")
                continue
        cells = {}  # ts_code -> {col: val}
        not_ready = []  # 这一天没取到数的表（拉取失败或半批静默空返回）
        for table, colmap in TABLES.items():
            # 双半批 fail-closed：任一半批空返回而他半有数 → 重握手重试一次，仍失败返回 None → 整月不写
            rows = fetch_batches_fail_closed(
                lambda h, _t=table, _d=month_day: fetch(cli, _t, _d, h), halves,
                reset_fn=lambda: setattr(cli, "_session", None),
                retries=1, sleep_sec=2.0, label=f"{m} {table}@{month_day}",
            )
            if rows is None:
                log(f"WARN {m} {table}: 失败或半批静默空返回,留待续跑")
                not_ready.append(table)
                continue
            if cal_day is not None and not rows:
                log(f"WARN {m} {table}: 月末交易日 {cal_day} 没数")
                not_ready.append(table)
                continue
            tname = table.split("/")[-1]
            for x in rows:
                key = x["CODE"]
                if key not in cells:
                    cells[key] = {}
                for suf, short in colmap.items():
                    cells[key][short] = x.get(tname + suf)
        if not_ready:
            # 有表没发齐 / 拉取失败 / 半批空返回就整月先不写：写了一半，之后按 (date,ts_code) 跳过，
            # 空列永远补不上。即使日历读不到（cal_day=None 的逐日回走月）也一样——绝不冻结半残月。
            log(f"{m}: 有 {len(not_ready)}/{len(TABLES)} 张表在 {month_day} 没取到数,整月先不写")
            continue
        recs = [{"date": date_str, "ts_code": k, **v} for k, v in cells.items()
                if (date_str, k) not in have]
        if recs:
            df = pd.DataFrame(recs).reindex(columns=FIXED_COLS)
            header = not OUT.exists()
            df.to_csv(OUT, mode="a", header=header, index=False)
            have |= set(zip(df["date"], df["ts_code"]))
            log(f"{m} (day {month_day}): +{len(df)} 行")
        else:
            log(f"{m}: 0 新行")
        time.sleep(SLEEP)

    # 2026-11-04: 排序合并步骤移除(3.6G 小机全文件排序 OOM; 固定 schema 后乱序无碍分析层)
    log("RAW MONTHEND DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
