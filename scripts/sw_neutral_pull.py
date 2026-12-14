#!/usr/bin/env python3
"""SW 新因子库 10 张风格中性化表(*_Neutral)月末采样 → sw_neutral_monthend.csv(宽表, 列=估值_中性 等)。

中性化版=合成因子剔除共线风格后的残差强度, 对指增 TE 控制直接有用。日频表取月末（当月最后一个交易日，统一交易日历）。

2026-12-06 重写（台账 SZ3-091）：原来每表查「月末前 13 天」× 半个股票池，超过服务端行数上限，
每期只回约 2 成股票、近一年 10 列只有估值一列有值。现在每表只问月末那一天（股票池对半，每半不到 5000 行）。
  - 月度自动补新月（cron 每月 2～20 日每天一班）：只补文件里没有、已经走完的月份；
    近三个月里任一张表还没发布就整月不写、等下一班（原样退出，退出码 0）。
  - --rebuild：从 2016-01 起全部重拉，写到 --out 指的另一个文件（不动正本），核过再换；老月份偶发回空会隔两秒再问一遍。
  - 补完正本以后自动转 parquet（convert_monthly_to_parquet.py sw_neutral_monthend）。
用法:
    python3 sw_neutral_pull.py                                   # cron 用：补缺的月份，没有要补的就退出 0
    python3 sw_neutral_pull.py --rebuild --out /path/to/new.csv  # 全量重拉到别的文件
    python3 sw_neutral_pull.py --out /path/to/copy.csv --asof 2026-12-05 --only 2026-11-30   # 演练
"""
import argparse
import calendar
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, "/home/ubuntu/fmdata")
sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # sw_pull_common 与本脚本同目录
from fmdata.config import STORE_DIR  # noqa: E402
from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_CODE, SW_MCP_URL  # noqa: E402
from sw_pull_common import fetch_batches_fail_closed, sync_sw_universe  # noqa: E402
import trade_calendar as tc  # noqa: E402  统一交易日历：月末交易日从这里取

OUT = STORE_DIR / "factors/sw_neutral_monthend.csv"
UNI = STORE_DIR / "factors/sw_universe.csv"
CONVERT = Path("/home/ubuntu/fmdata/scripts/convert_monthly_to_parquet.py")
SLEEP = 0.25
START = "201601"
CST = timezone(timedelta(hours=8))

TABLES = {  # 英文表名 -> 中文列名(标准术语+首现注释: _中性=该风格剔除市值/行业等共线暴露后的残差强度)
    "CN_ASHARE_STYLE/Value_Neutral": "估值_中性",
    "CN_ASHARE_STYLE/Volatility_Neutral": "低波_中性",
    "CN_ASHARE_STYLE/Liquidity_Neutral": "低流动性_中性",
    "CN_ASHARE_STYLE/Momentum_Neutral": "动量_中性",
    "CN_ASHARE_STYLE/Reverse_Neutral": "反转_中性",
    "CN_ASHARE_STYLE/Size_Neutral": "市值_中性",
    "CN_ASHARE_STYLE/Growth_Neutral": "成长_中性",
    "CN_ASHARE_STYLE/Profitable_Neutral": "盈利_中性",
    "CN_ASHARE_STYLE/Dividend_Neutral": "红利_中性",
    "CN_ASHARE_STYLE/Analyst_Neutral": "分析师_中性",
}
COLS = list(TABLES.values())


def log(msg):
    print(f"[{datetime.now(CST).strftime('%F %T')}] {msg}", flush=True)


def fetch(cli, table, td, codes):
    for attempt in range(3):
        try:
            d = cli.call("factorlib_query_factor",
                         {"name": table, "start": td, "end": td, "codes": codes}, 120)
            return d.get("data", [])
        except Exception as e:  # noqa: BLE001
            log(f"ERROR {table} {td} try{attempt+1}: {str(e)[:120]}")
            time.sleep(5 * (attempt + 1))
    return None


def month_ends(asof, after=None):
    """2016-01 起到 asof 已经走完的每个月的月末交易日 → ['YYYY-MM-DD']；after 给了就只留它之后的。"""
    out, y, m = [], int(START[:4]), int(START[4:])
    while True:
        last = f"{y:04d}-{m:02d}-{calendar.monthrange(y, m)[1]:02d}"
        if last > asof:
            break
        td = tc.last_trading_day("A_SHARE", last)
        if td and (after is None or td > after):
            out.append(td)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def pull_month(cli, td, codes, strict):
    """这个月 10 张表各问月末那一天 → (本月各股的值 {code: {列: 值}}, 没回行的表)。
    strict（近三个月）时任一张表 0 行就算服务端还没发布 → (None, 没回行的表)；网络 / 服务端出错也是 (None, …)。"""
    half = (len(codes) + 1) // 2
    halves = (codes[:half], codes[half:])
    td8 = td.replace("-", "")
    recs, missing = {}, []

    def grab(table):
        # 双半批 fail-closed：任一半批静默空返回而他半有数 → 重握手重试一次，仍失败 → None（整月 [WAIT] 不写）
        rows = fetch_batches_fail_closed(
            lambda chunk, _t=table: fetch(cli, _t, td8, chunk), list(halves),
            reset_fn=lambda: setattr(cli, "_session", None),
            retries=1, sleep_sec=2.0, label=f"{td} {table}",
        )
        if rows is None:
            return None
        return [x for x in rows if str(x["TRADE_DATE"]) == td8]

    for table, col in TABLES.items():
        rows = grab(table)
        if rows is None:
            return None, [table]
        if not rows and not strict:      # 老月份偶发回空：隔两秒再问一遍，再认定服务端没有这张表
            time.sleep(2)
            rows = grab(table)
            if rows is None:
                return None, [table]
        if not rows:
            missing.append(table)
            if strict:
                return None, missing
            continue
        key = table.split("/")[-1]
        for x in rows:
            v = x.get(key)
            if v is None:
                v = next((v for k, v in x.items() if k not in ("TRADE_DATE", "CODE")), None)
            recs.setdefault(x["CODE"], {})[col] = v
    return recs, missing


def main():
    ap = argparse.ArgumentParser(description="SW 10 张风格中性化表的月末采样：补缺的月份，或全量重拉")
    ap.add_argument("--rebuild", action="store_true", help="从 2016-01 起全部重拉，写到 --out 指的另一个文件")
    ap.add_argument("--out", default=str(OUT), help="写到哪个文件（--rebuild 必须给一个正本以外的路径）")
    ap.add_argument("--asof", default=datetime.now(CST).strftime("%Y-%m-%d"), help="算到哪一天为止已经走完的月份")
    ap.add_argument("--only", default="", help="演练用：只拉这些月末交易日（逗号分隔 YYYY-MM-DD）")
    args = ap.parse_args()
    out = Path(args.out)
    if args.rebuild and out.resolve() == OUT.resolve():
        raise SystemExit("--rebuild 不能写正本，用 --out 指到别的文件")
    cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
    # 股票池并集刷新（只增不删；--rebuild 时仅在 UNI 存在时刷新）。
    # stock_list 由 UNI 相对推导；UNI 被测试指到 tmp 时它不存在 → 静默回退只读 UNI，彻底隔离。
    if not args.rebuild or UNI.exists():
        codes = sync_sw_universe(UNI, UNI.parents[1] / "reference/stock_list.csv")
    else:
        codes = pd.read_csv(UNI)["ts_code"].astype(str).tolist()
    have = set()
    if out.exists():
        have = set(pd.read_csv(out, usecols=["date"])["date"].astype(str))
    ends = month_ends(args.asof)
    if not args.rebuild:                 # 只补文件里最后一个月之后的
        done = max(have) if have else None
        ends = [d for d in ends if done is None or d > done]
        if not ends:
            log(f"ALREADY_UP_TO_DATE（已有到 {done}）")
            return 0
    if args.only:
        keep = set(args.only.split(","))
        ends = [d for d in ends if d in keep]
    log(f"universe={len(codes)} 已有 {len(have)} 个月；要拉 {len(ends)} 个"
        + (f"（{ends[0]}..{ends[-1]}）" if ends else ""))
    recent_from = str(pd.Timestamp(args.asof) - pd.Timedelta(days=100))[:10]
    appended, waited, gaps = 0, False, []
    for td in ends:
        if td in have:
            continue
        recs, missing = pull_month(cli, td, codes, td >= recent_from)
        if recs is None:
            log(f"[WAIT] {td}: {'、'.join(missing)} 还没发布（或拉取失败），整月不写，等下一班")
            waited = True
            break
        if not recs:
            log(f"[WAIT] {td}: 10 张表都是 0 行，等下一班")
            waited = True
            break
        if missing:
            log(f"{td}: 服务端这个月没有 {'、'.join(missing)}")
            gaps.append(td)
        new_df = pd.DataFrame([{"date": td, "ts_code": k, **v} for k, v in recs.items()])[["date", "ts_code"] + COLS]
        new_rows = len(new_df)   # 本月新增行数——日志打这个，不打 concat 后的历史总行数
        if args.rebuild:
            new_df.to_csv(out, mode="a", header=not out.exists(), index=False)
        else:
            old = pd.read_csv(out) if out.exists() else pd.DataFrame(columns=["date", "ts_code"] + COLS)
            merged = pd.concat([old, new_df], ignore_index=True)
            tmp = out.with_name(out.name + f".tmp.{os.getpid()}")   # 原子写：tmp 带 PID
            merged.to_csv(tmp, index=False)
            os.replace(tmp, out)
        appended += 1
        log(f"{td}: +{new_rows} 行，10 列里有值的 {int((new_df[COLS].notna().sum() > 0).sum())} 列")
        time.sleep(SLEEP)

    if args.rebuild and appended:
        df = pd.read_csv(out).drop_duplicates(["date", "ts_code"], keep="last")
        df = df.sort_values(["date", "ts_code"]).reset_index(drop=True)
        tmp = out.with_name(out.name + f".tmp.{os.getpid()}")
        df.to_csv(tmp, index=False)
        os.replace(tmp, out)
        log(f"consolidate: {len(df)} 行 / {df['date'].nunique()} 个月 -> {out}")
    if gaps:
        log(f"服务端缺表的月份 {len(gaps)} 个：{gaps[:12]}{' …' if len(gaps) > 12 else ''}")
    if appended and not args.rebuild and out.resolve() == OUT.resolve():
        r = subprocess.run([sys.executable, str(CONVERT), "sw_neutral_monthend"], capture_output=True, text=True)
        log(f"转 parquet rc={r.returncode}：{(r.stdout + r.stderr).strip().splitlines()[-1:]}")
        if r.returncode != 0:
            return 1
        try:   # 转完 parquet 后重建因子目录；失败不抛、仅记日志
            sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
            import factor_refresh_common as _frc
            _frc.rebuild_catalog()
            log("factor catalog 重建 OK")
        except Exception as e:  # noqa: BLE001
            log(f"factor catalog 重建失败(不影响数据): {str(e)[:120]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
