#!/usr/bin/env python3
"""Daily SW market refresh and low-priority history. Print only this run's report."""
import sys
from datetime import datetime, timedelta
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fmdata.sw_budget import CN, SWLimit

LABEL = {"daily_quota":"上游日限额已满（100次/天）", "local_limit":"本地每日调用上限",
         "history_reserved":"预留日常额度", "revision":"重叠收盘价不一致", "validation":"校验失败",
         "upstream_or_io":"上游或读写异常", "deferred":"限额后暂缓", "date_changed":"跨天暂停"}
NAMES = {"000905.SH":"中证500", "000852.SH":"中证1000", "HSI":"恒指",
         "IXIC":"纳指综合", "SPX":"标普500", "N225":"日经225"}


def next_run(now):
    for delta, hour in [(0,7),(0,19),(1,7)]:
        at = (now+timedelta(days=delta)).replace(hour=hour,minute=37,second=0,microsecond=0)
        if at > now:
            return at.strftime("%m-%d %H:%M")


def lag_text(code, last, due):
    from store.scripts import trade_calendar as cal
    text = NAMES.get(code,code)+" "+last
    if due == "check_calendar":
        return text+" 待核日历"
    market = {"HSI":"HK", "IXIC":"US", "SPX":"US"}.get(code,"A_SHARE")
    dates = cal.trading_days(market,last,due)
    count = sum(d.replace("-","")>last for d in (dates or []))
    return text+"→"+due+(f"（{count}个交易日）" if count else "")


def report(name, r):
    title = "指数" if name=="sw_index_daily" else "期货"
    if "latest" not in r:
        return title+"刷新异常，请查本班日志"
    failures, lag, latest = r["failures"], r["lag"], r["latest"]
    msg = f'{title}通过 {len(r["accepted"])}/{len(latest)}，新增 {r["added"]} 行'
    for kind in dict.fromkeys(failures.values()):
        group = [NAMES.get(c,c) for c,v in failures.items() if v==kind]
        msg += "。"+LABEL.get(kind,"异常")+" "+ "、".join(group)
    if lag:
        msg += "。落后 " + "、".join(lag_text(c,latest[c],d)
                                   for c,d in lag.items())
    if "N225" in latest and "N225" not in lag and failures:
        msg += "。日经225截至"+latest["N225"]+"，缺交易日历"
    return msg


def history():
    from fmdata.registry import load_recipe
    from fmdata.config import STORE_DIR
    from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_URL, SW_MCP_CODE
    from fmdata.sw_delivery import resume
    try:
        y = load_recipe("sw_index_daily")
        remaining = resume(_SwMcpClient(SW_MCP_URL, SW_MCP_CODE), y, STORE_DIR/y["file"],budget=2)
        print("申万历史待补区间", remaining)
    except SWLimit as exc:
        print("历史补录已暂停，"+LABEL.get(str(exc),"额度保护"))
    except Exception as exc:
        print("历史补录异常，保留已核验进度", type(exc).__name__)
        return 1
    return 0


def main():
    if sys.argv[1:] == ["--history"]:
        return history()
    if sys.argv[1:]:
        return 2
    from fmdata.config import STORE_DIR
    from vendor_jobs import indices, macro, futures
    now = datetime.now(CN)
    lines, failed = [], False
    try:
        line,issue=futures(STORE_DIR,now)
        lines.append(line)
        failed |= issue
    except Exception as exc:
        lines.append("期货未完成 "+type(exc).__name__)
        failed=True
    try:
        line, issue=indices(STORE_DIR,now)
        lines.append(line)
        failed |= issue
    except Exception as exc:
        lines.append("指数未完成 "+type(exc).__name__)
        failed=True
    try:
        lines.append("本地宏观新增 "+str(macro(STORE_DIR,now)))
    except Exception as exc:
        lines.append("本地宏观未齐 "+type(exc).__name__)
        failed=True
    now = datetime.now(CN)
    if failed:
        lines.append("未通过校验的序列保留旧值，下一班 "+next_run(now)+" 复查。")
    print(now.strftime("%Y-%m-%d %H:%M:%S"), " | ".join(lines), flush=True)
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
