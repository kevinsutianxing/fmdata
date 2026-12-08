#!/usr/bin/env python3
"""Cboe 延迟日线全史 → cboe_historical 数据集 (GVRM 统一日线源).

数据源: https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/<TICKER>.json
  - 免费无授权 (延迟报价档); 2026-11-21 迁移 cdn→cdn-api 后必须带
    Referer: https://www.cboe.com/ (无此头一律 403, UA 无关)
  - 全史未复权 OHLCV 原始 bar; 指数 payload 数值是字符串, 统一数值化
  - 是静态文件 (S3 + CloudFront): 只有全史, 没有按日期取增量的参数。个股 / ETF 的文件
    每个开市日早晨 (美东 7 点多) 重新生成一次, 内容到前一个交易日为止 (2026-12-08 核对
    26 班日志: 22:33 和次日 06:09 两班拿到的是同一份文件); 指数文件每小时重新生成,
    当天收盘的棒当晚才出 (实测 17:09 还没有、19:10 有 3 个出了、另 3 个还没出; 这里按
    20:00 算), 周五的棒要到周六晚上才稳 (周六上午 09:33 取过 3 次, 2 次回的是非 JSON:
    11-28、12-05; 12-05 周六 20:10 出的文件六个指数都齐了)
  - 2026-12-08 起写表时按统一交易日历丢掉不在美股交易日上的行 (上游文件里带过假日的幻影 bar,
    2026-12-06 周日多过一根 _SPX); 日历判不了的日期 (2000 年以前、日历不可用) 照留。
    拆股调整等别的坏 bar 仍由消费端 GVRM 清洗层处理 (risk_monitor/providers/cboe.py)

产出 (STORE/market/cboe_historical/):
  cboe_historical_summary.csv  累计长表 (幂等, 按 (symbol,date) upsert,
                               后抓覆盖先抓 → CBOE 修正历史 bar 会传播)

标的清单: GVRM Cboe universe (2026-11-21 快照, config/universe.yaml):
  36 股/ETF + 指数 _RUT _SPX _VIX _VXN _SKEW _VVIX (下划线=CBOE 原生命名),
  共 42; 🔴 GVRM universe 变动时须同步本清单 (或 FMDATA_PARAMS 覆盖)。
  2026-11-21 起 GVRM sync-cboe-delayed 默认经 fmdata 本表取数, 直连降级为
  手动补数 (--source direct)。

cron: 06:09 (周二~六) / 22:33 (周二~五) / 13:33 (周日):
  22:33 档喂 GVRM 22:40 槽 (当晚收盘 bar 尽力而为, 指数先落地);
  06:09 档兜底 — 股票 bar ~22:30±落地, 迟到者次日晨必齐。

增量 (2026-12-08): 没点名标的时, 先按交易日历算出「上游现在应该已经有的最后一个
  交易日」(expected_available_date), 本地已经到的标的跳过、不调上游, 只取还没到的;
  没有一只要取就整班不调上游。日历不可用时退回「全部照取」。每取一个标的上游回的都是
  全史, 所以修正过的历史 bar 照旧每天跟着传播。要全部重取就点名 42 只。
  「应该已经有」的日期两类标的不一样: 个股 / ETF 是最近一个文件日的**前一个**交易日,
  指数是 20:00 (美东) 已经过去的最近一个交易日 (见 expected_available_date)。
  按这个规矩一周是: 周二~周五 22:33 那班各取 42 只 (上一交易日的 bar 早晨美东 7 点多
  才出, 所以不是「当晚收盘 bar」); 06:09 那班只补前一晚没取到的; 周二 06:09 那班取
  个股 / ETF 的上周五 bar; 周日 13:33 那班只取 6 个指数的上周五 bar (原先是周六 22:33
  那班, 那时指数文件多半还没生成好, 连着两个周六报了警)。

限流 / 拖慢 (2026-12-08): 和 IV 曲面脚本共用 cboe_fetch.py, 规矩只写那一份 (退避节奏、单次
  时限、全班的等待额度、请求间隔、交易日过滤; 起因和实测见那个文件的文件头)。班次上的取舍:
  全班的退避等待合计不超过 240 秒 (22:33 那班要赶 GVRM 22:40 的槽); 连续 2 只都因 Cboe
  拖慢没下完就整班停下、剩下的等下一班 (退出 1), 不在慢网络里干等。起因: 12-05、12-08 两天
  都是 06:09 那班被 CBOE 连着 429; 周三~周六的 06:09 那班拿到的其实是 7 个半小时前 22:33
  那班已经取过的同一份文件。

日志: 全部写 stdout、逐行 flush (原来 FAIL 行走 stderr、排在成功行前面, cron 告警
  只截日志末 5 行, 看不到原因); 末行列出失败的标的和原因。

退出码: 该取的标的里有取失败的、或者整班因 Cboe 拖慢停下 → exit 1 (cron 飞书告警);
单标的失败不影响其余。
取到了但上游还没出到那一天不算失败 (数据落不落后由 08:40 / 08:50 的看门狗判)。
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import sys
import time
import zoneinfo
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # -I 模式下脚本目录不在 sys.path
import cboe_fetch as cf  # noqa: E402 - 两个 Cboe 脚本共用的一层：退避、拖慢、交易日过滤

trade_calendar = cf.trade_calendar   # 日历模块缺失时是 None，各处退回原逻辑（回滚日历后脚本仍可用）
RetryBudget = cf.RetryBudget         # 下面几个名字留给读这个脚本的地方；数值只在 cboe_fetch.py 里定
pause_left = cf.pause_left

STORE = Path("/home/ubuntu/fmdata/store/market/cboe_historical")
SUMMARY_PATH = STORE / "cboe_historical_summary.csv"

_CAL_NOTICE_PRINTED = False  # 日历不可用的提示每进程最多打一次


def log(message: str = "") -> None:
    """写一行到 stdout 并立刻 flush。cron 把 stdout 和 stderr 并进同一份日志：不 flush
    的话本班的 FAIL 行会排到成功行前面，告警截日志末尾时就看不到原因。"""
    print(message, flush=True)


def expected_available_date(kind, now_utc=None):
    """上游现在应该已经有的最后一个交易日 ('YYYY-MM-DD', 和累计表 date 列同格式)；
    日历不可用返回 None（提示一次，调用方退回「全部照取」）。

    kind="stock"（36 只个股 / ETF）：文件是静态文件，每个开市日早晨（美东 7 点多）重新
    生成一次，内容到前一个交易日为止。答案 = 「最近一个已经出文件的开市日」的前一个
    开市日；美东 8 点以前当天的文件还没出，算前一个开市日出的那份。
      周三 09:33（美东，= 22:33 那班）→ 周二；周三 17:09（= 周四 06:09 那班）→ 周二；
      周六 → 周五出的文件 → 周四；周一 17:09（= 周二 06:09 那班）→ 上周五。
    kind="index"（6 个下划线开头的指数）：文件每小时重新生成，当天收盘的棒当晚才出
    （19:10 起陆续有，这里按 20:00 算）。答案 = 「20:00 已经过去的那天」及以前最近的开市日。
      周三 09:33 → 周二；周三 17:09 → 周二；周日 00:33（= 周日 13:33 那班）→ 周五；
      周一 17:09 → 周五。
    """
    global _CAL_NOTICE_PRINTED
    result = None
    if trade_calendar is not None and trade_calendar.available():
        now = now_utc or dt.datetime.now(dt.timezone.utc)
        if now.tzinfo is None:          # 兼容传 naive 时间：按 UTC 处理
            now = now.replace(tzinfo=dt.timezone.utc)
        try:
            local = now.astimezone(zoneinfo.ZoneInfo("America/New_York"))
            ready = INDEX_READY_ET if kind == "index" else FILE_READY_ET
            day = local.date() if local.time() >= ready else local.date() - dt.timedelta(days=1)
            published = trade_calendar.last_trading_day("US", day)
            if published:
                result = published if kind == "index" else trade_calendar.prev_trading_day("US", published)
        except Exception:              # 日历出任何问题都退回原逻辑，不能因此不抓数
            result = None
    if result is None and not _CAL_NOTICE_PRINTED:
        log("[calendar] 交易日历不可用，按原逻辑执行")
        _CAL_NOTICE_PRINTED = True
    return result


BASE_URL = "https://cdn-api.cboe.com/api/global/delayed_quotes/charts/historical/{}.json"
HEADERS = {
    "User-Agent": "Mozilla/5.0 fmdata-cboe-historical/1.0",
    "Referer": "https://www.cboe.com/",  # 🔴无此头一律 403 (cdn-api Cloudflare, 2026-11-21)
    "Accept": "application/json",
}
DEFAULT_TICKERS = [
    # 6 ETF
    "SPY", "QQQ", "IWM", "SOXQ", "SMH", "XLK",
    # 30 US stocks (monitor Cboe universe)
    "NVDA", "MSFT", "AAPL", "AMZN", "GOOGL", "META", "TSLA", "AVGO", "AMD",
    "PLTR", "MU", "TSM", "AMAT", "LRCX", "KLAC", "ASML", "ANET", "CDNS",
    "CEG", "CRDO", "CRM", "DDOG", "ETN", "MRVL", "NOW", "ORCL", "QCOM",
    "SNPS", "VRT", "VST",
    # 指数 (CBOE 原生下划线命名): RUT/SPX 收盘 + VIX/VXN/SKEW/VVIX 波动率指数
    "_RUT", "_SPX", "_VIX", "_VXN", "_SKEW", "_VVIX",
]
FIELDS = ["symbol", "date", "open", "high", "low", "close", "volume", "fetched_at"]
FILE_READY_ET = dt.time(8, 0)         # 个股 / ETF 的文件美东 7 点多出；8 点以后才把当天算作「文件已出」
INDEX_READY_ET = dt.time(20, 0)       # 指数的文件每小时出，当天收盘的棒 19:10 起陆续有，按 20:00 算
BACKOFF_TRANSIENT = cf.BACKOFF_TRANSIENT
BACKOFF_OTHER = cf.BACKOFF_OTHER
RETRY_BUDGET_S = cf.RETRY_BUDGET_S
MIN_SPACING_S = cf.MIN_SPACING_S


def _num(value):
    """'17.240000'→17.24, '0.0'→0, 坏值→None (数值化, 指数 payload 是字符串)."""
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return int(f) if f == int(f) else f


def _thin_history(payload: dict):
    """合格的全史 payload 回 None，否则回不合格的原因（按空文件那一类重试）。"""
    rows = payload.get("data") or []
    if rows and "date" in rows[0] and "close" in rows[0]:
        return None
    return f"empty/thin data ({len(rows)} rows)"


def fetch_history(ticker: str, timeout: int = 60, budget: RetryBudget | None = None,
                  fetcher: cf.Fetcher | None = None) -> dict:
    """取一个标的的全史 payload。退避、拖慢、全班的等待额度见 cboe_fetch；同一个班次传同一个 fetcher
    （连续几只都因拖慢失败时整班停下）。"""
    fetcher = fetcher if fetcher is not None else cf.Fetcher(budget, log=log)
    return fetcher.get_json(ticker, BASE_URL.format(ticker), HEADERS, _thin_history, timeout)


def parse_rows(payload: dict, ticker: str, fetched_at: str) -> list[dict]:
    """payload → FIELDS 行; 去重 keep-first (防御性, CBOE 正常无重复日期);
    不在美股交易日上的行丢掉 (上游文件里带过的假日幻影 bar; 日历判不了的日期照留)."""
    seen: set[str] = set()
    rows: list[dict] = []
    dropped: list[str] = []
    for item in payload.get("data", []):
        date = str(item.get("date", ""))
        if not date or date in seen:
            continue
        if cf.off_trading_day(date):
            dropped.append(date)
            continue
        seen.add(date)
        rows.append({
            "symbol": ticker,
            "date": date,
            "open": _num(item.get("open")),
            "high": _num(item.get("high")),
            "low": _num(item.get("low")),
            "close": _num(item.get("close")),
            "volume": _num(item.get("volume")),
            "fetched_at": fetched_at,
        })
    if dropped:
        log(f"[calendar] {ticker}: 丢掉 {len(dropped)} 行不在美股交易日上的（{dropped[0]}…{dropped[-1]}）")
    return rows


def upsert_cumulative(new_rows: list[dict], path: Path) -> None:
    """追加累计长表, 按 (symbol,date) upsert (后抓覆盖 → 修正传播)。
    每次重写都把不在美股交易日上的行丢掉：表里原有的和新取的一起查 (日历判不了的日期照留)。"""
    key_cols = ("symbol", "date")
    existing: dict[tuple, dict] = {}
    dropped: list[str] = []
    if path.exists():
        with open(path, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if cf.off_trading_day(r["date"]):
                    dropped.append(f"{r['symbol']} {r['date']}")
                    continue
                existing[tuple(r[k] for k in key_cols)] = r
    for r in new_rows:
        if cf.off_trading_day(r["date"]):
            dropped.append(f"{r['symbol']} {r['date']}")
            continue
        existing[tuple(str(r[k]) for k in key_cols)] = {k: r[k] for k in FIELDS}
    if dropped:
        shown = "、".join(dropped[:6]) + ("…" if len(dropped) > 6 else "")
        log(f"[calendar] 汇总表丢掉 {len(dropped)} 行不在美股交易日上的：{shown}")
    tmp = path.with_suffix(".csv.tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        for k in sorted(existing):  # (symbol, date) 均可字典序
            writer.writerow(existing[k])
    tmp.rename(path)


def latest_date_by_symbol(path: Path) -> dict:
    """累计表里每个标的的最大 date（'YYYY-MM-DD'）；文件不存在算空字典。
    读不了/解析坏也按空字典处理 (宁可多抓一次上游，也不因闸门异常漏抓)。"""
    latest: dict = {}
    if not path.exists():
        return latest
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                sym, d = r.get("symbol"), r.get("date") or ""
                if not sym or not d:
                    continue
                if d > latest.get(sym, ""):
                    latest[sym] = d
    except (OSError, csv.Error):
        return {}
    return latest


def main() -> int:
    started = dt.datetime.now().astimezone()
    log(f"[run] {started:%Y-%m-%d %H:%M:%S} {started.tzname()}")
    params = {}
    if os.environ.get("FMDATA_PARAMS"):
        try:
            params = json.loads(os.environ["FMDATA_PARAMS"]) or {}
        except json.JSONDecodeError:
            log("FMDATA_PARAMS not valid JSON, ignoring")
    named = bool(params.get("tickers"))
    tickers = [t.upper() for t in params.get("tickers", DEFAULT_TICKERS)]
    if named:
        log(f"FMDATA_PARAMS tickers override: {len(tickers)} names")

    # 增量闸门: 只对没点名的班次生效 (点名要标的的调用方是要数据的, 必须真抓)。
    # 只取「上游应该已经有、本地还没到」的标的; 没有一只要取就不调上游。
    if not named:
        expected = {k: expected_available_date(k) for k in ("stock", "index")}
        if expected["stock"] is not None and expected["index"] is not None:
            latest = latest_date_by_symbol(SUMMARY_PATH)
            due = [t for t in tickers
                   if latest.get(t, "") < expected["index" if t.startswith("_") else "stock"]]
            n_skip = len(tickers) - len(due)
            upto = f"个股 / ETF {expected['stock']}、指数 {expected['index']}"
            if not due:
                log(f"[calendar] 上游应已出到 {upto}，{len(tickers)}/{len(tickers)} 个标的都已到，"
                    f"本轮不调上游（没新数或重复运行）")
                if SUMMARY_PATH.exists():
                    # 内容不变也重写一遍：治理 Phase 4b 按这个文件的修改时间看这班跑没跑
                    # (fmdata-governance.py 的 US_CLOSE_BAND_SOURCES)，别改成「没新数就不写」。
                    upsert_cumulative([], SUMMARY_PATH)
                return 0
            if n_skip:
                log(f"[calendar] 上游应已出到 {upto}：{n_skip} 只已到、跳过，只取 {len(due)} 只")
            tickers = due

    STORE.mkdir(parents=True, exist_ok=True)
    budget = RetryBudget()
    fetcher = cf.Fetcher(budget, log=log)   # 全班共用：退避额度、连续几只因拖慢失败
    all_rows: list[dict] = []
    failed: list[str] = []
    why: dict[str, int] = {}
    not_tried = 0                          # 整班停下时没轮到的只数
    for i, ticker in enumerate(tickers, 1):
        started = time.monotonic()
        try:
            payload = fetch_history(ticker, budget=budget, fetcher=fetcher)
        except cf.AbortRun as exc:
            reason = str(exc).replace(f"fetch aborted for {ticker}: ", "", 1)
            failed.append(ticker)
            why[reason] = why.get(reason, 0) + 1
            not_tried = len(tickers) - i
            log(f"[{i}/{len(tickers)}] {ticker} FAIL: {reason}")
            log(f"[abort] Cboe 在拖慢，本班停在这里，没轮到的 {not_tried} 只等下一班")
            break
        except RuntimeError as exc:
            reason = str(exc).replace(f"fetch failed for {ticker}: ", "", 1)
            failed.append(ticker)
            why[reason] = why.get(reason, 0) + 1
            log(f"[{i}/{len(tickers)}] {ticker} FAIL: {reason}")
            continue
        fetched_at = str(payload.get("timestamp", ""))
        rows = parse_rows(payload, ticker, fetched_at)
        if not rows:
            failed.append(ticker)
            why["zero rows"] = why.get("zero rows", 0) + 1
            log(f"[{i}/{len(tickers)}] {ticker} FAIL: zero rows")
            continue
        all_rows.extend(rows)
        log(f"[{i}/{len(tickers)}] {ticker}: rows={len(rows)} "
            f"first={rows[0]['date']} last={rows[-1]['date']} ts={fetched_at}")
        time.sleep(pause_left(started))  # cdn-api 走 Cloudflare, 放缓节奏 (2026-11-21 迁移教训)

    if not all_rows:
        log("ERROR: zero rows fetched")
        return 1
    upsert_cumulative(all_rows, SUMMARY_PATH)
    log(f"cumulative: {SUMMARY_PATH} "
        f"(+{len(all_rows)} this run) tickers_ok={len(tickers) - len(failed) - not_tried}/{len(tickers)}"
        + (f" not_tried={not_tried}" if not_tried else ""))
    if failed:
        reasons = "；".join(f"{k} ×{v}" for k, v in why.items())
        log(f"failed tickers ({len(failed)}): {', '.join(failed)}｜{reasons}"
            + (f"｜整班停下，另有 {not_tried} 只没轮到" if not_tried else ""))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
