#!/usr/bin/env python3
"""美股K线 westock 主源拉取（2026-11-17，替换 EM 主源止血 QG 代理池）。

背景: EM push2his 经 QG 代理拒收率 ~96%（reuses=0 占 1335/1390），日均烧
~1800 IP 占池子 82%（usage log 实证）。westock data_kline 官方认证 API、
零代理消耗，2026-11-17 实测 36/36 全覆盖（含 ETF，usSPY/usXXX.OQ 均可）、
T+1 晨间已到棒、单标的 ~0.6s。

口径（X-007 余项 2026-11-26，前复权日收益续链）:
  主源用 westock data_kline fq=qfq（前复权，含分红/拆股调整）的日收益在
  EM 库存原历史上逐日续链，标签 westock_qfq；TSM/ASML 的 westock 前复权
  不可信（实测 TSM 近 5 年 1038 天差>1bp、ASML 跨境分红除息没调全），这两只
  用原始价（fq=bfq 不复权）续链、标签 westock_raw（过渡棒，当天有除息事件时
  有股息量级假跌）。fq 必须显式传: 省略时上游默认值会变（11-25 前不复权、
  11-26 实测前复权）。
    新棒 close = 库存最后一根 close × Π(1 + c_t/c_{t-1})（westock 序列内收益）
  open/high/low 按当日收盘同因子缩放（保留日内形状）。
  volume 原样；amount westock 有值。
  每场先跑「复核」段: 尾部 westock_qfq/westock_raw/westock 行（≤15 根）用
  gfclaw eq_us_quote_daily 全收益公式
    ret = day_last[t]/day_last[t-1] × restated_ratio[t]/restated_ratio[t-1] − 1
  逐行比对（容差 2e-4），差超容差即按 gfclaw 收益改写该棒、其后行按各自原
  收益重链、开高低同因子缩放，被订正行标签改 gfclaw_confirmed；gfclaw 缺该
  日 / 前一日不接 / 订正后 |r|>25% → 跳过或拒改（[confirm-*] 输出）；ETF
  （SPY/QQQ/IWM/XLK/SOXQ/SMH）gfclaw 无可靠复核口径，不复核。

护栏:
  - 异常棒即停（|r_t| > 25% 视为数据坏点，该标的记失败，防漂移放大）。
  - 拆股护栏（2026-11-26）: |r_t| >= 35%（SPLIT_SUSPECT_RET）时跳过 CBOE 确认——
    主源与 CBOE 都是不复权价，真拆股（如 10拆1 单日 -90%）两源会互相"确认"把坏点
    写进表；只认 gfclaw 调整后收益（prior_close_px 是除权口径）。确认失败该标的
    即停，错误串带 "SPLIT_SUSPECT:" 标记，cron-wrap 据此转备选链按除权口径补棒。
  - 增量只补 库存最后日期 之后的新棒；历史不动（复核段也只改尾部 ≤15 根
    westock 系行里被订正的棒，未涉及的行逐字节保留）。
  - 失败契约与 cron-wrap v3 对齐: exit 2 + stderr 打 "FAILED_SYMBOLS: A,B"。

用法: python3 fetch_us_equity_kline_westock.py [--dry-run] [--symbols A,B]
cron: 经 fetch_us_equity_kline_cron.sh（FUEK_CMD 默认已指本脚本）。
  日历可用且库存已到最近一个已收盘的美股交易日时逐只跳过, 不调上游 (休市日/重复运行)。
"""
import argparse
import csv
import fcntl
import io
import os
import json
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd  # noqa: E402

sys.path.insert(0, "/home/ubuntu/fmdata")
from fmdata.config import STORE_DIR  # noqa: E402

sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")  # 交易日历模块（只用标准库）
try:
    import trade_calendar  # noqa: E402
except ImportError:
    trade_calendar = None  # 日历模块缺失时退回原逻辑（回滚日历后脚本仍可用）

_CAL_NOTICE_PRINTED = False  # 日历不可用的 stderr 提示每进程最多打一次


def calendar_expected_us_trade_date(now=None):
    """日历可用时返回最近一个已收盘的美股交易日 ('YYYYMMDD', 和库存 last_date 同格式)；
    不可用返回 None（stderr 提示一次）。"""
    global _CAL_NOTICE_PRINTED
    session = None
    if trade_calendar is not None and trade_calendar.available():
        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None:          # 兼容传 naive 时间：按 UTC 处理
            now = now.replace(tzinfo=timezone.utc)
        try:
            session = trade_calendar.last_closed_session("US", now)
        except Exception:              # 日历出任何问题都退回原逻辑，不能因此不抓数
            session = None
    if session is None:
        if not _CAL_NOTICE_PRINTED:
            print("[calendar] 交易日历不可用，按原逻辑执行", file=sys.stderr)
            _CAL_NOTICE_PRINTED = True
        return None
    return trade_calendar.to_yyyymmdd(session)

OUT = Path(os.environ.get("FUEK_OUT", str(STORE_DIR / "market" / "us_equity_kline_em.csv")))
CBOE_CSV = Path(os.environ.get("FUEK_CBOE_CSV", str(STORE_DIR / "market" / "cboe_historical" / "cboe_historical_summary.csv")))
FMDATA = "http://127.0.0.1:1934"
SYMS = ["AAPL", "AMAT", "AMD", "AMZN", "ANET", "ASML", "AVGO", "CDNS", "CEG",
        "CRDO", "CRM", "DDOG", "ETN", "GOOGL", "IWM", "KLAC", "LRCX", "META",
        "MRVL", "MSFT", "MU", "NOW", "NVDA", "ORCL", "PLTR", "QCOM", "QQQ",
        "SMH", "SNPS", "SOXQ", "SPY", "TSLA", "TSM", "VRT", "VST", "XLK"]
MAX_RET = 0.25          # 单棒收益异常阈值
SPLIT_SUSPECT_RET = 0.35  # 拆股护栏: 主源与 CBOE 都是不复权, ≥35% 的单日变动不能由 CBOE 确认(真拆股两源会互相"确认"); gfclaw 的 prior_close_px 是除权调整口径, 可作裁判
SLEEP_BETWEEN = 1.0     # 官方 API 礼貌间隔

# ---- X-007 余项 (2026-11-26): 前复权口径 + gfclaw 全收益复核 ----
QFQ_UNTRUSTED = ("TSM", "ASML")   # westock 前复权不可信 → 用原始价续链(过渡棒)
GF_CONFIRM_SKIP = ("SPY", "QQQ", "IWM", "XLK", "SOXQ", "SMH")  # ETF 无 gfclaw 复核口径
CONFIRM_SOURCES = ("westock_qfq", "westock_raw", "westock")    # 可复核的行标签
PASS_SOURCES = ("gfclaw_fallback",)       # 本就是 gfclaw 除权口径的行: 不复核, 穿过去继续往前找候选
CONFIRM_TOL = 2e-4       # 与 gfclaw 全收益的容差(2bp)
CONFIRM_LOOKBACK = 15    # 复核只看尾部 N 行
SRC_QFQ, SRC_RAW, SRC_CONFIRMED = "westock_qfq", "westock_raw", "gfclaw_confirmed"
FIELDS = ["ts_code", "trade_date", "open", "high", "low", "close",
          "volume", "amount", "name", "source"]


def westock_kline(code: str, count: int = 120, fq="qfq"):
    """拉一个标的的日 K（返回按日期升序的 [{date,open,high,low,last,volume,amount}]）。

    fq="qfq" 前复权（默认）；"bfq" 不复权（TSM/ASML 过渡棒用）。fq=None 时不带
    fq 键——别这么调，上游默认值会变。
    """
    params = {"tool": "data_kline", "codes": code, "period": "day", "limit": count}
    if fq is not None:
        params["fq"] = fq
    req = urllib.request.Request(
        f"{FMDATA}/fetch/westock_query",
        data=json.dumps({"params": params}).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        json.loads(r.read())  # 触发拉取
    req2 = urllib.request.Request(f"{FMDATA}/data/westock_query")
    with urllib.request.urlopen(req2, timeout=30) as r:
        d = json.loads(r.read())
    rows = [x for x in d.get("data", []) if x.get("date")]
    rows.sort(key=lambda x: x["date"])
    return rows


def price_mode(sym: str):
    """该标的取哪种 K 线、贴什么标签 → (fq, source_label)。

    fq 一律显式传: 省略 fq（或传空串）时上游的默认值会变——2026-11-25 及以前默认
    不复权，2026-11-26 晚实测默认前复权；不复权要显式传 "bfq"（当天实测）。
    """
    if sym in QFQ_UNTRUSTED:
        return "bfq", SRC_RAW
    return "qfq", SRC_QFQ


def load_inventory():
    """读现有 csv → {sym: {last_date, last_close, name}}。"""
    inv = {}
    with open(OUT) as f:
        for r in csv.reader(f):
            if len(r) < 10 or r[0] == "ts_code":
                continue
            sym, d = r[0], r[1]
            prev = inv.get(sym)
            if prev is None or d > prev["last_date"]:
                inv[sym] = {"last_date": d, "last_close": float(r[5]),
                            "name": r[8] or sym}
    return inv



_CBOE_CACHE = None

def _cboe_close_map():
    global _CBOE_CACHE
    if _CBOE_CACHE is not None:
        return _CBOE_CACHE
    mp = {}
    if CBOE_CSV.exists():
        with open(CBOE_CSV, encoding="utf-8") as f:
            for r in csv.reader(f):
                if len(r) >= 6 and r[0] != "symbol":
                    try:
                        mp[(r[0], r[1])] = float(r[5])
                    except ValueError:
                        pass
    _CBOE_CACHE = mp
    return mp


def _confirm_big_move(sym: str, prev_ymd: str, cur_ymd: str, r_westock: float,
                      allow_cboe: bool = True):
    """超过 MAX_RET 时，依次用 CBOE 历史表与 gfclaw 日行情做双源交叉确认（容差 3%）。

    allow_cboe=False（拆股护栏, |r|>=SPLIT_SUSPECT_RET）: 主源与 CBOE 都是不复权价,
    ≥35% 的单日变动两源会互相"确认"坏点, 跳过 CBOE 只认 gfclaw 调整后收益
    （prior_close_px 是除权口径）。
    """
    if allow_cboe:
        cboe = _cboe_close_map()
        p0, p1 = cboe.get((sym, prev_ymd)), cboe.get((sym, cur_ymd))
        if p0 and p1 and p0 > 0:
            r_c = p1 / p0 - 1.0
            if abs(r_c - r_westock) <= 0.03:
                return True, f"cboe:{r_c:.2%}"
            return False, f"cboe偏差过大({r_c:.2%} vs {r_westock:.2%})"
    if os.environ.get("FUEK_DISABLE_GFCLAW") == "1":
        return False, "无第二源确认"
    try:
        scripts_dir = str(STORE_DIR.parent / "scripts")
        if scripts_dir not in sys.path:
            sys.path.insert(0, scripts_dir)
        from fetch_us_equity_kline_fallback import GF_MAP, _gfclaw_bars
        if sym in GF_MAP:
            gf = _gfclaw_bars(sym, prev_ymd, cur_ymd)
            if not gf.empty:
                cur_rows = gf[gf["mark_day"] == cur_ymd]
                if not cur_rows.empty:
                    row = cur_rows.iloc[0]
                    px = row["day_last_px"]
                    prior = row["prior_close_px"]
                    if not (prior and prior > 0):
                        prev_rows = gf[gf["mark_day"] == prev_ymd]
                        if not prev_rows.empty:
                            prior = prev_rows.iloc[0]["day_last_px"]
                    if px and prior and prior > 0:
                        r_g = float(px) / float(prior) - 1.0
                        if abs(r_g - r_westock) <= 0.03:
                            return True, f"gfclaw:{r_g:.2%}"
                        return False, f"gfclaw偏差过大({r_g:.2%} vs {r_westock:.2%})"
    except Exception:
        pass
    return False, "无第二源确认"

def build_rows(sym: str, bars: list, anchor_date: str, anchor_close: float, name: str,
               source_label: str = SRC_QFQ):
    """westock 棒 → 重定基后的新行列表。返回 (rows, err_or_None)。"""
    # 找锚定棒（<= anchor_date 的最后一根，用于算第一根新棒的收益）
    hist = [b for b in bars if b["date"].replace("-", "") <= anchor_date]
    if not hist:
        return None, f"westock 无 {anchor_date} 前的锚定棒"
    prev_close = float(hist[-1]["last"])
    raw_prev_date = hist[-1]["date"]
    new_bars = [b for b in bars if b["date"].replace("-", "") > anchor_date]
    if not new_bars:
        return [], None  # 已最新
    base = anchor_close
    raw_prev = prev_close
    out = []
    for b in new_bars:
        c = float(b["last"])
        if raw_prev <= 0:
            return None, "raw_prev<=0"
        r = c / raw_prev - 1.0
        if abs(r) > MAX_RET:
            if abs(r) >= SPLIT_SUSPECT_RET:
                # 拆股护栏: ≥35% 跳过 CBOE(不复权两源会互相确认坏点), 只认 gfclaw 调整后收益
                ok, reason = _confirm_big_move(sym, raw_prev_date, b["date"], r, allow_cboe=False)
                if not ok:
                    return None, (f"疑似拆股或异常波动 {b['date']} r={r:+.2%} ({reason}) 即停; "
                                  f"SPLIT_SUSPECT: {sym} {b['date']} {r:+.2%}")
            else:
                ok, reason = _confirm_big_move(sym, raw_prev_date, b["date"], r)
                if not ok:
                    return None, f"异常棒 {b['date']} r={r:.2%} ({reason}) 即停"
            print(f"  [cross-verified:{reason}] {sym} {b['date']} r={r:.2%}", flush=True)
        base = base * (1.0 + r)
        factor = base / c if c else 1.0
        amt_raw = b.get("amount")
        out.append({
            "ts_code": sym, "trade_date": b["date"].replace("-", ""),
            "open": round(float(b["open"]) * factor, 6),
            "high": round(float(b["high"]) * factor, 6),
            "low": round(float(b["low"]) * factor, 6),
            "close": round(base, 6),
            "volume": float(b["volume"]),
            "amount": (float(amt_raw) if amt_raw not in (None, "") else ""),
            "name": name, "source": source_label,
        })
        raw_prev = c
        raw_prev_date = b["date"]
    return out, None


# ---- X-007 余项 (2026-11-26): gfclaw 全收益复核 + 文本级原子改写 ----

def load_symbol_rows(sym: str):
    """读 OUT 里该标的全部行（按日期升序；数值列转 float，供复核段用）。"""
    out = []
    with open(OUT, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r.get("ts_code") != sym:
                continue
            row = dict(r)
            for c in ("open", "high", "low", "close", "volume"):
                v = row.get(c)
                row[c] = float(v) if v not in (None, "") else None
            out.append(row)
    out.sort(key=lambda r: r["trade_date"])
    return out


def gfclaw_returns(sym: str, start_ymd: str):
    """gfclaw eq_us_quote_daily 全收益日收益（复核裁判，公式同 rebuild_us_equity_kline_gfclaw.py）。

    返回 DataFrame(ymd, ret)：ymd=YYYYMMDD 字符串升序，
    ret = day_last[t]/day_last[t-1] × restated_ratio[t]/restated_ratio[t-1] − 1；
    返回查询到的全部日期（首行 ret=NaN）。查询从锚日往前多取 12 天：锚日那根的收益
    才算得出，复核端才能拿 gfclaw 的「前一日」去对库存的前一行；多出来的早期行不碍事。
    day_last_px / restated_ratio 缺失或 ≤0 的行不产出（复核端按「gfclaw 无此日」跳过）。
    查询异常原样抛出，由调用方处理。
    """
    from fmdata.gfclaw_store import query as gfq
    scripts_dir = str(STORE_DIR.parent / "scripts")
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    from fetch_us_equity_kline_fallback import GF_MAP
    a0 = datetime.strptime(start_ymd, "%Y%m%d") - timedelta(days=12)
    start = a0.strftime("%Y-%m-%d")
    r = gfq("eq_us_quote_daily", ticker_id=GF_MAP[sym], start=start, end="2099-01-01",
            columns=["ticker_id", "mark_day", "day_last_px", "restated_ratio"], limit=200)
    df = pd.DataFrame(r.get("data", []))
    if df.empty:
        return pd.DataFrame(columns=["ymd", "ret"])
    df["ymd"] = df["mark_day"].astype(str).str[:10].str.replace("-", "", regex=False)
    for c in ("day_last_px", "restated_ratio"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = (df[(df["day_last_px"] > 0) & (df["restated_ratio"] > 0)]
          .drop_duplicates("ymd").sort_values("ymd").reset_index(drop=True))
    if len(df) < 2:
        return pd.DataFrame(columns=["ymd", "ret"])
    ret = (df["day_last_px"] / df["day_last_px"].shift(1)
           * (df["restated_ratio"] / df["restated_ratio"].shift(1)) - 1.0)
    return pd.DataFrame({"ymd": df["ymd"].values, "ret": ret.values})


def span_confirm(sym: str, i: int, idx: list, rows: list, gf_ymd: list, gf_ret: dict):
    """gfclaw 缺了第 i 根那一天、其后却有数据：不整段停，核「库存前一行 → 缺口后第一根两边都有的日子」
    这一段的累计收益（逐日对账的公式连乘）。对得上返回那根的行下标（调用方把这一段里待确认的棒
    都算证实、只改标签、不改数值）；对不上或没法核就打印原因、返回 None（调用方照旧停）。
    拆股、除息落在缺口那天会在「对不上」这里被拦住：原始价的累计收益和全收益对不上，不会被当成证实。
    2026-12-03 立（台账 SZ3-080：gfclaw 美股日线缺 11-30，复核整段停，过渡棒订正不了）。"""
    anchor = rows[i - 1]["trade_date"]
    j = next((k for k in idx if k >= i and rows[k]["trade_date"] in gf_ret), None)
    if j is None:
        print(f"[confirm-skip] {sym} {rows[i]['trade_date']} gfclaw缺这一天(其后却有数据)", flush=True)
        return None
    end = rows[j]["trade_date"]
    gi = gf_ymd.index(end)
    gf_prev = gf_ymd[gi - 1] if gi else None
    if gf_prev != anchor:
        print(f"[confirm-skip] {sym} {end} gfclaw前一行不接({gf_prev or '无'}≠{anchor})", flush=True)
        return None
    r_gf = 1.0
    for x in gf_ymd:
        if anchor < x <= end:
            r_gf *= 1.0 + gf_ret[x]
    r_gf -= 1.0
    r_row = rows[j]["close"] / rows[i - 1]["close"] - 1.0
    n_bars = j - i + 1
    if abs(r_gf) > MAX_RET:
        print(f"[confirm-refuse] {sym} {end} gfclaw跨期收益 {r_gf:+.2%} 超 MAX_RET({MAX_RET:.0%})，不改", flush=True)
        return None
    if abs(r_gf - r_row) > CONFIRM_TOL * n_bars:
        print(f"[confirm-skip] {sym} {rows[i]['trade_date']} gfclaw缺这一天，{anchor}→{end} 的累计收益也对不上"
              f"(库存 {r_row:+.4%} vs gfclaw {r_gf:+.4%})，不改", flush=True)
        return None
    print(f"[confirm-span] {sym} gfclaw缺 {rows[i]['trade_date']}：{anchor}→{end} 跨 {n_bars} 根的累计收益对得上"
          f"(库存 {r_row:+.4%} vs gfclaw {r_gf:+.4%})，这一段算证实", flush=True)
    return j


def confirm_symbol(sym: str, rows: list, gf=None):
    """gfclaw 全收益复核：尾部可复核行从旧到新逐行比对，需订正则重链。

    rows: 该标的按日期升序的行（dict，键同 CSV 列名，数值已转 float）。
    gf:   预取的 gfclaw_returns 结果（None=自查）。
    返回要写回的行（订正行、其后被重链的行、只改标签的行）；没有要改的 → None。

    候选 = 从尾部往前数、标签在 CONFIRM_SOURCES 里的行（最多 CONFIRM_LOOKBACK 根）；
    gfclaw_fallback 行本来就是 gfclaw 除权口径，穿过去继续往前找；遇到别的标签就停。
      - 行内收益与 gfclaw 差 ≤ CONFIRM_TOL：数值不动。westock_raw / westock 行改标签
        gfclaw_confirmed（过渡棒已被 gfclaw 证实，之后不再算滞留）。
      - 差超容差：该棒按 gfclaw 收益改写（标签 gfclaw_confirmed），从它到最后一根候选
        之间的行按各自原收益重链，开高低同因子缩放。
      - gfclaw 还没有这一天的数据（正常滞后）：从这根起不再往后看，不出声。
      - gfclaw 的前一交易日 ≠ 库存前一交易日（中间有洞）：打 [confirm-skip]，停。
      - gfclaw 缺中间某一天、其后却有数据：核跨期累计收益（span_confirm）；对得上就把这一段里
        待确认的棒都算证实、接着往后复核，对不上才停。
      - gfclaw 收益 |r| > MAX_RET：打 [confirm-refuse]，只跳过这一棒，往后照常。
    """
    idx = []
    for i in range(len(rows) - 1, -1, -1):
        src = rows[i].get("source")
        if src in CONFIRM_SOURCES:
            idx.append(i)
            if len(idx) >= CONFIRM_LOOKBACK:
                break
        elif src in PASS_SOURCES:
            continue
        else:
            break
    if not idx:
        return None
    idx.reverse()
    a = idx[0] - 1                     # 锚行下标（第一根候选的前一行）
    if a < 0:
        return None                    # 候选段前面没有行，无从算收益
    if gf is None:
        gf = gfclaw_returns(sym, rows[a]["trade_date"])
    gf_ymd = list(gf["ymd"]) if gf is not None and len(gf) else []
    gf_ret = dict(zip(gf_ymd, (float(x) for x in gf["ret"]))) if gf_ymd else {}
    fix_map = {}                       # {行下标: (r_row, r_gf)}
    relabel = set()                    # 被证实无误、只改标签的行下标
    done_until = ""                    # 跨期核过的最后一根的日期（中间缺日子的那一段）
    for i in idx:
        d = rows[i]["trade_date"]
        if d <= done_until:
            continue
        if d not in gf_ret:
            if any(x > d for x in gf_ymd):
                # 2026-12-03（台账 SZ3-080）：中间缺一天不再整段停，改核跨期累计收益
                j = span_confirm(sym, i, idx, rows, gf_ymd, gf_ret)
                if j is None:
                    break
                relabel.update(k for k in range(i, j + 1) if rows[k]["source"] in (SRC_RAW, "westock"))
                done_until = rows[j]["trade_date"]
                continue
            break
        gi = gf_ymd.index(d)
        gf_prev = gf_ymd[gi - 1] if gi else None
        if gf_prev != rows[i - 1]["trade_date"]:
            print(f"[confirm-skip] {sym} {d} gfclaw前一行不接"
                  f"({gf_prev or '无'}≠{rows[i - 1]['trade_date']})", flush=True)
            break
        r_row = rows[i]["close"] / rows[i - 1]["close"] - 1.0
        r_gf = gf_ret[d]
        if abs(r_gf - r_row) <= CONFIRM_TOL:
            if rows[i]["source"] in (SRC_RAW, "westock"):
                relabel.add(i)
            continue
        if abs(r_gf) > MAX_RET:
            print(f"[confirm-refuse] {sym} {d} gfclaw收益 {r_gf:+.2%} "
                  f"超 MAX_RET({MAX_RET:.0%})，不改", flush=True)
            continue
        fix_map[i] = (r_row, r_gf)
    touched = sorted(fix_map.keys() | relabel)
    if not touched:
        return None
    first = touched[0]
    orig_closes = [r["close"] for r in rows]   # 重链要用原收益, 先留快照防自我污染
    prev_new = rows[first - 1]["close"]
    out, shifted = [], False
    last = idx[-1]                        # 最后一根候选; 其后紧挨着的 gfclaw_fallback 行也在同一条链上
    while last + 1 < len(rows) and rows[last + 1].get("source") in PASS_SOURCES:
        last += 1
    for i in range(first, last + 1):      # 中间穿过去的 gfclaw_fallback 行按原收益跟着重链(标签不变)
        row = rows[i]
        old_close = row["close"]
        changed = False
        if i in fix_map:
            r_row, r_gf = fix_map[i]
            new_close = prev_new * (1.0 + r_gf)
            row["source"] = SRC_CONFIRMED
            print(f"[confirm-fix] {sym} {row['trade_date']} "
                  f"原收益 {r_row:+.4%} → gfclaw {r_gf:+.4%}", flush=True)
            shifted = changed = True
        elif shifted:
            new_close = prev_new * (old_close / orig_closes[i - 1])
            changed = True
        else:
            new_close = old_close
        if new_close != old_close:
            factor = new_close / old_close if old_close else 1.0
            for c in ("open", "high", "low"):
                if row.get(c) is not None:
                    row[c] = round(row[c] * factor, 6)
            row["close"] = round(new_close, 6)
        prev_new = new_close
        if i in relabel and row["source"] != SRC_CONFIRMED:
            row["source"] = SRC_CONFIRMED
            changed = True
        if changed:
            out.append(row)
    return out or None


def rewrite_rows(replacements: dict) -> int:
    """文本级原子改写（X-007）：未涉及的行逐字节原样保留（LF/CRLF 行尾各自保留），
    被替换行按原列序经 csv.writer(lineterminator="") 重生成后接回该行原行尾；
    写 OUT+".x007.tmp"（flush+fsync）后 os.replace；全程持有与续接段同一把
    flock（FUEK_LOCK 可覆盖）。返回实际替换行数；key 找不到打 [rewrite-miss] 不计入。
    """
    lock_path = os.environ.get("FUEK_LOCK", "/tmp/us_equity_kline_em.lock")
    replaced, found = 0, set()
    with open(lock_path, "w") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        with open(OUT, "rb") as f:
            raw = f.read()
        parts = []
        for ln in raw.splitlines(keepends=True):
            key = None
            try:
                text = ln.decode("utf-8")
            except UnicodeDecodeError:
                text = None
            if text is not None:
                body, eol = text, ""
                for suffix in ("\r\n", "\n", "\r"):
                    if body.endswith(suffix):
                        body, eol = body[:-len(suffix)], suffix
                        break
                try:
                    fields = next(csv.reader([body]), None)
                except csv.Error:
                    fields = None
                if fields and len(fields) >= 2:
                    key = (fields[0], fields[1])
            row = replacements.get(key) if key is not None else None
            if row is not None:
                sio = io.StringIO()
                csv.writer(sio, lineterminator="").writerow(
                    [row.get(c, "") for c in FIELDS])
                parts.append((sio.getvalue() + eol).encode("utf-8"))
                found.add(key)
                replaced += 1
            else:
                parts.append(ln)
        if replaced:
            tmp = Path(str(OUT) + ".x007.tmp")
            with open(tmp, "wb") as f:
                f.write(b"".join(parts))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, OUT)
    for k in sorted(set(replacements) - found):
        print(f"[rewrite-miss] {k[0]} {k[1]}", flush=True)
    return replaced


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--symbols", help="只拉指定标的(逗号分隔)")
    args = ap.parse_args()

    syms = args.symbols.split(",") if args.symbols else SYMS

    # ---- 复核段（先于续接）: gfclaw 全收益订正已入库尾棒; 这一段出错不算失败标的 ----
    n_fix = n_err = 0
    n_checked = 0
    for sym in syms:
        if sym in GF_CONFIRM_SKIP:
            continue
        n_checked += 1
        try:
            fixed = confirm_symbol(sym, load_symbol_rows(sym))
        except Exception as e:
            n_err += 1
            print(f"[confirm-error] {sym} {type(e).__name__}", flush=True)
            continue
        if not fixed:
            continue
        if args.dry_run:
            n_fix += len(fixed)
            print(f"[confirm-done] {sym} 订正 {len(fixed)} 行 (dry-run 不写)", flush=True)
            continue
        try:
            n = rewrite_rows({(r["ts_code"], r["trade_date"]): r for r in fixed})
        except Exception as e:
            n_err += 1
            print(f"[confirm-error] {sym} 改写失败 {type(e).__name__}", flush=True)
            continue
        n_fix += n
        print(f"[confirm-done] {sym} 订正 {n} 行", flush=True)
    print(f"[confirm] 复核 {n_checked} 只: 订正 {n_fix} 行, 异常 {n_err} 只", flush=True)

    inv = load_inventory()
    expected_session = calendar_expected_us_trade_date()
    failed, appended = [], 0
    new_rows = []
    for i, sym in enumerate(syms):
        try:
            meta = inv.get(sym)
            if expected_session and meta and meta["last_date"] >= expected_session:
                print(f"[calendar] {sym} 已到最近一个已收盘的美股交易日({expected_session})，不调上游", flush=True)
                continue        # 不调上游、不计失败、不 sleep（sleep 在 try 块之后，continue 自然跳过）
            fq, label = price_mode(sym)
            bars = westock_kline(f"us{sym}", fq=fq)
            if not bars:
                failed.append(sym)
                print(f"[fail] {sym}: westock 空数据")
                continue
            if not meta:
                failed.append(sym)
                print(f"[fail] {sym}: EM 库存无此标的(不做 bootstrap)")
                continue
            rows, err = build_rows(sym, bars, meta["last_date"],
                                   meta["last_close"], meta["name"], source_label=label)
            if err:
                failed.append(sym)
                print(f"[fail] {sym}: {err}")
            elif rows:
                new_rows.extend(rows)
                print(f"[ok:{len(rows)}棒] {sym} {meta['last_date']}→{rows[-1]['trade_date']}")
            else:
                print(f"[latest] {sym} 已最新({meta['last_date']})")
        except Exception as e:
            failed.append(sym)
            print(f"[fail] {sym}: {str(e)[:80]}")
        if i < len(syms) - 1:
            time.sleep(SLEEP_BETWEEN)

    if new_rows and not args.dry_run:
        new_rows.sort(key=lambda r: (r["trade_date"], r["ts_code"]))
        lock_path = os.environ.get("FUEK_LOCK", "/tmp/us_equity_kline_em.lock")
        with open(lock_path, "w") as lf:
            fcntl.flock(lf, fcntl.LOCK_EX)
            with open(OUT, "a", newline="") as f:
                w = csv.DictWriter(f, fieldnames=FIELDS)
                w.writerows(new_rows)
                f.flush()
                os.fsync(f.fileno())
        appended = len(new_rows)
    print(f"[{'dry-run' if args.dry_run else 'done'}] {OUT} 新增 {appended or len(new_rows)} 行 "
          f"失败={failed or '无'}")
    if failed:
        print(f"FAILED_SYMBOLS: {','.join(failed)}")
        sys.exit(2)


if __name__ == "__main__":
    main()
