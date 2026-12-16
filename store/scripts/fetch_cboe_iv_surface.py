#!/usr/bin/env python3
"""Cboe 延迟期权链快照 → 个股/ETF IV surface 数据集 (cboe_iv_surface).

数据源: https://cdn-api.cboe.com/api/global/delayed_quotes/options/<TICKER>.json
  - 免费无授权 (延迟报价, 15min 延迟档)
  - 🔴 延迟报价无历史 → 本脚本每次取数即冻结快照归档 (PIT 由归档构造)
  - 2026-11-21 Cboe 迁移: cdn.cboe.com 307→cdn-api.cboe.com, 旧链落入 Cloudflare
    challenge 全量 403 (11-19/11-20 已部分失败, 11-21 全灭)。新 host 必须带
    Referer: https://www.cboe.com/ (无 Referer 一律 403, UA 无关)。
    备份: ~/config-backups/fetch_cboe_iv_surface.py.bak.cdnapi-20261121

产出 (STORE/market/cboe_iv_surface/):
  raw/<TICKER>_<YYYYMMDD>.json.gz   原始链归档 (observed_at 纪律的正本)
  summary_<YYYYMMDD>.csv            当次快照 surface
  iv_surface_summary.csv            累计长表 (recipe file, 追加+按 key 去重)

标的清单: global-volatility-risk-monitor 的 Cboe universe (2026-11-07 sync 报告):
  30 美股 + RUT + 6 ETF (SPY/QQQ/IWM/SOXQ/SMH/XLK); IV 指数 VIX/VXN/SKEW/VVIX 无链不含。
  经 FMDATA_PARAMS {"tickers":[...]} 可覆盖 (子集/扩列)。

聚合口径 (每标的每快照):
  到期桶 tenor_bucket ∈ {30,60,90,180,365} = 不重叠窗口 (0,30]/(30,60]/(60,90]/(90,180]/(180,365]
  天数, 桶内取最近到期日 (term structure 点)。
  delta 桶: |delta| ∈ {0.25,0.5,0.75} × {C,P}, 带 ±0.125 取 iv 均值;
  带内空 (深度虚值/流动性差) → 退化为带外最近单合约, iv_type 标 _nearest_fallback。
  iv 为 Cboe 报价侧计算的年化 IV (小数), 🔴 非 RV 冒充; 筛 iv>0 且 0.05≤|delta|≤0.95。

observed_at: Cboe payload timestamp 原样保留 (UTC, 快照生成时刻);
snapshot_date: 归属美股交易日 (UTC<12 点归前一天), 周六收盘后抓档=周五, 见 us_trade_date()。
按自然日算出来落在周末 / 假日的 (Cboe 周末会把文件重新生成一遍) 往前挪到最近一个交易日; 表里只留
交易日上的快照 (2026-12-08 起; 此前 11-07 周六、11-22 周日各被记成过一期, 和日线脚本一个规矩)。

替代源 (2026-12-03, 台账 SZ3-081): Cboe 的链归属日落后于期望交易日时, 改用 Nasdaq 网站的公开期权链
(全市场合并报价, 有买卖价、没有 IV) —— 远期取不贴现的看跌看涨平价、利率取 0, 用虚值那一边的买卖中间价
反解 IV, 实值那一边沿用同一个 IV; delta = N(d1), 认沽是 N(d1)−1。这种口径和 Cboe 同一天的曲面对过账:
18 只还在更新的标的 540 格, 逐格差中位 0.4 个波动率点。替代源的行 source / iv_type 标 nasdaq_*、iv30 为空,
observed_at 是取数时刻, 归属日取 Nasdaq info 接口的最近交易日。

cron: 周二~周六 06:07 CST (= 美股周一~五收盘后约 1 小时)。
没点名标的、日历可用且最近已收盘交易日的日汇总不少于上一交易日时直接跳过，不调上游（休市日/重复运行）。

对 Cboe 的规矩 (2026-12-08): 和日线脚本 fetch_cboe_historical.py 共用 cboe_fetch.py, 只写那一份 ——
限流退避 (429 / 5xx / 空文件 / 源站一时拒掉的 403)、被拖慢时不干等 (限流时不回 429, 把文件拖成 1~2 KB/s 地给)、
全班的等待额度、相邻请求的间隔。连续 2 只都因拖慢失败就整班停下, 剩下的等下一班。
日志全部写 stdout、逐行 flush (cron 告警截的是日志末 5 行)。

退出码 (2026-12-08 改): 日历可用时, 期望交易日没有取到的标的 (请求失败、Cboe 停更又换不了源、整班停下)
有一只就 exit 1 (cron 飞书告警) —— 这种缺口只有当天到次日美股开盘前补得回来, 得早点知道; 原先
「失败超过 20% 才告警」让 12-04、12-07 的缺口悄悄过去。日历不可用时照旧按请求失败的比例算。
"""
from __future__ import annotations

import csv
import datetime as dt
import gzip
import json
import math
import os
import re
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))  # -I 模式下脚本目录不在 sys.path
import cboe_fetch as cf  # noqa: E402 - 两个 Cboe 脚本共用的一层：退避、拖慢、交易日过滤

trade_calendar = cf.trade_calendar   # 日历模块缺失时是 None，各处退回原逻辑（回滚日历后脚本仍可用）
RETRY_BUDGET_S = cf.RETRY_BUDGET_S   # 全班的退避等待合计上限（和日线脚本一样）
MIN_SPACING_S = cf.MIN_SPACING_S     # 相邻两次请求至少隔这么久（和日线脚本一样；原先是固定睡 1.5 秒）
pause_left = cf.pause_left

_CAL_NOTICE_PRINTED = False  # 日历不可用的提示每进程最多打一次


def log(message: str = "") -> None:
    """写一行到 stdout 并立刻 flush。cron 把 stdout 和 stderr 并进同一份日志：不 flush 的话
    前面的行会排到最后、末尾的清单反而不在日志末尾，告警截日志末 5 行时看不到。"""
    print(message, flush=True)


def calendar_expected_us_trade_date(now_utc=None):
    """日历可用时返回最近一个已收盘的美股交易日 ('YYYYMMDD')；不可用返回 None（stderr 提示一次）。"""
    global _CAL_NOTICE_PRINTED
    session = None
    if trade_calendar is not None and trade_calendar.available():
        now = now_utc or dt.datetime.now(dt.timezone.utc)
        if now.tzinfo is None:          # 兼容传 naive 时间：按 UTC 处理
            now = now.replace(tzinfo=dt.timezone.utc)
        try:
            session = trade_calendar.last_closed_session("US", now)
        except Exception:              # 日历出任何问题都退回原逻辑，不能因此不抓数
            session = None
    if session is None:
        if not _CAL_NOTICE_PRINTED:
            log("[calendar] 交易日历不可用，按原逻辑执行")
            _CAL_NOTICE_PRINTED = True
        return None
    return trade_calendar.to_yyyymmdd(session)


STORE = Path("/home/ubuntu/fmdata/store/market/cboe_iv_surface")
BASE_URL = "https://cdn-api.cboe.com/api/global/delayed_quotes/options/{}.json"
HEADERS = {
    "User-Agent": "Mozilla/5.0 fmdata-cboe-iv-surface/1.0",
    "Referer": "https://www.cboe.com/",  # 🔴无此头一律 403 (cdn-api Cloudflare, 2026-11-21)
    "Accept": "application/json",
}
# ---- 替代源: Nasdaq 公开期权链 (2026-12-03 立, 台账 SZ3-081) ----
# Cboe 的延迟报价文件对部分标的会停更 (12 月初有 16 只停在 11-20~11-30: 请求都成功, 内容不动)。
NASDAQ_CHAIN_URL = "https://api.nasdaq.com/api/quote/{}/option-chain"
NASDAQ_INFO_URL = "https://api.nasdaq.com/api/quote/{}/info"
NASDAQ_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}
NASDAQ_ASSET_CLASS = {"SPY": "etf", "QQQ": "etf", "IWM": "etf", "SOXQ": "etf", "SMH": "etf", "XLK": "etf"}
                                # ETF 按 etf, 其余按 stocks; 指数类 (RUT) Nasdaq 没有这条链, 仍只靠 Cboe
NASDAQ_SOURCE = "nasdaq_option_chain"
NASDAQ_IV_TYPE = "nasdaq_mid_iv_bandmean"
NASDAQ_CHAIN_DAYS = 400          # 链取到 400 天后的到期日 (曲面最长用到 365 天)
DEFAULT_TICKERS = [
    # 6 ETF
    "SPY", "QQQ", "IWM", "SOXQ", "SMH", "XLK",
    # 30 US stocks (monitor Cboe universe)
    "NVDA", "MSFT", "AAPL", "AMZN", "GOOGL", "META", "TSLA", "AVGO", "AMD",
    "PLTR", "MU", "TSM", "AMAT", "LRCX", "KLAC", "ASML", "ANET", "CDNS",
    "CEG", "CRDO", "CRM", "DDOG", "ETN", "MRVL", "NOW", "ORCL", "QCOM",
    "SNPS", "VRT", "VST",
    # Russell 2000 指数期权
    "RUT",
]
TENOR_BUCKETS = [(0, 30), (30, 60), (60, 90), (90, 180), (180, 365)]
DELTA_TARGETS = [0.25, 0.50, 0.75]
DELTA_BAND = 0.125

FIELDS = [
    "snapshot_date", "observed_at", "ticker", "underlying_close", "iv30",
    "tenor_bucket", "tenor_days", "expiry", "option_type",
    "delta_target", "delta_mean", "n_contracts", "strike_min", "strike_max",
    "iv_mean", "iv_min", "iv_max", "open_interest_sum", "volume_sum",
    "iv_type", "unit", "source",
]


INDEX_TICKERS = {"RUT"}  # 指数类: '_' 前缀才是正名 (2026-11-24)


def _has_options(payload: dict):
    """合格的链回 None，否则回不合格的原因（按空文件那一类重试）。"""
    data = payload.get("data")
    opts = data.get("options", []) if isinstance(data, dict) else []
    return None if opts else f"empty options ({len(opts)})"


def fetch_chain(ticker: str, timeout: int = 60, fetcher: cf.Fetcher | None = None) -> dict:
    """抓单标的延迟链 JSON; 指数类 (RUT) 优先试 '_' 前缀, 失败再退回裸名。
    退避、拖慢、全班的等待额度见 cboe_fetch; 同一个班次传同一个 fetcher (连续几只都因拖慢失败时整班停下)。"""
    variants = (ticker, f"_{ticker}" if not ticker.startswith("_") else ticker[1:])
    if ticker in INDEX_TICKERS:
        # 2026-11-24: 裸名 RUT 在 cdn-api 恒 403 (11-13~11-24 每批白费 2 次请求 + 6s), '_RUT' 才是正名
        variants = variants[::-1]
    fetcher = fetcher if fetcher is not None else cf.Fetcher(log=log)
    last_err = None
    for sym in variants:
        try:
            return fetcher.get_json(sym, BASE_URL.format(sym), HEADERS, _has_options, timeout)
        except cf.AbortRun:
            raise                       # 整班停下的信号原样往上传，不再试别的写法
        except cf.SlowFailure as exc:   # 被拖慢：换一个写法也是被拖慢，不白等（连击按「只」数，不按写法数）
            raise RuntimeError(f"all variants failed for {ticker}: "
                               f"{str(exc).replace(f'fetch failed for {sym}: ', '', 1)}") from None
        except RuntimeError as exc:
            last_err = str(exc).replace(f"fetch failed for {sym}: ", "", 1)
            log(f"  [warn] {sym}: {last_err}")
    raise RuntimeError(f"all variants failed for {ticker}: {last_err}")


def _nasdaq_get(url: str, params: dict, timeout: int = 40, retries: int = 2) -> dict:
    """Nasdaq 接口: 带浏览器请求头取 JSON, 只返回 data。data 为空 (不认识的代码、下线) 按失败处理。"""
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url + "?" + urllib.parse.urlencode(params), headers=NASDAQ_HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
            if not isinstance(payload.get("data"), dict):
                raise RuntimeError(f"data 为空: {str(payload.get('status') or payload)[:120]}")
            return payload["data"]
        except Exception as exc:  # noqa: BLE001 - 网络错误逐次隔离
            last_err = f"{type(exc).__name__}: {exc}"
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"Nasdaq {url.rsplit('/', 2)[-2]} 失败: {last_err}")


def _num(value):
    """'"12.5"' / '"--"' / None → 12.5 / None / None。"""
    try:
        return float(str(value).replace(",", "").replace("$", ""))
    except (TypeError, ValueError):
        return None


_TS_RE = re.compile(r"(?P<day>[A-Z][a-z]{2} \d{1,2}, \d{4})"
                   r"(?: (?P<hour>\d{1,2}):(?P<minute>\d{2}) (?P<ampm>AM|PM) ET)?")
_REGULAR_SESSION = (9 * 60 + 30, 16 * 60)   # 美股常规时段 (美东 09:30–16:00), 当天零点起的分钟数


def _parse_nasdaq_ts(text) -> tuple[str, int | None]:
    """info 的时间戳 → (YYYYMMDD, 当天零点起的分钟数; 只写日期的是 None)。认不出抛 ValueError。
    三种写法: 'Dec 7, 2026'、'Dec 7, 2026 11:20 PM ET'、'Closed at Dec 7, 2026 4:00 PM ET'。"""
    found = _TS_RE.search(str(text or ""))
    if not found:
        raise ValueError(f"认不出的时间戳: {text!r}")
    session = dt.datetime.strptime(found.group("day"), "%b %d, %Y").date().strftime("%Y%m%d")
    if not found.group("hour"):
        return session, None
    hour = int(found.group("hour")) % 12 + (12 if found.group("ampm") == "PM" else 0)
    return session, hour * 60 + int(found.group("minute"))


def _regular_close(ticker: str, info: dict) -> tuple[str, float]:
    """info 的一次响应 → (常规时段的日期, 常规收盘价); 认不出抛 ValueError, 没有收盘价抛 RuntimeError。
    primaryData 在美股「Closed」时就是常规收盘, 时间戳只有日期; 盘后 / 夜盘 / 盘前换成那个时段的最后一笔,
    时间戳带时刻, 常规收盘价和日期在 secondaryData; 常规时段内带时刻的那一笔是盘中即时价, 照用。"""
    primary = info.get("primaryData") or {}
    session, minute = _parse_nasdaq_ts(primary.get("lastTradeTimestamp"))
    block = primary
    if minute is not None and not (_REGULAR_SESSION[0] <= minute <= _REGULAR_SESSION[1]):
        block = info.get("secondaryData") or {}   # 没有常规收盘就不能用盘后的价
        session, _ = _parse_nasdaq_ts(block.get("lastTradeTimestamp"))
    close = _num(block.get("lastSalePrice"))
    if close is None or close <= 0:
        raise RuntimeError(f"{ticker} info 没有常规时段的收盘价: {block.get('lastSalePrice')!r}")
    return session, close


NASDAQ_INFO_SAMPLES = 3             # info 取几次 (见 nasdaq_underlying)
NASDAQ_FORWARD_TOLERANCE = 0.01     # 收盘价离期权链平价远期最多差这么多 (2026-12-08 实测 36 只都在 ±0.45% 内)
NASDAQ_FORWARD_TOLERANCE_HARD = 0.05  # 期权链自带的末笔给收盘价背了书 (见 _close_vouched_for) 才放宽到这么多
_LAST_TRADE_RE = re.compile(r"LAST TRADE:\s*\$([\d,.]+)\s*\(AS OF ([A-Za-z]{3} \d{1,2}, \d{4})")


def nasdaq_underlying(ticker: str) -> list[tuple[str, float]]:
    """info 取 NASDAQ_INFO_SAMPLES 次, 返回出现过的 (常规交易日 YYYYMMDD, 常规收盘价) 候选, 出现多的在前。
    2026-12-08 修, 台账 SZ3-085: 原先只认时间戳「只有日期」那一种, 正式班次 06:07 CST 正是美东盘后,
    必然解析失败、退回 Cboe 停更的旧链。
    这个接口还偶发把不是收盘价的数放进 secondaryData、照样标着「Closed at」(同日实测 ASML, 差 1.5%,
    有时连续几次都是它), 所以单次、甚至过半数都不可信: 这里只收集候选, 哪个是常规收盘价由 nasdaq_chain
    拿期权链的平价远期来定。一次都没取到就报错 (use_fallback 接住, 留 Cboe 的)。"""
    got = []
    for i in range(NASDAQ_INFO_SAMPLES):
        info = _nasdaq_get(NASDAQ_INFO_URL.format(ticker),
                           {"assetclass": NASDAQ_ASSET_CLASS.get(ticker, "stocks")})
        try:
            got.append(_regular_close(ticker, info))
        except ValueError:          # 这一次的格式认不出: 记成 None, 以另外几次为准
            got.append(None)
        if i + 1 < NASDAQ_INFO_SAMPLES:
            time.sleep(1)
    votes: dict[tuple[str, float], int] = {}
    for value in got:
        if value is not None:
            votes[value] = votes.get(value, 0) + 1
    if not votes:
        raise RuntimeError(f"{ticker} info 取了 {NASDAQ_INFO_SAMPLES} 次都没拿到常规收盘价: {got}")
    return sorted(votes, key=votes.get, reverse=True)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _black76(cp: str, forward: float, strike: float, years: float, vol: float) -> float:
    """利率取 0 的 Black-76 (不贴现)。"""
    d1 = (math.log(forward / strike) + 0.5 * vol * vol * years) / (vol * math.sqrt(years))
    d2 = d1 - vol * math.sqrt(years)
    if cp == "C":
        return forward * _norm_cdf(d1) - strike * _norm_cdf(d2)
    return strike * _norm_cdf(-d2) - forward * _norm_cdf(-d1)


def _implied_vol(cp: str, price, forward: float, strike: float, years: float):
    """中间价反解 IV (二分)。中间价不比内在价值高 (贴现后) 就不算, 返回 None。"""
    intrinsic = max(0.0, forward - strike if cp == "C" else strike - forward)
    if price is None or price <= intrinsic * 1.0005:
        return None
    lo, hi = 0.01, 5.0
    for _ in range(60):
        mid = 0.5 * (lo + hi)
        if _black76(cp, forward, strike, years, mid) > price:
            hi = mid
        else:
            lo = mid
    return 0.5 * (lo + hi)


def _parity_forward(strikes: dict):
    """不贴现的看跌看涨平价给的远期: 认购中间价 − 认沽中间价 由正变负的两档行权价之间线性插值。
    贴现、带利率的写法反而和 Cboe 的 IV 对不上 (利率 4% 时半年期的曲面低 1~2 个波动率点)。
    两边都要有买价 (>0) 和卖价; 能用的不到两档、或差值不变号 → 取差值绝对值最小的那档。"""
    pts = []
    for k, sides in strikes.items():
        c_bid, c_ask = sides["C"][0], sides["C"][1]
        p_bid, p_ask = sides["P"][0], sides["P"][1]
        if None in (c_bid, c_ask, p_bid, p_ask) or c_bid <= 0 or p_bid <= 0:
            continue
        pts.append((k, 0.5 * (c_bid + c_ask) - 0.5 * (p_bid + p_ask)))
    if len(pts) < 2:
        return None
    pts.sort()
    for (k0, d0), (k1, d1) in zip(pts, pts[1:]):
        if d0 >= 0 >= d1 and d0 != d1:
            return k0 + (k1 - k0) * d0 / (d0 - d1)
    return min(pts, key=lambda p: abs(p[1]))[0]


def _chain_last_trade(chain: dict) -> tuple[str, float] | None:
    """期权链响应顶层的 lastTrade ('LAST TRADE: $132.66 (AS OF DEC 15, 2026)') → (归属日 YYYYMMDD, 末笔价)。
    没有这一行、或认不出 (格式变了、价格 / 日期不是数) 返回 None。"""
    found = _LAST_TRADE_RE.search(str((chain or {}).get("lastTrade") or ""))
    if not found:
        return None
    try:
        day = dt.datetime.strptime(found.group(2), "%b %d, %Y").date().strftime("%Y%m%d")
    except ValueError:
        return None
    price = _num(found.group(1))
    return (day, price) if price and price > 0 else None


def _close_vouched_for(snap: dt.date, close: float, chain: dict, forward: float) -> bool:
    """收盘价离平价远期超过了 NASDAQ_FORWARD_TOLERANCE 时, 看期权链自带的末笔能不能给这个收盘价背书
    (2026-12-16): 链的归属日就是这一天、末笔价就是这个收盘价 → 收盘价没错, 是期权的收盘报价没跟上股价尾盘的
    急涨急跌 (冷门合约; 12-09 / 12-10 / 12-15 的 KLAC、SOXQ、CRDO 都是这样: 收盘价和官方日线一致, 远期差
    1.1%~2.0%, 原先一律当错值扔掉、缺一期)。曲面本来就按各到期日的平价远期算, 收盘价只是记在行里, 这种链照用。
    返回 True 的条件: 背书成立, 且没差到 NASDAQ_FORWARD_TOLERANCE_HARD 以外。链里没有这一行、认不出、
    日期或价格对不上、差得离谱 → False (调用处照旧不要这个链)。"""
    last = _chain_last_trade(chain)
    if last is None or last[0] != snap.strftime("%Y%m%d") or abs(last[1] - close) >= 0.005:
        return False
    return abs(close / forward - 1) <= NASDAQ_FORWARD_TOLERANCE_HARD


def archive_rejected_nasdaq(ticker, snap, expiry, candidates, close, forward, chain):
    """Keep one diagnostic record per ticker and session, outside the accepted archive."""
    if not re.fullmatch(r"[A-Z0-9._-]{1,16}", ticker):
        return
    folder = STORE / "rejected_nasdaq"
    folder.mkdir(mode=0o700, exist_ok=True)
    target = folder / f"{ticker}_{snap:%Y%m%d}.json.gz"
    if target.exists():
        return
    selected = []
    active = False
    header = expiry.strftime("%B %d, %Y").replace(" 0", " ")
    for row in (chain.get("table") or {}).get("rows", ()):
        group = row.get("expirygroup")
        if group:
            active = group.replace(" 0", " ") == header
        elif active:
            selected.append(row)
    selected.sort(key=lambda row: abs((_num(row.get("strike")) or 0.0) - forward))
    info = {
        "ticker": ticker, "session_date": snap.isoformat(),
        "expiry": expiry.isoformat(), "candidate_closes": candidates,
        "selected_close": close, "parity_forward": forward,
        "captured_at": dt.datetime.now(dt.timezone.utc).isoformat(),
        "source_timestamp": chain.get("lastTradeTimestamp") or chain.get("asOf"),
        "matched_expiry_rows": len(selected), "quotes_near_forward": selected[:128],
    }
    with tempfile.NamedTemporaryFile(dir=folder) as temp:
        with gzip.open(temp.name, "wt", encoding="utf-8") as fh:
            json.dump(info, fh, ensure_ascii=False)
        try:
            os.link(temp.name, target)
        except FileExistsError:
            pass


def nasdaq_chain(ticker: str) -> dict:
    """Nasdaq 期权链 → 和 Cboe 同形的链 (options 里每个合约有 iv / delta / open_interest / volume)。
    每个到期日: 远期取平价; 每档行权价的 IV 只用虚值那一边的中间价算, 实值那一边沿用同一个 IV。
    期权链是常规时段的收盘买卖价, 配的必须是常规收盘价: info 的几个候选里, 离最近一个到期日的平价远期
    最近的那个才是 (2026-12-08)。"""
    candidates = nasdaq_underlying(ticker)
    snap = dt.datetime.strptime(candidates[0][0], "%Y%m%d").date()
    close = None
    chain = _nasdaq_get(NASDAQ_CHAIN_URL.format(ticker), {
        "assetclass": NASDAQ_ASSET_CLASS.get(ticker, "stocks"), "fromdate": snap.isoformat(),
        "todate": (snap + dt.timedelta(days=NASDAQ_CHAIN_DAYS)).isoformat(),
        "excode": "oprac", "callput": "callput", "money": "all", "type": "all", "limit": "20000"})
    by_expiry, group = {}, None
    for r in (chain.get("table") or {}).get("rows") or []:
        if r.get("expirygroup"):            # 每个到期日先来一行表头
            group = dt.datetime.strptime(r["expirygroup"], "%B %d, %Y").date()
            continue
        strike = _num(r.get("strike"))
        if group is None or strike is None:
            continue
        by_expiry.setdefault(group, {})[strike] = {
            "C": (_num(r.get("c_Bid")), _num(r.get("c_Ask")), int(_num(r.get("c_Openinterest")) or 0),
                  int(_num(r.get("c_Volume")) or 0)),
            "P": (_num(r.get("p_Bid")), _num(r.get("p_Ask")), int(_num(r.get("p_Openinterest")) or 0),
                  int(_num(r.get("p_Volume")) or 0)),
        }
    options = []
    forward_checked = False
    for expiry, strikes in sorted(by_expiry.items()):
        days = (expiry - snap).days
        if days <= 0:
            continue
        forward = _parity_forward(strikes)
        if forward is None:
            continue
        if not forward_checked:
            # 最近一个算得出远期的到期日应和收盘价挨着 (2026-12-08 实测 36 只都在 ±0.45% 内; 那天 ASML 的
            # 错值差 1.33%)。候选里离它最近的才是常规收盘价; 连最近的都差得远, 这个链不要 ——
            # 期权链自带的末笔给收盘价背了书的除外 (2026-12-16, 见 _close_vouched_for)。
            forward_checked = True
            session, close = min(candidates, key=lambda c: abs(c[1] / forward - 1))
            if session != snap.strftime("%Y%m%d"):
                raise RuntimeError(f"{ticker} 离平价远期最近的收盘价属于 {session}, 不是 {snap:%Y%m%d}, 不要")
            if abs(close / forward - 1) > NASDAQ_FORWARD_TOLERANCE and _close_vouched_for(snap, close, chain, forward):
                log(f"  [fallback-lag] {ticker}: 收盘价 {close} 离 {expiry:%Y-%m-%d} 到期的平价远期 {forward:.4f} "
                    f"差 {abs(close / forward - 1):.2%}, 期权链自带的末笔对得上, 照用")
            elif abs(close / forward - 1) > NASDAQ_FORWARD_TOLERANCE:
                try:
                    archive_rejected_nasdaq(ticker, snap, expiry, candidates, close, forward, chain)
                except (OSError, ValueError, TypeError) as exc:
                    log(f"  [diagnostic] {ticker}: rejection evidence archive failed ({type(exc).__name__})")
                raise RuntimeError(f"{ticker} info 的收盘价 {close} 离期权链平价远期 {forward:.4f} 超过 "
                                   f"{NASDAQ_FORWARD_TOLERANCE:.0%}, 不可信")
        years = days / 365.0
        vols = {}
        for k, sides in strikes.items():
            cp = "C" if k >= forward else "P"       # 虚值的那一边
            bid, ask = sides[cp][0], sides[cp][1]
            if bid and ask is not None:
                vol = _implied_vol(cp, 0.5 * (bid + ask), forward, k, years)
                if vol is not None:
                    vols[k] = vol
        for k, vol in sorted(vols.items()):
            d1 = (math.log(forward / k) + 0.5 * vol * vol * years) / (vol * math.sqrt(years))
            for cp, delta in (("C", _norm_cdf(d1)), ("P", _norm_cdf(d1) - 1.0)):
                bid, ask, open_interest, volume = strikes[k][cp]
                options.append({"option": f"{ticker:<6}{expiry:%y%m%d}{cp}{int(round(k * 1000)):08d}",
                                "iv": round(vol, 6), "delta": round(delta, 4),
                                "bid": bid, "ask": ask, "open_interest": open_interest, "volume": volume})
    if not options:
        raise RuntimeError(f"{ticker} Nasdaq 期权链算不出任何合约 (到期日 {len(by_expiry)} 个)")
    return {"timestamp": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "data": {"close": close, "iv30": None, "options": options},
            "_origin": {"source": NASDAQ_SOURCE, "iv_type": NASDAQ_IV_TYPE, "session_date": session}}


def parse_option_symbol(sym: str):
    """AAPL270219P00035000 → (root, date(2027,2,19), 'P', 350.0)。自右向左: 8位行权/1000 + C/P + YYMMDD。"""
    strike = int(sym[-8:]) / 1000.0
    cp = sym[-9].upper()
    ymd = sym[-15:-9]
    expiry = dt.date(2000 + int(ymd[:2]), int(ymd[2:4]), int(ymd[4:6]))
    return sym[:-15], expiry, cp, strike


def us_trade_date(observed_at: str) -> str:
    """observed_at (UTC) → 归属的美股交易日 YYYYMMDD: UTC<12 点归前一天
    (美股收盘后晚间抓档 22:xx UTC 保留当日; 深夜/次日凌晨 01:xx UTC 归前一交易日)。
    cron 周二~周六 06:07 CST (美股周一~五收盘后约 1 小时) 恒为收盘后, 手动补抓也基本覆盖; observed_at 原样保留为权威。
    这样算出来落在周末 / 假日的, 往前挪到最近一个交易日 (Cboe 周末会把文件重新生成一遍, 时间戳落在周末,
    内容还是上一个交易日收盘的: 11-07 周六、11-22 周日各被记成过一期); 日历不可用时照自然日规则。"""
    d = dt.datetime.strptime(observed_at[:10], "%Y-%m-%d")
    if dt.time.fromisoformat(observed_at[11:19]) < dt.time(12, 0):
        d -= dt.timedelta(days=1)
    return cf.trading_day_on_or_before(d).replace("-", "")


def expected_us_trade_date(now_utc: dt.datetime | None = None) -> str:
    """本次运行期望的归属日: 先问交易日历 (最近一个已收盘的美股交易日, 休市日不再
    被自然日规则当成「该有的交易日」); 日历不可用时退回原自然日规则 — 对一个时戳
    等于当前 UTC 时间的 payload 调 us_trade_date。
    用于 stale 检测: CBOE 侧 payload 冻结在旧日期时, 归属日会落后于此 (2026-11-23~25
    17 只标的假绿教训: 请求全成功但 payload 停更, tickers_ok=37/37 无任何提示)。"""
    cal = calendar_expected_us_trade_date(now_utc)
    if cal is not None:
        return cal
    ts = (now_utc or dt.datetime.now(dt.timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return us_trade_date(ts)


def print_run_header() -> tuple[str, str]:
    """打印运行头 (run_start + expected 归属日)。此前日志无任何时间戳, 排障只能靠推断。"""
    run_start = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    expected = expected_us_trade_date()
    log(f"=== run_start={run_start} expected_us_trade_date={expected} ===")
    return run_start, expected


def check_stale(ticker: str, observed_at: str, snapshot_date: str, expected_date: str) -> bool:
    """payload 归属日落后于期望归属日 → stale (只提示, 不改退出码; 退出码仍只由
    「聚合行数为 0」决定, 部分 stale 的告警由每日数据巡检负责, 此处不重复)。"""
    if snapshot_date < expected_date:
        log(f"[stale] {ticker}: observed_at={observed_at} 归属 {snapshot_date}（落后于 {expected_date}）")
        return True
    return False


def aggregate(payload: dict, ticker: str, observed_at: str, snapshot_date: str) -> list[dict]:
    data = payload.get("data", {})
    # 行的 source / iv_type: Cboe 的链用默认值, 替代源的链自带 _origin
    origin = payload.get("_origin") or {"iv_type": "cboe_delayed_iv_bandmean",
                                        "source": "cboe_global_delayed_quotes"}
    close = data.get("close")
    # payload 顶层 iv30 为百分数点 (如 25.386 = 25.386%), 统一为 annualized_decimal
    iv30_raw = data.get("iv30")
    iv30 = round(iv30_raw / 100, 6) if isinstance(iv30_raw, (int, float)) else None
    rows = []
    by_expiry: dict[dt.date, list] = {}
    for o in data.get("options", []):
        try:
            root, expiry, cp, strike = parse_option_symbol(o["option"])
        except (ValueError, KeyError):
            continue
        iv = o.get("iv") or 0
        delta = o.get("delta")
        if iv <= 0 or delta is None:
            continue
        adelta = abs(delta)
        if adelta < 0.05 or adelta > 0.95:
            continue
        by_expiry.setdefault(expiry, []).append((cp, strike, iv, delta, adelta,
                                                o.get("open_interest") or 0,
                                                o.get("volume") or 0))
    today = dt.datetime.strptime(snapshot_date, "%Y%m%d").date()
    for lo, hi in TENOR_BUCKETS:
        # 桶内最近到期 = term structure 点
        expiries = sorted(e for e in by_expiry if lo < (e - today).days <= hi)
        if not expiries:
            continue
        expiry = expiries[0]
        tenor_days = (expiry - today).days
        for cp in ("C", "P"):
            pool = [c for c in by_expiry[expiry] if c[0] == cp]
            if not pool:
                continue
            for target in DELTA_TARGETS:
                band = [c for c in pool if abs(c[4] - target) <= DELTA_BAND]
                iv_type = origin["iv_type"]
                if band:
                    use = band
                else:  # 带内空 → 最近 |delta| 单合约退化
                    use = [min(pool, key=lambda c: abs(c[4] - target))]
                    iv_type += "_nearest_fallback"
                ivs = [c[2] for c in use]
                rows.append({
                    "snapshot_date": snapshot_date,
                    "observed_at": observed_at,
                    "ticker": ticker,
                    "underlying_close": close,
                    "iv30": iv30,
                    "tenor_bucket": hi,
                    "tenor_days": tenor_days,
                    "expiry": expiry.isoformat(),
                    "option_type": cp,
                    "delta_target": target,
                    "delta_mean": round(sum(c[3] for c in use) / len(use), 4),
                    "n_contracts": len(use),
                    "strike_min": min(c[1] for c in use),
                    "strike_max": max(c[1] for c in use),
                    "iv_mean": round(sum(ivs) / len(ivs), 6),
                    "iv_min": round(min(ivs), 6),
                    "iv_max": round(max(ivs), 6),
                    "open_interest_sum": sum(c[5] for c in use),
                    "volume_sum": sum(c[6] for c in use),
                    "iv_type": iv_type,
                    "unit": "annualized_decimal",
                    "source": origin["source"],
                })
    return rows


def append_cumulative(rows: list[dict], path: Path) -> None:
    """追加累计长表, 按 (snapshot_date,ticker,tenor_bucket,option_type,delta_target) 去重 (幂等重跑)。
    每次重写都把不在美股交易日上的快照丢掉：表里原有的和这次写的一起查 (日历判不了的日期照留)。"""
    key_cols = ("snapshot_date", "ticker", "tenor_bucket", "option_type", "delta_target")
    existing: dict[tuple, dict] = {}
    dropped: list[str] = []
    if path.exists():
        with open(path, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                if cf.off_trading_day(r["snapshot_date"]):
                    dropped.append(f"{r['ticker']} {r['snapshot_date']}")
                    continue
                existing[tuple(r[k] for k in key_cols)] = r
    for r in rows:
        if cf.off_trading_day(r["snapshot_date"]):
            dropped.append(f"{r['ticker']} {r['snapshot_date']}")
            continue
        existing[tuple(str(r[k]) for k in key_cols)] = {k: r[k] for k in FIELDS}
    if dropped:
        shown = "、".join(dropped[:6]) + ("…" if len(dropped) > 6 else "")
        log(f"[calendar] 累计表丢掉 {len(dropped)} 行不在美股交易日上的快照：{shown}")
    tmp = path.with_suffix(".csv.tmp")
    with open(tmp, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        for k in sorted(existing, key=lambda t: (t[0], t[1], int(t[2]), t[3], float(t[4]))):
            writer.writerow(existing[k])
    tmp.rename(path)


def existing_day_rows(path: Path) -> int:
    """日档现有数据行数 (不含表头); 文件不存在算 0。"""
    if not path.exists():
        return 0
    with open(path, newline="", encoding="utf-8") as fh:
        return max(sum(1 for _ in csv.reader(fh)) - 1, 0)


def day_summary_tickers(path: Path) -> set:
    """日档里出现过的标的集合；文件不存在算空集。读不了/解析坏也按空集处理
    (宁可多抓一次上游，也不因闸门异常漏抓)。"""
    if not path.exists():
        return set()
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            return {r["ticker"] for r in csv.DictReader(fh) if r.get("ticker")}
    except (OSError, csv.Error):
        return set()


def write_day_summary(day_rows: list[dict], out: Path) -> int:
    """写日档 summary_<日>.csv, 现有数据行更多则不覆盖; 返回写完后日档里的数据行数。
    历史教训: 无条件覆盖曾被后续运行用 stale 标的的少量行冲掉完整日档
    (summary_20261123.csv 1026→426 行, 20261117/18 也被冲成 18 行)。"""
    n_existing = existing_day_rows(out)
    if n_existing > len(day_rows):
        log(f"[keep] {out.name} 现有 {n_existing} 行 > 本次 {len(day_rows)} 行，不覆盖")
        return n_existing
    with open(out, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(day_rows)
    return len(day_rows)


def write_raw_if_absent(payload: dict, raw_path: Path) -> bool:
    """写 raw 原始档: 已存在不覆盖 (PIT 原正本优先; 后来的 payload 多为 stale 冻结档)。
    返回是否写入。本次聚合用的是内存中的 payload, 与 raw 文件无关, 不覆盖不影响聚合。"""
    if raw_path.exists():
        log(f"[keep-raw] {raw_path.name}")
        return False
    with gzip.open(raw_path, "wt", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False)
    return True


def use_fallback(ticker: str, cboe_payload: dict, expected_date: str, notes: dict[str, str] | None = None) -> dict:
    """Cboe 的链归属日落后 → 取 Nasdaq 期权链, 只在它的归属日正好是期望的交易日时才换;
    取不到、归属日不是这一天 (也停更, 或已经跨到隔夜盘的第二天) 都留 Cboe 的。
    留 Cboe 的时候把原因记进 notes (标的 → 原因), 告警末行要用 (2026-12-16)。"""
    cboe_date = us_trade_date(cboe_payload.get("timestamp", ""))
    try:
        alt = nasdaq_chain(ticker)
    except Exception as exc:  # noqa: BLE001 - 替代源出任何问题都不影响主流程
        log(f"  [fallback] {ticker}: Nasdaq 没取到, 留 Cboe 的 ({exc})")
        if notes is not None:
            notes[ticker] = f"Nasdaq 没取到: {str(exc).removeprefix(ticker + ' ')[:120]}"
        return cboe_payload
    alt_date = alt["_origin"]["session_date"]
    if alt_date != expected_date:
        log(f"  [fallback] {ticker}: Nasdaq 归属 {alt_date}, 期望 {expected_date} (Cboe 停在 {cboe_date}), 不换")
        if notes is not None:
            notes[ticker] = f"Nasdaq 的归属日是 {alt_date}, 不是 {expected_date}"
        return cboe_payload
    log(f"  [fallback] {ticker}: Cboe 停在 {cboe_date}, 改用 Nasdaq 期权链 ({alt_date})")
    return alt


def describe_missing(ticker: str, cboe_date: str, expected_date: str, notes: dict[str, str]) -> str:
    """告警末行里一只没取到期望那一期的标的怎么写 (2026-12-16)。原先写「X 停在 20261123」, 读起来像数据停在那天 ——
    停的其实只是 Cboe 的文件, 这只的曲面一直走替代源、表里到前一个交易日; 06:13 的告警因此被当成停更。
    分开写三件事: 缺的是哪一期、为什么没换成替代源、表里实际到哪一天。"""
    last = "表里没有这一只"
    table = STORE / "iv_surface_summary.csv"
    if table.exists():
        with table.open(newline="") as f:
            dates = [r["snapshot_date"] for r in csv.DictReader(f) if r["ticker"] == ticker]
        if dates:
            last = f"表里到 {max(dates)}"
    return (f"{ticker}: {expected_date} 这一期没取到 (Cboe 文件停在 {cboe_date or '认不出日期'}, "
            f"替代源没换成: {notes.get(ticker, '原因见日志')}); {last}")


def main() -> int:
    params = {}
    if os.environ.get("FMDATA_PARAMS"):
        try:
            params = json.loads(os.environ["FMDATA_PARAMS"]) or {}
        except json.JSONDecodeError:
            log("FMDATA_PARAMS not valid JSON, ignoring")
    tickers = [t.upper() for t in params.get("tickers", DEFAULT_TICKERS)]
    if params.get("tickers"):
        log(f"FMDATA_PARAMS tickers override: {len(tickers)} names")

    run_start, expected_date = print_run_header()
    cal_date = calendar_expected_us_trade_date()
    # 日历闸门: 只在没点名 tickers 时生效 (点名要标的的调用方是要数据的, 必须真抓)
    retry = os.getenv("GVRM_RETRY_MISSING") == "1"
    if retry:
        if not cal_date or cal_date != expected_date:
            log("retry stopped: calendar unavailable or inconsistent")
            return 1
        table = STORE / "iv_surface_summary.csv"
        covered = set()
        if table.exists():
            with table.open(newline="") as f:
                covered = {r["ticker"] for r in csv.DictReader(f) if r["snapshot_date"] == cal_date}
        tickers = [t for t in tickers if t not in covered]
        log(f"retry {cal_date} missing={tickers}")
        if not tickers:
            return 0
    elif cal_date is not None and not params.get("tickers"):
        covered = day_summary_tickers(STORE / f"summary_{cal_date}.csv")
        prev = trade_calendar.prev_trading_day("US", cal_date)   # 可能是 None
        prev_covered = day_summary_tickers(STORE / f"summary_{trade_calendar.to_yyyymmdd(prev)}.csv") if prev else set()
        if covered and covered >= prev_covered:
            log(f"[calendar] 美股最近一个已收盘交易日 {cal_date} 的日汇总已存在"
                f"（{len(covered)} 只，不少于上一交易日的 {len(prev_covered)} 只），"
                f"本轮不调上游（休市日或重复运行）")
            return 0
    raw_dir = STORE / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    fetcher = cf.Fetcher(log=log)    # 全班共用：退避额度、连续几只因拖慢失败
    all_rows: list[dict] = []
    failed: list[str] = []           # 请求就失败的
    behind: dict[str, str] = {}      # 取到了、但不是期望交易日的（Cboe 停更又换不了源）：标的 → 停在哪一天
    fallback_notes: dict[str, str] = {}   # 替代源没换成的原因（告警末行用）：标的 → 原因
    fresh = stale = 0
    fell_back: list[str] = []        # 用了替代源的标的
    not_tried: list[str] = []        # 整班停下时没轮到的
    for i, ticker in enumerate(tickers, 1):
        started = time.monotonic()
        try:
            payload = fetch_chain(ticker, fetcher=fetcher)
        except cf.AbortRun as exc:
            failed.append(ticker)
            not_tried = tickers[i:]
            log(f"[{i}/{len(tickers)}] {ticker} FAIL: {exc}")
            log(f"[abort] Cboe 在拖慢，本班停在这里，没轮到的 {len(not_tried)} 只等下一班")
            break
        except RuntimeError as exc:
            log(f"[{i}/{len(tickers)}] {ticker} FAIL: {exc}")
            failed.append(ticker)
            continue
        observed_at = payload.get("timestamp", "")
        snapshot_date = us_trade_date(observed_at)
        if snapshot_date < expected_date:      # Cboe 停更 → 试替代源
            payload = use_fallback(ticker, payload, expected_date, fallback_notes)
            observed_at = payload["timestamp"]
            snapshot_date = payload.get("_origin", {}).get("session_date") or us_trade_date(observed_at)
            if "_origin" in payload:
                fell_back.append(ticker)
        if retry and snapshot_date != expected_date:
            behind[ticker] = snapshot_date
            log(f"retry {ticker} rejected session {snapshot_date}, expected {expected_date}")
            continue
        if check_stale(ticker, observed_at, snapshot_date, expected_date):
            stale += 1
            behind[ticker] = snapshot_date
        else:
            fresh += 1
        raw_path = raw_dir / f"{ticker}_{snapshot_date}.json.gz"
        write_raw_if_absent(payload, raw_path)
        rows = aggregate(payload, ticker, observed_at, snapshot_date)
        if retry and not rows:
            failed.append(ticker)
        all_rows.extend(rows)
        n_exp = len({r["expiry"] for r in rows})
        log(f"[{i}/{len(tickers)}] {ticker}: close={payload['data'].get('close')} "
            f"iv30={payload['data'].get('iv30')} expiries_used={n_exp} rows={len(rows)} "
            f"raw={raw_path.name} ({raw_path.stat().st_size // 1024}KB) "
            f"src={payload.get('_origin', {}).get('source', 'cboe')}")
        # 2026-11-21: cdn-api 走 Cloudflare, 放缓节奏 (11-19/11-20 渐进式限流的教训);
        # 2026-12-08 起和日线脚本一样：相邻两次请求至少隔 MIN_SPACING_S 秒 (原先是固定睡 1.5 秒)
        time.sleep(pause_left(started))

    if not all_rows:
        log(f"ERROR: zero rows aggregated missing={failed + not_tried + sorted(behind)}")
        return 1
    observed_dates = {r["snapshot_date"] for r in all_rows}
    for od in sorted(observed_dates):
        day_rows = [r for r in all_rows if r["snapshot_date"] == od]
        out = STORE / f"summary_{od}.csv"
        if retry:
            append_cumulative(day_rows, out)
        else:
            log(f"summary: {out} rows={write_day_summary(day_rows, out)}")
    append_cumulative(all_rows, STORE / "iv_surface_summary.csv")
    log(f"cumulative: {STORE / 'iv_surface_summary.csv'} "
        f"(+{len(all_rows)} this run) tickers_ok={len(tickers) - len(failed) - len(not_tried)}/{len(tickers)} "
        f"fresh={fresh} stale={stale} fallback={len(fell_back)}"
        + (f" not_tried={len(not_tried)}" if not_tried else ""))
    missing = failed + not_tried + sorted(behind)
    if missing:
        why = "；".join(describe_missing(t, d, expected_date, fallback_notes) for t, d in sorted(behind.items()))
        log(f"missing tickers ({len(missing)}): {', '.join(missing)}｜{why or '请求失败'}"
            + (f"｜整班停下，另有 {len(not_tried)} 只没轮到" if not_tried else ""))
    if cal_date is not None:      # 日历可用：期望交易日缺一只就算没干完
        return 1 if missing else 0
    if failed and len(failed) / len(tickers) > 0.2:   # 日历不可用：照旧只看请求失败的比例
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
