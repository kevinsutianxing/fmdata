#!/usr/bin/env python3
"""Compute RSI/MACD/KDJ/Bollinger for all stocks in tech-indicators.

2026-12-08 起不再每班把 1,788 只股票 2025 年以来的日线各拉一遍（1,788 次调用，每次只为了留最后一行）：
  - 日线按交易日取（一次调用是全市场一天），只留名单里的股票，存进 CACHE（parquet）；以后每班只补缓存里没有的交易日
    （平时 1 次）。周日检查最近 5 日及轮换的 1/8 历史，缺日只补缺日。
  - 表里已经到最近一个已收盘的交易日就不调上游，不改数据文件时间。
  - 算法（compute_signals）一行没改。窗口取 WINDOW_DAYS 根：递推类指标要暖机，RSI_24 最慢。2026-12-08 拿生产表
    1,788 只逐列对过：只有 RSI_24 有差（最大 5.5e-6，RSI 是 0～100 的刻度），其余列 1e-10 以内。这点差来自两边暖机的
    起点不同（老算法从 2025-01-01 起算，自己也带着同量级的截断误差）；窗口只取 250 根时 RSI_24 会差到 0.02。
"""
import argparse
import datetime as dt
import os
import sys
import time
import pandas as pd
import pandas_ta as ta
import tushare as ts
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger(__name__)

STORE = os.environ.get("FMDATA_STORE", "/home/ubuntu/fmdata/store")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
sys.path.insert(0, os.path.join(sys.path[0], "store/scripts"))   # 统一交易日历 trade_calendar（纯标准库）
import trade_calendar  # noqa: E402

ENV_FILE = os.environ.get("FMDATA_ENV_FILE", "/home/ubuntu/fmdata/.env")


def resolve_token(env_file: str | None = None) -> str:
    """按顺序取 TUSHARE_TOKEN：先看环境变量，没有再读 fmdata/.env（不把令牌写进源码）。"""
    tok = os.environ.get("TUSHARE_TOKEN", "").strip()
    if tok:
        return tok
    path = env_file if env_file is not None else ENV_FILE
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if s and not s.startswith("#") and "=" in s:
                    k, _, v = s.partition("=")
                    if k.strip() == "TUSHARE_TOKEN" and v.strip():
                        return v.strip().strip('"').strip("'")
    except OSError:
        pass
    raise RuntimeError(f"TUSHARE_TOKEN 未设置（环境变量与 {path} 均未找到）")

WINDOW_DAYS = 520        # 窗口取多少个交易日的日线（约两年；见文件头的说明）
MIN_DAY_RATIO = 0.9      # 某一天名单里的股票到得不足「到得最多的那天」的九成：当上游没出全
TUSHARE_ROW_CAP = 6000   # tushare 单次调用行数上限；全市场一天已经 5,5xx 行，触到上限就是缺了股票
MIN_MARKET_ROWS = 3000   # 全市场一天 5,5xx 行；不到 3,000 行就是没出全（只补一天时没有别的天可比，用这个绝对下限）
FIELDS = "ts_code,trade_date,open,high,low,close,vol,amount"
COLUMNS = FIELDS.split(",")
PRICE_COLS = COLUMNS[2:]        # 开高低收、成交量、成交额
# 缓存放 parquet（pandas 3 自带 pyarrow）：同样的表 21 MB，存成 pickle 是 74 MB
CACHE = os.environ.get("TECH_SIGNALS_BARS_CACHE", "/data/fmdata/cache/tech_signals_bars.parquet")
CN_TZ = dt.timezone(dt.timedelta(hours=8))

def compute_signals(df):
    df = df.sort_values("trade_date").reset_index(drop=True)
    
    # RSI 6/12/24
    for period in [6, 12, 24]:
        df[f"rsi_{period}"] = ta.rsi(df["close"], length=period)
    
    # MACD (12,26,9)
    macd = ta.macd(df["close"], fast=12, slow=26, signal=9)
    if macd is not None:
        df = pd.concat([df, macd], axis=1)
    
    # KDJ (9,3,3)
    low_min = df["low"].rolling(9).min()
    high_max = df["high"].rolling(9).max()
    rsv = (df["close"] - low_min) / (high_max - low_min) * 100
    rsv = rsv.fillna(50)
    k = pd.Series(50.0, index=df.index)
    d = pd.Series(50.0, index=df.index)
    j = pd.Series(50.0, index=df.index)
    for i in range(1, len(df)):
        k.iloc[i] = 2/3 * k.iloc[i-1] + 1/3 * rsv.iloc[i]
        d.iloc[i] = 2/3 * d.iloc[i-1] + 1/3 * k.iloc[i]
        j.iloc[i] = 3 * k.iloc[i] - 2 * d.iloc[i]
    df["k"] = k
    df["d"] = d
    df["j"] = j
    
    # Bollinger Bands (20,2)
    bb = ta.bbands(df["close"], length=20, std=2)
    if bb is not None:
        df = pd.concat([df, bb], axis=1)
    
    # ATR (14)
    df["atr_14"] = ta.atr(df["high"], df["low"], df["close"], length=14)
    
    # MA 5/10/20/60
    for period in [5, 10, 20, 60]:
        df[f"ma_{period}"] = df["close"].rolling(period).mean()
    
    return df


def window_days(end: dt.date, count: int = WINDOW_DAYS) -> list[str]:
    """最近 count 个交易日（YYYYMMDD，升序），到 end 为止。读不到统一日历就退回工作日。"""
    days = trade_calendar.trading_days("A_SHARE", None, end) if trade_calendar.available() else None
    if not days:
        days = []
        day = end
        while len(days) < count:
            if day.weekday() < 5:
                days.append(day.isoformat())
            day -= dt.timedelta(days=1)
        days.reverse()
    return [d.replace("-", "") for d in days[-count:]]


def existing_latest(path: str) -> str | None:
    """现有表里最新的 trade_date（YYYYMMDD）；表不存在或没行返回 None。"""
    try:
        col = pd.read_csv(path, usecols=["trade_date"])["trade_date"]
    except (OSError, ValueError):
        return None
    if col.empty:
        return None
    return str(col.astype(str).max())


def up_to_date(path: str, now: dt.datetime) -> bool:
    """表里最新的一天已经到最近一个已收盘的交易日 → True。日历读不到一律 False（照常算）。"""
    if not trade_calendar.available():
        return False
    expected = trade_calendar.last_closed_session("A_SHARE", now)
    latest = existing_latest(path)
    return bool(expected and latest and latest >= expected.replace("-", ""))


def _days(table: pd.DataFrame) -> set:
    return set(table["trade_date"].astype(str))


def fetch_days(pro, codes: list[str], days: list[str]) -> pd.DataFrame:
    """这些交易日各取一次全市场日线，只留名单里的股票，拼成一张长表。

    哪一天调用出错、往前的某一天全市场行数不到 MIN_MARKET_ROWS、触到单次上限 → 抛错（这一班不写盘）。
    最后一天还没出、或只出了一部分，不算错：由 drop_unfinished_last_day 剔掉。"""
    wanted = set(codes)
    sizes, parts = {}, []
    for day in days:
        df = None
        if __name__ == "__main__" and day == days[-1] and "--refresh" not in sys.argv and "--out" not in sys.argv:
            from fmdata.session_reader import cached
            local = cached("daily_matrix", day)
            if local is not None:
                df = local[FIELDS.split(",")].copy()
        if df is None:
            if __name__ == "__main__":
                from fmdata.vendor_usage import count
                count("ts", "daily")
            df = pro.daily(trade_date=day, fields=FIELDS)
        sizes[day] = 0 if df is None else len(df)
        if df is None or df.empty:
            continue
        if len(df) >= TUSHARE_ROW_CAP:
            raise RuntimeError(f"{day} 全市场 {len(df)} 行，触到 tushare 单次上限 {TUSHARE_ROW_CAP}，结果会缺股票")
        if not df.trade_date.astype(str).eq(day).all() or df.ts_code.duplicated().any():
            raise RuntimeError("Duplicate or misdated Tushare session")
        parts.append(df[df["ts_code"].isin(wanted)])
    for day, n in sizes.items():
        if n < MIN_MARKET_ROWS and day != days[-1]:
            raise RuntimeError(f"{day} 全市场只有 {n} 行，上游没出全（一天应有 5,000 多行）")
    table = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=COLUMNS)
    try:                                   # 拼表时只要混进一个空表，数值列就会变成 object，后面算指标会报错
        table[PRICE_COLS] = table[PRICE_COLS].astype("float64")
    except (TypeError, ValueError) as exc:
        raise RuntimeError(f"上游给的日线里有不是数字的价格或成交量：{exc}") from exc
    return table


def drop_unfinished_last_day(table: pd.DataFrame, days: list[str], n_codes: int) -> pd.DataFrame:
    """最新一天名单里的股票没到齐九成：上游还没出全，这一天先不算、也不进缓存（下一班再取）。"""
    last = days[-1]
    if last not in _days(table):
        return table
    got = int((table["trade_date"].astype(str) == last).sum())
    if got >= MIN_DAY_RATIO * n_codes:
        return table
    log.info(f"{last} 名单里只到了 {got} / {n_codes} 只，上游还没出全，这一天先不算")
    return table[table["trade_date"].astype(str) != last].reset_index(drop=True)


def thin_days(table: pd.DataFrame, except_day: str = "") -> list[str]:
    """名单里的股票到得不足「到得最多的那天」九成的交易日（except_day 不算）。"""
    counts = table.groupby(table["trade_date"].astype(str))["ts_code"].nunique()
    counts = counts[counts.index != except_day]
    if counts.empty:
        return []
    return sorted(day for day, n in counts.items() if n < MIN_DAY_RATIO * counts.max())


def load_cache(path: str, codes: list[str], days: list[str]) -> pd.DataFrame | None:
    """缓存能用要同时满足：读得出来、列对、名单里的股票都在、无重复行，可按日期补缺。
    别的情况一律返回 None（= 整个窗口重取）。"""
    try:
        table = pd.read_parquet(path)
    except Exception:  # noqa: BLE001 - 读不了就当没有：文件不存在、写坏、缺 pyarrow
        return None
    if not isinstance(table, pd.DataFrame) or list(table.columns) != COLUMNS or table.empty:
        return None
    if not table[PRICE_COLS].dtypes.eq("float64").all():
        return None
    if not set(codes) <= set(table["ts_code"].astype(str)):
        return None
    return None if table.duplicated(["ts_code", "trade_date"]).any() else table


def review_days(days, today):
    # Stable assignment across rolling windows. Each date is revisited every eight weeks.
    bucket = (today.toordinal() // 7) % 8
    return set(days[-5:]) | {d for d in days if dt.datetime.strptime(d, "%Y%m%d").toordinal() % 8 == bucket}


def collect_bars(pro, codes, days, cache_path, refresh=False, review=()):
    table = None if refresh else load_cache(cache_path, codes, days)
    keys = ["trade_date", "ts_code"]
    if table is None:
        if not refresh and os.path.exists(cache_path):
            raise RuntimeError("Unusable cache or changed universe; review before --refresh")
        table = fetch_days(pro, codes, days)
        how = f"整窗重取 {len(days)} 个交易日"
    else:
        table = table[table.trade_date.astype(str).isin(days) & table.ts_code.isin(codes)].copy()
        have = _days(table)
        need = set(days) - have | set(review) | set(thin_days(table))
        missing = [d for d in days if d in need]
        if missing:
            fresh = fetch_days(pro, codes, missing)
            mask = table.trade_date.astype(str).isin(missing)
            if not pd.MultiIndex.from_frame(table.loc[mask, keys]).isin(pd.MultiIndex.from_frame(fresh[keys])).all():
                raise RuntimeError("Revision would remove historical quotes")
            if not fresh.empty:
                table = pd.concat([table.loc[~mask], fresh], ignore_index=True)
            how = f"用缓存，只补 {len(missing)} 个交易日"
        else:
            how = "用缓存，没调上游"
    table = table.sort_values(keys).reset_index(drop=True)
    bad = set(thin_days(table, days[-1])) | (set(days[:-1]) - _days(table))
    if bad:
        raise RuntimeError(f"这些交易日名单里的股票没到齐：{', '.join(sorted(bad))}")
    return drop_unfinished_last_day(table, days, len(codes)), how


def save_cache(table: pd.DataFrame, path: str) -> None:
    """先写临时文件再换名。存不下不影响这一班（下一班会整窗重取）。"""
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        table.to_parquet(path + ".tmp", index=False)
        os.replace(path + ".tmp", path)
    except OSError as exc:
        log.warning(f"日线缓存没存下（{exc}），下一班会整窗重取")


def split_by_stock(table: pd.DataFrame) -> dict:
    """长表 → 每只股票一段（日期升序）。"""
    return {str(code): part.sort_values("trade_date").reset_index(drop=True)
            for code, part in table.groupby("ts_code", sort=False)}


def write_atomic(frame: pd.DataFrame, path: str) -> None:
    """先写临时文件再换名：读的人不会读到写了一半的表。"""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    temp = path + ".tmp"
    frame.to_csv(temp, index=False)
    os.replace(temp, path)


def main() -> int:
    parser = argparse.ArgumentParser(description="Compute technical signals for tech-indicators stocks.")
    parser.add_argument("--force", action="store_true", help="表已经最新也重算")
    parser.add_argument("--refresh", action="store_true", help="不用缓存，整个窗口重取")
    parser.add_argument("--end", default=None, help="截止日 YYYYMMDD，默认今天（北京时间）")
    parser.add_argument("--out", default=None, help="只给核对用：写到这个文件，不动 store（缓存放它旁边）")
    parser.add_argument("--cache", default=None, help="只给核对用：日线缓存文件（parquet）；默认 " + CACHE)
    parser.add_argument("--now", default=None, help="只给测试用：当成现在的时间（ISO 8601）")
    args = parser.parse_args()
    now = dt.datetime.fromisoformat(args.now) if args.now else dt.datetime.now(dt.timezone.utc)
    if args.end:
        end = dt.date(int(args.end[:4]), int(args.end[4:6]), int(args.end[6:8]))
    else:
        end = now.astimezone(CN_TZ).date()
    out_path = args.out or os.path.join(STORE, "market", "tech_signals.csv")
    cache_path = args.cache or (args.out + ".bars.parquet" if args.out else CACHE)
    today = now.astimezone(CN_TZ).date()
    marker = cache_path + ".reviewed"
    try:
        with open(marker) as f:
            reviewed = f.read().strip() == today.isoformat()
    except FileNotFoundError:
        reviewed = False
    sunday = today.weekday() == 6 and not reviewed and not args.end

    if not (args.force or args.refresh or args.end or sunday) and up_to_date(out_path, now):
        log.info(f"表里已到最近一个已收盘的交易日 {existing_latest(out_path)}，这一班不调上游")
        from fmdata.vendor_usage import record
        record("tech_signals", "current")
        return 0

    pro = ts.pro_api(resolve_token())

    ti_path = os.path.join(STORE, "market", "tech_indicators.csv")
    if not os.path.exists(ti_path):
        log.error(f"tech_indicators.csv not found at {ti_path}")
        return 1

    ti = pd.read_csv(ti_path)
    codes = ti["ts_code"].tolist()
    days = window_days(end)
    started = time.time()
    table, how = collect_bars(pro, codes, days, cache_path, refresh=args.refresh,
                              review=review_days(days, today) if sunday else ())
    log.info(f"{len(codes)} 只股票，{how}；窗口 {len(days)} 个交易日 {days[0]}..{days[-1]}，共 {len(table)} 行，"
             f"这一步 {time.time() - started:.0f} 秒")
    if how != "用缓存，没调上游":
        started = time.time()
        save_cache(table, cache_path)
        log.info(f"日线缓存已存，{time.time() - started:.0f} 秒")

    frames = split_by_stock(table)
    all_results = []

    for i, code in enumerate(codes):
        if (i + 1) % 100 == 0:
            log.info(f"Progress: {i+1}/{len(codes)}")

        df = frames.get(code)
        if df is None or df.empty:
            continue

        try:
            latest = compute_signals(df).iloc[-1].to_dict()
            all_results.append(latest)
        except Exception as e:
            log.warning(f"Failed {code}: {e}")
            continue

    result = pd.DataFrame(all_results)
    if result.empty or (os.path.isfile(out_path) and existing_latest(out_path)
                        and str(result.trade_date.max()) < existing_latest(out_path)):
        raise RuntimeError("Refusing to regress technical indicators")
    write_atomic(result, out_path)
    if sunday:
        with open(marker + ".tmp", "w") as stream:
            stream.write(today.isoformat())
        os.replace(marker + ".tmp", marker)
    log.info(f"Saved {len(result)} rows to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
