#!/usr/bin/env python3
"""融资融券明细（上交所 + 深交所合并）——治理班次只补缺的，周日整窗重取。

与旧版（每班循环最近 30 个自然日、每天两市场共 60 次上游调用）的差异：
- 只拉本地表里缺 / 缺损的交易日（0～2 次调用）；周日与 --force-full 整窗重取；
- SSE queryMargin.do 单页上限 2000，必须按 pageHelp.pageCount 翻页取全，
  并校验 len(rows) == pageHelp.total（2026-12-07 实测 total=2020，akshare 只取
  第 1 页，每天悄悄漏掉最后 20 只科创板）；
- SZSE 行补填 信用交易日期 / 标的证券代码 / 标的证券简称（旧表深市行这三列为
  空，stock_research.py 查深市两融一直为空）；
- 原子写（.tmp.<pid> + os.replace）+ 去重排序；历史缺日取数失败时退出 1、
  绝不动现有 CSV；整窗重建取不到任何数据时报错退出，绝不写空 CSV 毁旧表；
- 两融明细为 T+1 早盘发布：窗口最后一个交易日允许为空（03:15 班次昨日未发）。

source: SSE queryMargin.do（直连、带翻页与限速）+ akshare stock_margin_detail_szse
"""
import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import zipfile
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
try:
    import trade_calendar
except Exception:
    trade_calendar = None

OUTPUT_CSV = os.environ.get(
    "MARGIN_DETAIL_OUT", "/home/ubuntu/fmdata/store/fundamentals/margin_detail.csv"
)
DAYS_BACK = 30
DELAY = 0.5
MIN_MARKET_ROWS = 500  # 单日单边低于此值或低于近期中位数 50% 当上游未出全
CN_TZ = dt.timezone(dt.timedelta(hours=8))

SSE_URL = "https://query.sse.com.cn/marketdata/tradedata/queryMargin.do"
SSE_HEADERS = {
    "Referer": "https://www.sse.com.cn/",
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
    ),
}

COLUMNS = [
    "信用交易日期", "标的证券代码", "标的证券简称",
    "融资余额", "融资买入额", "融资偿还额",
    "融券余量", "融券卖出量", "融券偿还量",
    "SOURCE", "证券代码", "证券简称", "融券余额", "融资融券余额",
]

SSE_COLUMNS = [
    "信用交易日期", "标的证券代码", "标的证券简称",
    "融资余额", "融资买入额", "融资偿还额",
    "融券余量", "融券卖出量", "融券偿还量", "SOURCE",
]
SZSE_COLUMNS = [
    "信用交易日期", "标的证券代码", "标的证券简称", "SOURCE",
    "证券代码", "证券简称",
    "融资买入额", "融资余额", "融券卖出量", "融券余量", "融券余额", "融资融券余额",
]
SSE_NUMERIC = ("融资余额", "融资买入额", "融资偿还额", "融券余量", "融券卖出量", "融券偿还量")
SZSE_NUMERIC = ("融资买入额", "融资余额", "融券卖出量", "融券余量", "融券余额", "融资融券余额")

_AK = None  # 惰性加载 akshare（import 无副作用，测试用假对象替换）
_sleep = time.sleep


def _get_ak():
    global _AK
    if _AK is None:
        import akshare

        _AK = akshare
    return _AK


def _empty_frame(columns):
    return pd.DataFrame(columns=list(columns))


def _digits(value):
    """'2026-12-07' -> '20261207'；已是 8 位数字原样返回。"""
    return re.sub(r"\D", "", str(value))


# ---------- 交易日窗口 ----------

def window_trade_days(now: dt.datetime, days_back: int = DAYS_BACK) -> list:
    """截至昨天（北京时间）的最近 days_back 个自然日内的 A 股交易日，YYYYMMDD 升序。

    日历不可用（模块缺失 / available() 为 False / 查询返回空）时退回「周一到周五」。
    """
    end_date = now.astimezone(CN_TZ).date() - dt.timedelta(days=1)
    start_date = end_date - dt.timedelta(days=days_back - 1)
    if trade_calendar is not None:
        try:
            if trade_calendar.available():
                days = trade_calendar.trading_days(
                    "A_SHARE", start_date.isoformat(), end_date.isoformat()
                )
                if days:
                    return [d.replace("-", "") for d in days]
        except Exception:
            pass
    days, cur = [], start_date
    while cur <= end_date:
        if cur.weekday() < 5:
            days.append(cur.strftime("%Y%m%d"))
        cur += dt.timedelta(days=1)
    return days


# ---------- SSE：直连翻页，防 2000 行截断 ----------

def _sse_session():
    session = requests.Session()
    session.headers.update(SSE_HEADERS)
    return session


def _parse_jsonp(resp):
    """优先 resp.json()；JSONP 包裹（jsonpCallback...({...})）剥壳后再解析。"""
    try:
        return resp.json()
    except ValueError:
        text = resp.text
        i, j = text.find("("), text.rfind(")")
        if i == -1 or j <= i:
            raise
        return json.loads(text[i + 1: j])


def fetch_sse(date_str: str, session=None, timeout: int = 20) -> pd.DataFrame:
    """上交所单日融资融券明细；翻页取全并按 total 校验，防静默截断。"""
    own = session is None
    if own:
        session = _sse_session()
    try:
        all_rows, total, page_count = [], None, None
        page_no = 1
        while True:
            params = {
                "isPagination": "true",
                "tabType": "mxtype",
                "detailsDate": date_str,
                "stockCode": "",
                "beginDate": "",
                "endDate": "",
                "pageHelp.pageSize": "5000",
                "pageHelp.pageCount": "50",
                "pageHelp.pageNo": str(page_no),
                "pageHelp.beginPage": str(page_no),
                "pageHelp.cacheSize": "1",
                "pageHelp.endPage": str(page_no + 20),
            }
            resp = session.get(SSE_URL, params=params, timeout=timeout)
            resp.raise_for_status()
            payload = _parse_jsonp(resp)
            page_help = payload.get("pageHelp") or {}
            rows = payload.get("result") or []
            if page_no == 1:
                total = int(page_help.get("total") or 0)
                page_count = int(page_help.get("pageCount") or 0)
                if total <= 0 or not rows:
                    return _empty_frame(SSE_COLUMNS)
                if page_count < 1:
                    page_count = 1
            all_rows.extend(rows)
            if page_no >= page_count:
                break
            page_no += 1
            _sleep(DELAY)
        if len(all_rows) != total:
            raise RuntimeError(
                f"{date_str} SSE 两融明细截断: rows={len(all_rows)} != total={total}"
            )
        records = []
        for r in all_rows:
            records.append({
                "信用交易日期": _digits(r.get("opDate", "")),
                "标的证券代码": str(r.get("stockCode", "")).strip(),
                "标的证券简称": str(r.get("securityAbbr", "")).strip(),
                "融资余额": r.get("rzye"),
                "融资买入额": r.get("rzmre"),
                "融资偿还额": r.get("rzche"),
                "融券余量": r.get("rqyl"),
                "融券卖出量": r.get("rqmcl"),
                "融券偿还量": r.get("rqchl"),
                "SOURCE": "SSE",
            })
        df = pd.DataFrame(records)
        for col in SSE_NUMERIC:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        return df.reindex(columns=SSE_COLUMNS)
    finally:
        if own:
            session.close()


# ---------- SZSE：akshare，补日期/统一代码列 ----------

def fetch_szse(date_str: str) -> pd.DataFrame:
    """深交所单日融资融券明细；无数据返回空表，网络类错误直接向上抛。"""
    ak = _get_ak()
    try:
        df = ak.stock_margin_detail_szse(date=date_str)
    except (requests.RequestException, TimeoutError, OSError):
        # 网络超时 / 连接失败不许吞成空表（BadZipFile 不是 OSError 子类，走下面）
        raise
    except zipfile.BadZipFile:
        return _empty_frame(SZSE_COLUMNS)   # 深交所无当日数据的典型表现
    except (KeyError, ValueError):
        return _empty_frame(SZSE_COLUMNS)   # 空表 / 非交易日 / Length mismatch
    if df is None or len(df) == 0:
        return _empty_frame(SZSE_COLUMNS)

    def _col(name):
        if name in df.columns:
            return df[name]
        return pd.Series([None] * len(df), index=df.index)

    out = pd.DataFrame({
        "证券代码": _col("证券代码").astype(str).str.strip().str.zfill(6),
        "证券简称": _col("证券简称").astype(str),
    })
    for col in SZSE_NUMERIC:
        out[col] = pd.to_numeric(_col(col), errors="coerce")
    out["信用交易日期"] = date_str
    out["标的证券代码"] = out["证券代码"]
    out["标的证券简称"] = out["证券简称"]
    out["SOURCE"] = "SZSE"
    return out.reindex(columns=SZSE_COLUMNS)


# ---------- 单日合并 ----------

def fetch_one(date_str: str, allow_empty: bool = False) -> "pd.DataFrame | None":
    """拉某一天两市场明细并合并；未出全时按 allow_empty 决定返回 None 或抛错。"""
    sse = fetch_sse(date_str)
    _sleep(DELAY)
    szse = fetch_szse(date_str)
    if len(sse) >= MIN_MARKET_ROWS and len(szse) >= MIN_MARKET_ROWS:
        merged = pd.concat([sse, szse], ignore_index=True)
        return merged.reindex(columns=COLUMNS)
    if allow_empty:
        print(
            f"[margin_detail] {date_str} 未出全 (SSE={len(sse)}, SZSE={len(szse)})，本轮不并入",
            flush=True,
        )
        return None
    raise RuntimeError(f"{date_str} 两融数据不全: SSE={len(sse)}, SZSE={len(szse)}")


# ---------- 本地表读写 ----------

def read_base(path: Path) -> "pd.DataFrame | None":
    """读现有表；缺文件 / 空表 / 缺列 / 日期列有空值或非 8 位数字 → None（整窗重建）。"""
    path = Path(path)
    if not path.exists():
        return None
    try:
        df = pd.read_csv(
            path,
            dtype={
                "信用交易日期": str, "标的证券代码": str, "标的证券简称": str,
                "SOURCE": str, "证券代码": str, "证券简称": str,
            },
        )
    except Exception:
        return None
    if df.empty:
        return None
    if not set(COLUMNS) <= set(df.columns):
        return None
    dates = df["信用交易日期"]
    if dates.isna().any():
        return None   # 旧版 SZSE 行日期为空 → 整窗重建补齐
    if not dates.astype(str).str.fullmatch(r"\d{8}").all():
        return None
    df = df[df["SOURCE"].isin({"SSE", "SZSE"})]
    return df.reset_index(drop=True)


def missing_days(
    base: "pd.DataFrame | None", target_days: list, sunday: bool = False, force_full: bool = False
) -> tuple:
    """返回 (需要向上游拉取的交易日, 模式说明)。"""
    if force_full:
        return list(target_days), "整窗重建（--force-full）"
    if sunday:
        return list(target_days), "整窗重建（周日）"
    if base is None:
        return list(target_days), "整窗重建（现有表不可用）"
    dates = set(target_days)
    sub = base[base["信用交易日期"].isin(dates)]
    counts = sub.groupby(["信用交易日期", "SOURCE"]).size().unstack(fill_value=0)
    for col in ("SSE", "SZSE"):
        if col not in counts.columns:
            counts[col] = 0
    recent = counts.sort_index().tail(10)

    def _med(col):
        vals = recent[col][recent[col] > 0]
        med = float(vals.median()) if len(vals) else 0.0
        return max(MIN_MARKET_ROWS, med)

    med_sse, med_szse = _med("SSE"), _med("SZSE")
    need = []
    for d in target_days:
        row = counts.loc[d] if d in counts.index else None
        sse_n = int(row["SSE"]) if row is not None else 0
        szse_n = int(row["SZSE"]) if row is not None else 0
        if sse_n == 0 or szse_n == 0 or sse_n < 0.5 * med_sse or szse_n < 0.5 * med_szse:
            need.append(d)
    if need:
        return need, f"增量补 {len(need)} 个交易日"
    return [], "窗口已齐，不调上游"


def write_atomic(df: pd.DataFrame, out_path: Path) -> None:
    """去重（同日同源同代码保留最后一条）+ 排序 + 列序固定 + 原子替换。"""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df = df.drop_duplicates(
        subset=["信用交易日期", "SOURCE", "标的证券代码"], keep="last"
    )
    df = df.sort_values(
        ["信用交易日期", "SOURCE", "标的证券代码"], kind="mergesort"
    ).reindex(columns=COLUMNS)
    tmp = out_path.with_name(f".{out_path.name}.{os.getpid()}.tmp")
    try:
        df.to_csv(tmp, index=False)
        os.replace(tmp, out_path)
    finally:
        if tmp.exists():
            tmp.unlink()


# ---------- main ----------

def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="融资融券明细（SSE+SZSE）增量刷新")
    parser.add_argument("--force-full", action="store_true", help="忽略现有表，整窗重取")
    parser.add_argument("--out", default=None, help="输出 CSV 路径（默认 OUTPUT_CSV）")
    parser.add_argument("--now", default=None, help="ISO 8601 时刻，仅测试用")
    args = parser.parse_args(argv)

    if args.now:
        now = dt.datetime.fromisoformat(args.now)
        if now.tzinfo is None:
            now = now.replace(tzinfo=CN_TZ)
    else:
        now = dt.datetime.now(dt.timezone.utc)

    out_path = Path(args.out) if args.out else Path(OUTPUT_CSV)
    target_days = window_trade_days(now, DAYS_BACK)
    if not target_days:
        raise RuntimeError("[margin_detail] 交易日窗口为空，退出")

    sunday = now.astimezone(CN_TZ).weekday() == 6
    base = read_base(out_path)
    need_days, mode = missing_days(base, target_days, sunday=sunday, force_full=args.force_full)
    rebuild = base is None or sunday or args.force_full
    print(
        f"[margin_detail] target={target_days[0]}~{target_days[-1]} "
        f"({len(target_days)} days) mode={mode}",
        flush=True,
    )

    if not need_days:
        # 窗口已齐：仍要原子重写（治理 Phase 4b 按 mtime 审计，没新数也重写）
        trimmed = base[base["信用交易日期"].isin(set(target_days))]
        write_atomic(trimmed, out_path)
        print(
            f"[margin_detail] DONE: rows={len(trimmed)} "
            f"days={trimmed['信用交易日期'].nunique()} mode={mode}",
            flush=True,
        )
        return 0

    fetched = {}
    for day in need_days:
        # 仅窗口最后 1 天允许为空（03:15 班次昨日两融尚未发布）；历史缺日出错直接抛
        frame = fetch_one(day, allow_empty=(day == target_days[-1]))
        if frame is not None:
            fetched[day] = frame
        _sleep(DELAY)

    if rebuild and not fetched:
        raise RuntimeError("[margin_detail] 整窗重建未取到任何数据，保留旧表不动")

    if rebuild:
        parts = list(fetched.values())
    else:
        kept = base[~base["信用交易日期"].isin(fetched.keys())]
        parts = [kept] + list(fetched.values())
    parts = [p for p in parts if len(p)]
    combined = pd.concat(parts, ignore_index=True)
    result = combined[combined["信用交易日期"].isin(set(target_days))]
    if result.empty:
        raise RuntimeError("[margin_detail] 合并后无数据，不写空表")
    write_atomic(result, out_path)
    print(
        f"[margin_detail] DONE: rows={len(result)} "
        f"days={result['信用交易日期'].nunique()} mode={mode}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
