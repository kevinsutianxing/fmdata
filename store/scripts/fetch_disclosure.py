#!/usr/bin/env python3
"""巨潮公告抓取 fetch_disclosure —— 改按日增量 + 绕开巨潮 100 页上限（2026-12-08 改）。

旧版一次查最近 30 天全市场（akshare stock_zh_a_disclosure_report_cninfo）：30 天约
3.3 万条 / 1089 页，而巨潮 /new/hisAnnouncement/query 服务端只回前 100 页，第 101 页
起每页都原样回第 1 页那 30 条 —— 生产 CSV 3.2 万行里只有 3000 个唯一 URL（90% 垃圾），
实际只覆盖最近 3 天，每班还白打 1089 次 HTTP POST。

新版：
- 按自然日逐日抓（seDate=日~日，平时每天 400~1600 条，远低于 3000 条上限）；
- 只补缺的：每次增量固定重刷最近 2 个自然日（昨天+今天，捕盘后/晚间新增）；
  窗口内「完全没有任何公告的工作日」（交易日不可能 0 公告）一并补拉；
  旧表 URL 重复率超 10%（老 bug 的垃圾表）或窗口最早 10 天全空 → 整窗 30 天按日重建；
- 单日 totalAnnouncement 超过 3000（财报压轴日）时自动按 5 个板块分拆抓全；
  单板块仍超限直接报错，绝不盲翻 101+ 页去重复制第 1 页；
- 任何一天失败：抛异常退出非 0，旧 CSV 原样保留；拉到 0 条也绝不写空表覆盖旧表。

输出 5 列与旧版完全兼容（COLUMNS），公告时间统一北京时间 naive
"YYYY-MM-DD HH:MM:SS"，URL 与 akshare 拼法一致。
"""
import argparse
import datetime as dt
import math
import os
import sys
import time
from pathlib import Path

import pandas as pd

COLUMNS = [
    "SECURITY_CODE",
    "SECURITY_NAME",
    "ANNOUNCEMENT_TITLE",
    "ANNOUNCEMENT_DATE",
    "ANNOUNCEMENT_URL",
]

OUTPUT_CSV = os.environ.get(
    "DISCLOSURE_REPORT_OUT", "/home/ubuntu/fmdata/store/fundamentals/disclosure_report.csv"
)
CNINFO_URL = "http://www.cninfo.com.cn/new/hisAnnouncement/query"
DAYS_BACK = 30
PAGE_SIZE = 30
CNINFO_MAX_PAGES = 100  # 巨潮服务端只回前 100 页；101 页起每页重复第 1 页
PLATES = ("szmb", "szcy", "shmb", "shkcp", "bj")
REFRESH_TAIL_DAYS = 2  # 每次增量固定重刷最近 2 个自然日（昨天+今天）
CN_TZ = dt.timezone(dt.timedelta(hours=8))

DETAIL_URL_TEMPLATE = (
    "http://www.cninfo.com.cn/new/disclosure/detail"
    "?stockCode={secCode}&announcementId={announcementId}"
    "&orgId={orgId}&announcementTime={dt_str}"
)

_REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"
        " (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Referer": "http://www.cninfo.com.cn/new/commonUrl/pageOfSearch?url=disclosure/list/search",
}
_REQUEST_TIMEOUT = 20
_REQUEST_RETRIES = 3


class CapExceeded(RuntimeError):
    """单次查询条数超过巨潮 100 页（3000 条）上限，需要换口径（分板块）重抓。"""


def _load_trade_calendar():
    """trade_calendar.py 与本脚本同目录（store/scripts）；加载不到返回 None，退回 weekday<5。"""
    try:
        here = str(Path(__file__).resolve().parent)
        if here not in sys.path:
            sys.path.insert(0, here)
        import trade_calendar  # noqa: F401  纯标准库模块
        return trade_calendar
    except Exception:
        return None


_TRADE_CAL = _load_trade_calendar()


def window_days(now: dt.datetime, days_back: int = DAYS_BACK) -> list[str]:
    """截至今天（北京时间）的最近 days_back 个自然日，YYYY-MM-DD 升序；周末不跳。"""
    today = now.astimezone(CN_TZ).date()
    return [
        (today - dt.timedelta(days=offset)).isoformat()
        for offset in range(days_back - 1, -1, -1)
    ]


def is_workday(day_iso: str) -> bool:
    """优先按统一交易日历 A_SHARE 判；日历不可用 / 覆盖范围外退回 weekday()<5。"""
    if _TRADE_CAL is not None:
        try:
            flag = _TRADE_CAL.is_trading_day("A_SHARE", day_iso)
        except Exception:
            flag = None
        if flag is not None:
            return bool(flag)
    return dt.date.fromisoformat(day_iso).weekday() < 5


def format_items(items: list[dict]) -> pd.DataFrame:
    """巨潮 announcements 字典列表 → 标准 5 列 DataFrame（毫秒时间戳转北京时间，代码保前导零）。"""
    rows = []
    for it in items or []:
        ts_ms = it.get("announcementTime")
        if ts_ms is None or ts_ms == "":
            continue
        try:
            ts = dt.datetime.fromtimestamp(int(ts_ms) / 1000, tz=CN_TZ)
        except (TypeError, ValueError, OverflowError, OSError):
            continue
        dt_str = ts.strftime("%Y-%m-%d %H:%M:%S")
        sec_code = str(it.get("secCode") or "")
        ann_id = str(it.get("announcementId") or "")
        org_id = str(it.get("orgId") or "")
        rows.append(
            {
                "SECURITY_CODE": sec_code,
                "SECURITY_NAME": str(it.get("secName") or ""),
                "ANNOUNCEMENT_TITLE": str(it.get("announcementTitle") or ""),
                "ANNOUNCEMENT_DATE": dt_str,
                "ANNOUNCEMENT_URL": DETAIL_URL_TEMPLATE.format(
                    secCode=sec_code, announcementId=ann_id, orgId=org_id, dt_str=dt_str
                ),
            }
        )
    return pd.DataFrame(rows, columns=COLUMNS)


def _query_page(
    session, day_iso: str, page_num: int, plate: str = "", timeout: int = 20, retries: int = 3
) -> tuple[list[dict], int]:
    """POST 巨潮查询单页；带简单重试与短暂退避，失败抛异常不静默吞错。"""
    payload = {
        "pageNum": page_num,
        "pageSize": PAGE_SIZE,
        "column": "szse",
        "tabName": "fulltext",
        "plate": plate or "",
        "stock": "",
        "searchkey": "",
        "secid": "",
        "category": "",
        "trade": "",
        "seDate": f"{day_iso}~{day_iso}",
        "sortName": "",
        "sortType": "",
        "isHLtitle": "true",
    }
    last_err = None
    for attempt in range(max(1, retries)):
        try:
            resp = session.post(CNINFO_URL, data=payload, timeout=timeout)
            if resp.status_code >= 500:
                raise RuntimeError(f"cninfo HTTP {resp.status_code}")
            resp.raise_for_status()
            data = resp.json()
            items = data.get("announcements") or []
            total = int(data.get("totalAnnouncement") or 0)
            return items, total
        except Exception as exc:  # 网络 / HTTP / JSON 都算失败，退避后重试
            last_err = exc
            if attempt + 1 < max(1, retries):
                time.sleep(min(2 * (attempt + 1), 10))
    raise RuntimeError(
        f"cninfo query failed: day={day_iso} page={page_num} plate={plate or 'ALL'} err={last_err}"
    )


def _fetch_pages(session, day_iso: str, plate: str = "") -> list[dict]:
    """抓一个口径（全市场或单板块）单日的全部页；超过 100 页上限直接抛 CapExceeded。"""
    items1, total = _query_page(session, day_iso, 1, plate=plate)
    if total == 0 or not items1:
        return []
    pages = math.ceil(total / PAGE_SIZE)
    if pages > CNINFO_MAX_PAGES:
        raise CapExceeded(
            f"{day_iso} plate={plate or 'ALL'} total={total} "
            f"超过巨潮上限 {CNINFO_MAX_PAGES * PAGE_SIZE}"
        )
    items = list(items1)
    for page in range(2, pages + 1):
        more, _ = _query_page(session, day_iso, page, plate=plate)
        items.extend(more)
    return items


def fetch_day(session, day_iso: str) -> pd.DataFrame:
    """抓一天的全部公告；全市场口径超上限时自动按 5 个板块分拆（单板块仍超限则向上抛）。"""
    try:
        items = _fetch_pages(session, day_iso, plate="")
    except CapExceeded:
        items = []
        for plate in PLATES:
            items.extend(_fetch_pages(session, day_iso, plate=plate))
    df = format_items(items)
    if len(df):
        df = df.drop_duplicates(subset=["ANNOUNCEMENT_URL"], keep="last").reset_index(drop=True)
    return df


def read_base(path: Path, target_days: list[str]) -> pd.DataFrame | None:
    """读现有表；缺文件 / 空表 / 缺列 / URL 重复率超 10%（老 bug 垃圾表）/ 清洗后为空 → None。"""
    p = Path(path)
    if not p.exists():
        return None
    try:
        df = pd.read_csv(p, dtype={"SECURITY_CODE": str})
    except Exception:
        return None
    if df.empty:
        return None
    if not set(COLUMNS) <= set(df.columns):
        return None
    n = len(df)
    if df["ANNOUNCEMENT_URL"].astype(str).nunique() < 0.9 * n:
        return None  # 旧版 100 页截断重复垃圾表 → 整窗按日重建洗清
    parsed = pd.to_datetime(df["ANNOUNCEMENT_DATE"].astype(str), errors="coerce")
    df = df[parsed.notna()].copy()
    if df.empty:
        return None
    df["SECURITY_CODE"] = df["SECURITY_CODE"].fillna("").astype(str)
    return df.reset_index(drop=True)


def select_days(
    base: pd.DataFrame | None, target_days: list[str], sunday: bool, force_full: bool
) -> tuple[list[str], str]:
    """决定本轮要抓哪些日子。整窗重建或「最近 2 天 + 窗口内缺公告的工作日」。"""
    window = list(target_days)
    if force_full:
        return window, "rebuild:force_full"
    if sunday:
        return window, "rebuild:sunday"
    if base is None:
        return window, "rebuild:no_base"
    base_days = set(base["ANNOUNCEMENT_DATE"].astype(str).str.slice(0, 10))
    if not any(d in base_days for d in window[:10]):
        return window, "rebuild:early10_empty"  # 窗口最早 10 天全空（如旧表只覆盖近 3 天）
    need = set(window[-REFRESH_TAIL_DAYS:])
    missing = [d for d in window if d not in base_days and is_workday(d)]
    need.update(missing)
    return sorted(need), f"incremental:tail{REFRESH_TAIL_DAYS}+missing{len(missing)}"


def _concat_nonempty(frames: list[pd.DataFrame]) -> pd.DataFrame:
    frames = [f for f in frames if len(f)]
    if not frames:
        return pd.DataFrame(columns=COLUMNS)
    return pd.concat(frames, ignore_index=True)


def write_atomic(df: pd.DataFrame, out_path: Path) -> None:
    """去重（keep last）→ 日期降序 + 代码升序 → 固定列序 → 临时文件 + os.replace 原子落盘。"""
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out = df.copy()
    out["ANNOUNCEMENT_URL"] = out["ANNOUNCEMENT_URL"].astype(str)
    out = out.drop_duplicates(subset=["ANNOUNCEMENT_URL"], keep="last")
    out = out.sort_values(
        ["ANNOUNCEMENT_DATE", "SECURITY_CODE"], ascending=[False, True], kind="mergesort"
    )
    out = out[COLUMNS].reset_index(drop=True)
    tmp = out_path.with_name(f".{out_path.name}.{os.getpid()}.tmp")
    try:
        out.to_csv(tmp, index=False)
        os.replace(tmp, out_path)
    finally:
        if tmp.exists():
            tmp.unlink()


def _parse_args(argv=None):
    parser = argparse.ArgumentParser(description="巨潮公告按日增量抓取（绕开 100 页上限）")
    parser.add_argument("--force-full", action="store_true", help="忽略现有表，按日重取整 30 天")
    parser.add_argument("--out", default=OUTPUT_CSV, help="输出 CSV 路径")
    parser.add_argument("--now", default=None, help="ISO 8601 时刻，仅测试用；不带时区视为北京时间")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = _parse_args(argv)
    out_path = Path(args.out)
    if args.now:
        now = dt.datetime.fromisoformat(args.now)
        if now.tzinfo is None:
            now = now.replace(tzinfo=CN_TZ)
    else:
        now = dt.datetime.now(dt.timezone.utc)

    target_days = window_days(now, DAYS_BACK)
    sunday = now.astimezone(CN_TZ).weekday() == 6
    base = read_base(out_path, target_days)
    need_days, mode = select_days(base, target_days, sunday, args.force_full)
    rebuild = base is None or sunday or args.force_full or len(need_days) == len(target_days)
    print(
        f"[disclosure] window={target_days[0]}..{target_days[-1]} "
        f"base={'yes' if base is not None else 'no'} need={len(need_days)} "
        f"rebuild={rebuild} mode={mode}",
        flush=True,
    )

    session = _make_session()
    frames = [fetch_day(session, d) for d in need_days]  # 任一天失败直接向上抛，旧 CSV 不动
    new_df = _concat_nonempty(frames)
    if rebuild:
        combined = new_df
    else:
        need_set = set(need_days)
        old = base[~base["ANNOUNCEMENT_DATE"].astype(str).str.slice(0, 10).isin(need_set)]
        combined = _concat_nonempty([old, new_df])

    day_set = set(target_days)
    result = combined[
        combined["ANNOUNCEMENT_DATE"].astype(str).str.slice(0, 10).isin(day_set)
    ].copy()
    if result.empty:
        raise RuntimeError(
            f"[disclosure] 30 天窗口拉到 0 条公告，拒绝写空表覆盖旧 CSV: {out_path}"
        )
    write_atomic(result, out_path)
    n_days = result["ANNOUNCEMENT_DATE"].astype(str).str.slice(0, 10).nunique()
    print(
        f"[disclosure] DONE: rows={len(result)} days={n_days} "
        f"fetched_days={len(need_days)} mode={mode}",
        flush=True,
    )
    return 0


def _make_session():
    import requests  # 延迟导入：模块加载零副作用

    s = requests.Session()
    s.headers.update(_REQUEST_HEADERS)
    return s


if __name__ == "__main__":
    sys.exit(main())
