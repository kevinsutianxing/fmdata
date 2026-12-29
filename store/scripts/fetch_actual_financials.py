#!/usr/bin/env python3
"""实际财报数据（东财业绩报表）：最近 4 个季度、全市场 → fundamentals/actual_financials.csv。

2026-11-28 晚改走代理池（台账 SZ3-052），不再调 akshare.stock_yjbb_em：
- akshare 那条路每页新开一条连接、取全部 37 列、请求不带超时——抽到慢出口要 6 秒一页，
  抽到连不上的出口就一直挂到配方超时（11-28 实取 120 秒 502）。
- 现在照 fmdata 其他东财脚本的做法套 QG 代理池，自己翻页：只取用得到的 8 列、一个出口一条长连接、
  每页带超时，哪一页失败就换出口重取那一页。
- 哪一期行数对不上就不写盘、退出 1，原来的 CSV 原样留着。

2026-12-08 改增量（治理对齐，台账 SZ3-106）：
- 接口按 sortColumns=UPDATE_DATE,SECURITY_CODE 倒序排，第 1 页（500 行）既带该期总行数 count、
  又有该期最新公告/最新修订的全部记录：先探第 1 页和本地逐行比，零变化就复用本地、整期只发 1 页
  请求；有变化再翻完整期（第 1 页的探针结果直接当第一页用，不重拉）。
- 周日那班、--force-full、本地文件读不出来 → 不复用，全部整期翻页（口径同前）。
- 写盘改原子写（同目录临时文件 + os.replace）：写一半断掉不留半截 CSV、旧文件原样保留；
  全部复用也重写一遍，保修改时间给治理 Phase 4b 审计。
"""
import argparse
import csv
import gzip
import hashlib
import fcntl
import json
import tempfile
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from fmdata.recipe_fetcher import _get_qg_proxy, _qg_ip_failed, _set_requests_proxy  # noqa: E402

URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
PAGE_SIZE = 500
# 东财这张表（RPT_LICO_FN_CPD）的英文原名 → 脚本里的短名，就是 akshare 那几列中文的出处
FIELDS = {
    "SECURITY_CODE": "code",          # 股票代码
    "SECURITY_NAME_ABBR": "name",     # 股票简称
    "UPDATE_DATE": "notice",          # 最新公告日期
    "BASIC_EPS": "eps",               # 每股收益
    "WEIGHTAVG_ROE": "roe",           # 净资产收益率
    "SJLTZ": "np_yoy",                # 净利润-同比增长
    "YSTZ": "rev_yoy",                # 营业总收入-同比增长
    "BPS": "bps",                     # 每股净资产
}
NUMERIC = ["eps", "roe", "np_yoy", "rev_yoy", "bps"]
LABELS = {"0331": "一季报", "0630": "半年报", "0930": "三季报", "1231": "年报"}
OUT = "/home/ubuntu/fmdata/store/fundamentals/actual_financials.csv"
# 输出的 13 列（= to_dataset 的产出顺序）；本地比对、拼表、写盘都按这个顺序来
OUT_COLUMNS = ['SECURITY_CODE', 'SECURITY_NAME_ABBR', 'REPORTDATE', 'BASIC_EPS', 'WEIGHTAVG_ROE',
               'SJLTZ', 'YSTZ', 'BPS', 'QDATE', 'DATATYPE', 'DATAYEAR', 'NOTICE_DATE', 'SECUCODE']
CN_TZ = timezone(timedelta(hours=8))


class NoProxy(Exception):
    """代理池两个池都抽不到出口。不走直连。"""


class FetchFailed(Exception):
    """这一页 / 这一期取不全。"""


def recent_periods(now):
    """最近 4 个已经到的季度末，形如 20260930（原脚本同款算法）。"""
    found = []
    for month, day in ((3, 31), (6, 30), (9, 30), (12, 31)):
        for offset in (0, -1):
            d = datetime(now.year + offset, month, day)
            if d <= now:
                found.append(d.strftime("%Y%m%d"))
    return sorted(set(found))[-4:]


def make_secucode(code):
    code = str(code).zfill(6)
    if code.startswith(('0', '3')):
        return f"{code}.SZ"
    elif code.startswith('6'):
        return f"{code}.SH"
    elif code.startswith(('4','8','92')):
        return f"{code}.BJ"
    return f"{code}.SZ"


def new_session():
    """新开一条连接，走 fmdata 的代理池（粘性：同一个出口一直用到失效）。"""
    proxy = _get_qg_proxy()
    if not proxy:
        raise NoProxy("QG proxy pool unavailable; refusing to call eastmoney without proxy (裸连被禁止)")
    _set_requests_proxy(proxy)
    return requests.Session()


def parse(body):
    """东财回包 → (这一页的原始行, 这一期总行数)。这一期没人披露 → ([], 0)；别的回包一律抛错。"""
    result = body.get("result")
    if body.get("success") and isinstance(result, dict):
        return result.get("data") or [], int(result.get("count") or 0)
    if result is None and body.get("code") == 9201 and "数据为空" in str(body.get("message")):
        return [], 0
    raise ValueError("unexpected response: success=%s code=%s" % (body.get("success"), body.get("code")))


def get_page(session, period, number):
    """取一页原始行。网络层、解析层的错都往上抛，由 Fetcher 换出口重取。"""
    params = {
        "sortColumns": "UPDATE_DATE,SECURITY_CODE",
        "sortTypes": "-1,-1",
        "pageSize": str(PAGE_SIZE),
        "pageNumber": str(number),
        "reportName": "RPT_LICO_FN_CPD",
        "columns": ",".join(FIELDS),
        "filter": "(REPORTDATE='%s-%s-%s')" % (period[:4], period[4:6], period[6:]),
    }
    return parse(session.get(URL, params=params, timeout=(8, 30)).json())


class Fetcher:
    """取页器：一个出口一条长连接；哪一页失败就换出口重取那一页。"""

    def __init__(self):
        self.session = new_session()

    def reconnect(self):
        self.session.close()
        _qg_ip_failed()
        self.session = new_session()

    def page(self, period, number, tries=6):
        """→ (这一页的原始行, 这一期总行数)。"""
        last = "未尝试"
        for attempt in range(1, tries + 1):
            try:
                return get_page(self.session, period, number)
            except Exception as e:  # noqa: BLE001 — 连不上、超时、回包不对，都按「这个出口不行」处理
                last = type(e).__name__
                if attempt < tries:
                    self.reconnect()
                    time.sleep(0.5 * attempt)
        raise FetchFailed(f"{period} 第 {number} 页取不到（试了 {tries} 次，最后一次：{last}）")

    def whole_period(self, period):
        """取一整期 → 原始行列表。翻页途中东财的总行数变了（有新公告进来）也算取不全。"""
        rows, count = self.page(period, 1)
        for number in range(2, -(-count // PAGE_SIZE) + 1):
            part, total = self.page(period, number)
            if total != count:
                raise FetchFailed(f"{period} 翻到第 {number} 页时总行数变了（{count} → {total}）")
            rows += part
        if len(rows) != count:
            raise FetchFailed(f"{period} 取到 {len(rows)} 行，东财说有 {count} 行")
        return rows

    def fetch_or_reuse(self, period: str, local_df: pd.DataFrame | None = None) -> tuple[pd.DataFrame | None, list[dict] | None, str]:
        """第 1 页探针：本地零变化就只发 1 页请求、复用本地；有变化再翻完整期。

        → (复用的本地表, 新拉的原始行, 模式)。模式 'reused' = 第 2 项为 None；
        'full' = 第 1 项为 None。口径和 whole_period 完全一致（页数、行数校验同款）。
        """
        if local_df is None or local_df.empty:
            return None, self.whole_period(period), "full"
        rows1, count = self.page(period, 1)
        if count == 0 or not rows1:
            return None, [], "full"
        if page1_matches_local(period, rows1, count, local_df):
            return local_df, None, "reused"
        rows = list(rows1)                      # 第 1 页的探针结果直接当第一页用，不重拉
        for number in range(2, -(-count // PAGE_SIZE) + 1):
            part, total = self.page(period, number)
            if total != count:
                raise FetchFailed(f"{period} 翻到第 {number} 页时总行数变了（{count} → {total}）")
            rows += part
        if len(rows) != count:
            raise FetchFailed(f"{period} 取到 {len(rows)} 行，东财说有 {count} 行")
        return None, rows, "full"


def to_dataset(frames):
    """{报告期: 原始行列表} → 原来那 13 列。数值列、日期列的转换和 akshare 一致。"""
    parts = []
    for period, rows in sorted(frames.items()):
        part = pd.DataFrame(rows).reindex(columns=list(FIELDS)).rename(columns=FIELDS)
        part["period"] = period
        parts.append(part)
    combined = pd.concat(parts, ignore_index=True)
    for col in NUMERIC:
        combined[col] = pd.to_numeric(combined[col], errors="coerce")
    notice = pd.to_datetime(combined["notice"], errors="coerce").dt.date.astype(str)
    mapped = pd.DataFrame({
        'SECURITY_CODE': combined['code'].apply(lambda x: str(x).zfill(6)),
        'SECURITY_NAME_ABBR': combined['name'],
        'REPORTDATE': combined['period'],
        'BASIC_EPS': combined['eps'],
        'WEIGHTAVG_ROE': combined['roe'],
        'SJLTZ': combined['np_yoy'],
        'YSTZ': combined['rev_yoy'],
        'BPS': combined['bps'],
        'QDATE': notice,
        'DATATYPE': combined['period'].apply(lambda p: f"{p[:4]}年 " + LABELS.get(p[4:], '')),
        'DATAYEAR': combined['period'].str[:4],
        'NOTICE_DATE': notice,
        'SECUCODE': combined['code'].apply(make_secucode),
    })
    # 同一只股票同一报告期留最后一行（原脚本原样保留）
    return mapped.drop_duplicates(subset=['SECURITY_CODE', 'REPORTDATE'], keep='last')


def read_existing(path) -> dict[str, pd.DataFrame] | None:
    """读本地 CSV → {报告期: 该期表}。缺文件 / 空表 / 列不齐一律 None（退回整期重取）。"""
    try:
        df = pd.read_csv(path, dtype={
            "SECURITY_CODE": str, "REPORTDATE": str, "DATAYEAR": str, "QDATE": str,
            "NOTICE_DATE": str, "SECUCODE": str, "SECURITY_NAME_ABBR": str, "DATATYPE": str,
        })
    except (OSError, pd.errors.EmptyDataError, ValueError):
        return None
    if df.empty or any(col not in df.columns for col in OUT_COLUMNS):
        return None
    for col in ("BASIC_EPS", "WEIGHTAVG_ROE", "SJLTZ", "YSTZ", "BPS"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    return {str(period): sub.reset_index(drop=True)
            for period, sub in df.groupby("REPORTDATE", sort=True)}


def page1_matches_local(period: str, rows1: list[dict], count: int, local_df: pd.DataFrame) -> bool:
    """第 1 页探针：判定这一期是否「零变化、可安全复用本地」。任一不符返回 False。"""
    if count <= 0 or count != len(local_df):
        return False
    if local_df["SECURITY_CODE"].duplicated().any():
        return False                     # 本地代码就有重复：文件多半被动过，整期重取才安全
    p1 = to_dataset({period: rows1})
    if len(p1) != len(rows1):            # 第 1 页本身就有重复代码
        return False
    local_idx = local_df.set_index("SECURITY_CODE")

    def text_same(value):
        """NaN / nan / NaT / 空串统一当「空」比，其余按字符串比。"""
        if value is None or (not isinstance(value, str) and pd.isna(value)):
            return ""
        text = str(value).strip()
        return "" if text in ("", "nan", "NaT", "None") else text

    def num_same(a, b):
        """两个数值同为 NaN 算相等；否则 isclose（东财重发的浮点可能有尾数差）。"""
        a_missing, b_missing = bool(pd.isna(a)), bool(pd.isna(b))
        if a_missing or b_missing:
            return a_missing and b_missing
        try:
            return math.isclose(float(a), float(b), rel_tol=1e-7, abs_tol=1e-9)
        except (TypeError, ValueError):
            return False

    for row in p1.to_dict("records"):
        code = row["SECURITY_CODE"]
        if code not in local_idx.index:
            return False
        local_row = local_idx.loc[code]
        if text_same(row["NOTICE_DATE"]) != text_same(local_row["NOTICE_DATE"]):
            return False
        if text_same(row["SECURITY_NAME_ABBR"]) != text_same(local_row["SECURITY_NAME_ABBR"]):
            return False
        for col in ("BASIC_EPS", "WEIGHTAVG_ROE", "SJLTZ", "YSTZ", "BPS"):
            if not num_same(row[col], local_row[col]):
                return False
    return True


def write_atomic(df: pd.DataFrame, out_path) -> None:
    """原子写盘：同目录临时文件 + os.replace。写一半断掉不留半截 CSV，旧文件原样保留。"""
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_name(f".{out.name}.{os.getpid()}.tmp")
    try:
        df.to_csv(tmp, index=False)
        os.replace(tmp, out)
    finally:
        if tmp.exists():
            tmp.unlink()


def record_review(path, data):
    """Restrict the local diff to the service account. Never expose keys in logs."""
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        json.dump(data, stream)
    os.replace(stream.name, path)


from store.scripts import withdrawal_review as withdrawal  # noqa: E402

RETAINED = "retained_history"


def review_root(out):
    # Never let a trial export read or write the production approval ledger.
    if Path(out).resolve() == Path(OUT).resolve():
        return Path.home() / ".local/state/fmdata-financials"
    return Path(out).parent / ".financial-review"


def reviewed_history(out, period, prior, lost, baseline):
    """Approval preserves the row. It never permits dropping or fabricating it."""
    path = review_root(out) / "approved.json"
    if not path.is_file() or path.is_symlink():
        return set()
    st = path.stat()
    if st.st_uid != os.getuid() or st.st_mode & 0o077:
        return set()
    approval = json.loads(path.read_text())
    if not approval.get("reviewed_at") or not approval.get("reason"):
        return set()
    names = approval["periods"].get(period, {})
    eligible = set(lost).intersection(names)
    if not eligible:
        return set()
    universe = Path(out).resolve().parents[1] / "reference/stock_list.csv"
    if (not universe.is_file() or universe.is_symlink()
            or not 0 <= time.time() - universe.stat().st_mtime <= 7 * 86400):
        return set()
    with universe.open(encoding="utf-8-sig", newline="") as f:
        listed = set()
        for row in csv.DictReader(f, strict=True):
            code = row["symbol"]
            if not (len(code) == 6 and code.isdigit() and row["ts_code"].split(".")[0] == code):
                return set()
            listed.add(code)
    if len(listed) < 5000:
        return set()
    result = set()
    for row in prior[prior.SECURITY_CODE.isin(eligible)].to_dict("records"):
        code = row["SECURITY_CODE"]
        if (code not in listed and code.startswith(("83", "87"))
                and names[code] == row["SECURITY_NAME_ABBR"]
                and (approval["snapshot_sha256"] == baseline
                     or row.get("UPSTREAM_STATUS") == RETAINED)):
            result.add(code)
    return result


def preserve_snapshot(out, digest):
    root = review_root(out) / "history"
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    target = root / (digest + ".csv.gz")
    if not target.exists():
        raw = Path(out).read_bytes()
        if hashlib.sha256(raw).hexdigest() != digest:
            raise FetchFailed("snapshot changed before archive")
        with tempfile.NamedTemporaryFile(dir=root, delete=False) as f:
            f.write(gzip.compress(raw, compresslevel=3))
        os.replace(f.name, target)
    if hashlib.sha256(gzip.decompress(target.read_bytes())).hexdigest() != digest:
        raise FetchFailed("invalid history archive")


def main(out=OUT, now=None, force_full=False):
    # Serialize writers across governance, scheduled repair and manual re-fetch.
    # No lock file in the data catalog. Readers see only atomic replacements.
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(Path(out).parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise FetchFailed("financial snapshot refresh already in progress") from None
        return refresh(out, now, force_full)
    finally:
        os.close(fd)


def refresh(out, now, force_full):
    pending = Path(out).with_suffix(".review.json")
    if pending.exists() and json.loads(pending.read_text()).get("pending", True):
        # A failed comparison may be outside page 1 even if total count is unchanged.
        force_full = True
    now_dt = now or datetime.now()
    sunday = (now_dt.astimezone(CN_TZ) if now_dt.tzinfo else now_dt).weekday() == 6
    periods = recent_periods(now_dt)
    # The early job also catches corrections outside the first page.
    local_time = now_dt.astimezone(CN_TZ) if now_dt.tzinfo else now_dt
    def identity():
        try:
            stat = Path(out).stat()
            return stat.st_ino, stat.st_size, stat.st_mtime_ns
        except FileNotFoundError:
            return None
    original = identity()
    previous = read_existing(out)
    if original is not None and previous is None:
        raise FetchFailed("current snapshot unreadable, refusing to overwrite")
    baseline = hashlib.sha256(Path(out).read_bytes()).hexdigest() if original else None
    if previous and any(
        part.SECURITY_CODE.duplicated().any() or part.SECURITY_CODE.isna().any()
        for part in previous.values()
    ):
        raise FetchFailed("invalid local financial keys, refusing to overwrite")
    flagged = previous and any("UPSTREAM_STATUS" in part for part in previous.values())
    problems, retained, repeated = [], {}, {}
    decision = None
    existing = None if (force_full or sunday or local_time.hour == 3) else previous
    fetcher = Fetcher()
    # 老式假取页器（只有 whole_period，比如测试里的 FakeFetcher）零影响：没有 fetch_or_reuse 就一律整期翻
    can_reuse = existing is not None and hasattr(fetcher, "fetch_or_reuse")
    frames, reused = {}, {}
    for period in periods:
        local_df = existing.get(period) if can_reuse else None
        if local_df is not None and "UPSTREAM_STATUS" in local_df:
            if local_df["UPSTREAM_STATUS"].eq(RETAINED).any():
                local_df = None  # Local count includes history. Never reuse a stale approval.
        if local_df is not None:
            try:
                df, rows, mode = fetcher.fetch_or_reuse(period, local_df)
            except FetchFailed as e:  # 多半是翻页途中来了新公告，整期重来一次
                print(f"  Retry {period}: {e}")
                df, rows, mode = None, fetcher.whole_period(period), "full"
        else:
            try:
                rows = fetcher.whole_period(period)
            except FetchFailed as e:
                print(f"  Retry {period}: {e}")
                rows = fetcher.whole_period(period)
            df, mode = None, "full"
        if mode != "reused":
            expected = set(previous[period]["SECURITY_CODE"]) if previous and period in previous else set()
            for attempt in range(2):
                codes = [str(r.get("SECURITY_CODE", "")).zfill(6) for r in rows]
                invalid = any(not str(r.get("SECURITY_CODE", "")).isdigit() or len(c) != 6
                              for r, c in zip(rows, codes))
                lost = expected - set(codes)
                duplicates = len(codes) - len(set(codes))
                approved = set()
                if lost and not invalid and not duplicates and rows:
                    approved = reviewed_history(out, period, previous[period], lost, baseline)
                    auto = withdrawal.prior_auto(review_root(out), period, previous[period], lost - approved)
                    if auto:
                        listed = withdrawal.active(out)
                        if listed and not auto.intersection(listed):
                            approved.update(auto)
                if not attempt and lost and not invalid and not duplicates and rows:
                    repeated[period] = lost - approved
                if not (lost - approved or duplicates or invalid):
                    if approved:
                        retained[period] = sorted(approved)
                    break
                if attempt:
                    if approved:
                        retained[period] = sorted(approved)
                    problems.append(dict(period=period, removed=sorted(lost - approved),
                                         duplicates=duplicates, invalid=bool(invalid)))
                    break
                rows = fetcher.whole_period(period)
        if mode == "reused":
            reused[period] = df.copy()
            print(f"  Reused {period}: {len(df)} rows (unchanged)")
        else:
            if rows:
                frames[period] = rows
            print(f"  Fetched {period}: {len(rows)} rows")
    # Test/alternate exports never auto-contact the exchange.
    if problems and Path(out).resolve() == Path(OUT).resolve():
        try:
            decision = withdrawal.evaluate(out, problems, repeated, previous, local_time, baseline)
        except (OSError, ValueError, KeyError, TypeError, csv.Error, requests.RequestException):
            decision = None
        if decision:
            for period, entries in decision["periods"].items():
                retained[period] = sorted(set(retained.get(period, [])) | set(entries))
            problems = []
    if problems:
        record_review(pending, dict(**problems[0], problems=problems, pending=True,
                                    snapshot_sha256=baseline))
        missing = sum(len(x["removed"]) for x in problems)
        raise FetchFailed(f"{len(problems)} periods failed, missing={missing}; previous snapshot retained")
    if not frames and not reused:
        print("ERROR: No data fetched")
        return 1
    by_period = {}
    if frames:
        mapped = to_dataset(frames)
        for period, part in mapped.groupby("REPORTDATE", sort=True):
            by_period[str(period)] = part.reset_index(drop=True)
    by_period.update(reused)
    history = []
    for period, codes in retained.items():
        old = previous[period]
        rows = old.loc[old.SECURITY_CODE.isin(codes), OUT_COLUMNS].copy()
        if len(rows) != len(codes):
            raise FetchFailed("ambiguous history key")
        history.append(rows)
    combined = pd.concat([by_period[p] for p in sorted(by_period)], ignore_index=True)
    final = combined.reindex(columns=OUT_COLUMNS).drop_duplicates(
        subset=['SECURITY_CODE', 'REPORTDATE'], keep='last')
    final["SECUCODE"] = final["SECURITY_CODE"].map(make_secucode)
    if retained or flagged:
        final = final.copy()
        final["UPSTREAM_STATUS"] = "reported"
        for part in history:
            part["UPSTREAM_STATUS"] = RETAINED
        final = pd.concat([final, *history], ignore_index=True)
        if final.duplicated(["REPORTDATE", "SECURITY_CODE"]).any():
            raise FetchFailed("duplicate retained key")
    if original and (retained or flagged or pending.exists()):
        preserve_snapshot(out, baseline)
    if identity() != original:
        raise FetchFailed("concurrent update, retry with fresh baseline")
    if decision:
        withdrawal.archive(review_root(out), decision, record_review)
    write_atomic(final, out)             # 全部复用也重写一遍：治理 Phase 4b 按修改时间审计
    if pending.exists() or retained or flagged:
        record_review(pending, dict(pending=False, retained=retained, previous_sha256=baseline))
    print(f"Saved {len(final)} rows to {out}")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="实际财报数据（东财业绩报表）最近 4 个季度增量刷新")
    parser.add_argument("--force-full", action="store_true", help="忽略本地文件，全部整期翻页重取")
    parser.add_argument("--out", default=OUT, help="输出 CSV 路径（默认 %(default)s）")
    parser.add_argument("--now", default=None, help="ISO 8601 时刻，仅测试用（默认当前时间）")
    args = parser.parse_args()
    now = datetime.fromisoformat(args.now) if args.now else None
    try:
        sys.exit(main(out=args.out, now=now, force_full=args.force_full))
    except (FetchFailed, NoProxy) as e:
        print(f"ERROR: {e}; existing CSV left untouched")
        sys.exit(1)
