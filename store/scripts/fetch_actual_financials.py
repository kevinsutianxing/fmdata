#!/usr/bin/env python3
"""实际财报数据（东财业绩报表）：最近 4 个季度、全市场 → fundamentals/actual_financials.csv。

2026-11-28 晚改走代理池（台账 SZ3-052），不再调 akshare.stock_yjbb_em：
- akshare 那条路每页新开一条连接、取全部 37 列、请求不带超时——抽到慢出口要 6 秒一页，
  抽到连不上的出口就一直挂到配方超时（11-28 实取 120 秒 502）。
- 现在照 fmdata 其他东财脚本的做法套 QG 代理池，自己翻页：只取用得到的 8 列、一个出口一条长连接、
  每页带超时，哪一页失败就换出口重取那一页。
- 哪一期行数对不上就不写盘、退出 1，原来的 CSV 原样留着。
"""
import sys
import time
from datetime import datetime

import pandas as pd
import requests

sys.path.insert(0, "/home/ubuntu/fmdata")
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
    elif code.startswith('8') or code.startswith('4'):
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


def main(out=OUT, now=None):
    periods = recent_periods(now or datetime.now())
    fetcher = Fetcher()
    frames = {}
    for period in periods:
        try:
            rows = fetcher.whole_period(period)
        except FetchFailed as e:  # 多半是翻页途中来了新公告，整期重来一次
            print(f"  Retry {period}: {e}")
            rows = fetcher.whole_period(period)
        print(f"  Fetched {period}: {len(rows)} rows")
        if rows:
            frames[period] = rows
    if not frames:
        print("ERROR: No data fetched")
        return 1
    mapped = to_dataset(frames)
    mapped.to_csv(out, index=False)
    print(f"Saved {len(mapped)} rows to {out}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (FetchFailed, NoProxy) as e:
        print(f"ERROR: {e}; existing CSV left untouched")
        sys.exit(1)
