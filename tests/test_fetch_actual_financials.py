"""store/scripts/fetch_actual_financials.py（2026-11-28 晚改走代理池、自己翻页）的离线测试。

不联网、不抽代理：new_session 换成假连接，按页号给回包。"""
import importlib.util
import os
from datetime import datetime

import pandas as pd
import pytest

SCRIPT = os.environ.get("AF_SCRIPT", "/home/ubuntu/fmdata/store/scripts/fetch_actual_financials.py")
if "def main(" not in open(SCRIPT, encoding="utf-8").read():
    # 改走代理池之前的旧脚本没有 main 入口，一 import 就直连东财、重写线上数据文件（2026-11-28 踩过一次）
    raise SystemExit("拒绝执行：%s 不是改走代理池后的版本（没有 main 入口），import 它会直连东财并写线上文件。"
                     "部署之前请用 AF_SCRIPT 指向新脚本。" % SCRIPT)
spec = importlib.util.spec_from_file_location("fetch_actual_financials", SCRIPT)
af = importlib.util.module_from_spec(spec)
spec.loader.exec_module(af)

ROW = {"SECURITY_CODE": "000001", "SECURITY_NAME_ABBR": "平安银行", "UPDATE_DATE": "2026-10-22 00:00:00",
       "BASIC_EPS": 1.23, "WEIGHTAVG_ROE": None, "SJLTZ": 2.5, "YSTZ": -3.0, "BPS": 12.0}
EMPTY = {"version": None, "result": None, "success": False, "message": "返回数据为空", "code": 9201}
COLS = "SECURITY_CODE,SECURITY_NAME_ABBR,UPDATE_DATE,BASIC_EPS,WEIGHTAVG_ROE,SJLTZ,YSTZ,BPS"


def rows_of(n, start=0):
    return [dict(ROW, SECURITY_CODE="%06d" % (start + i)) for i in range(n)]


def body(rows, count):
    return {"success": True, "code": 0, "message": "ok",
            "result": {"data": rows, "count": count, "pages": -(-count // 500)}}


class FakeResponse:
    def __init__(self, body_):
        self._body = body_

    def json(self):
        return self._body


class FakeSession:
    """按页号给回包（by_page）；没准备到的页号直接 KeyError，测试失败。记下每次请求的页号。"""

    def __init__(self, by_page=None, raise_always=None):
        self.by_page = by_page or {}
        self.raise_always = raise_always
        self.pages = []
        self.closed = False

    def get(self, url, params=None, timeout=None):
        self.pages.append((int(params["pageNumber"]), params["filter"], params["columns"], timeout))
        if self.raise_always is not None:
            raise self.raise_always
        return FakeResponse(self.by_page[int(params["pageNumber"])])

    def close(self):
        self.closed = True


@pytest.fixture
def offline(monkeypatch):
    """不抽代理（作废出口只计数）、不真的 sleep；new_session 由各测试自己换。"""
    invalidated = []
    monkeypatch.setattr(af, "_qg_ip_failed", lambda: invalidated.append(1))
    monkeypatch.setattr(af.time, "sleep", lambda s: None)
    return invalidated


@pytest.mark.parametrize("now, expected", [
    (datetime(2026, 11, 28, 22, 0), ["20251231", "20260331", "20260630", "20260930"]),
    (datetime(2026, 12, 31, 9, 0), ["20260331", "20260630", "20260930", "20261231"]),
    (datetime(2027, 1, 5), ["20260331", "20260630", "20260930", "20261231"]),
    (datetime(2026, 3, 31, 0, 0), ["20250630", "20250930", "20251231", "20260331"]),
])
def test_recent_periods(now, expected):
    assert af.recent_periods(now) == expected


def test_parse_ok_empty_and_other():
    assert af.parse(body(rows_of(3), 1200)) == (rows_of(3), 1200)
    assert af.parse(EMPTY) == ([], 0)
    for bad in ({"success": False, "code": 500, "result": None, "message": "x"},
                {"success": True, "result": None},
                {"success": False, "code": 9201, "result": None, "message": "别的错"}):
        with pytest.raises(ValueError):
            af.parse(bad)


def test_get_page_asks_for_eight_columns_with_timeout():
    s = FakeSession({3: body(rows_of(2), 2)})
    assert af.get_page(s, "20260930", 3) == (rows_of(2), 2)
    page, flt, columns, timeout = s.pages[0]
    assert (page, flt, timeout) == (3, "(REPORTDATE='2026-09-30')", (8, 30))
    assert columns == COLS


def test_page_changes_exit_and_retries_same_page(offline, monkeypatch):
    made = []

    def new_session():
        s = FakeSession(raise_always=ConnectionError()) if not made else FakeSession({1: body(rows_of(500), 1200)})
        made.append(s)
        return s

    monkeypatch.setattr(af, "new_session", new_session)
    fetcher = af.Fetcher()
    rows, count = fetcher.page("20260930", 1)
    assert (len(rows), count) == (500, 1200)
    assert offline == [1]                                      # 作废了 1 次出口
    assert made[0].closed and fetcher.session is made[1]       # 旧连接关了，换到新连接
    assert [p[0] for p in made[0].pages] + [p[0] for p in made[1].pages] == [1, 1]   # 重取的是同一页


def test_no_direct_call_when_pool_is_empty(offline, monkeypatch):
    made = []

    def new_session():
        if made:                       # 第二次抽不到出口
            raise af.NoProxy("pool empty")
        s = FakeSession(raise_always=ConnectionError())
        made.append(s)
        return s

    monkeypatch.setattr(af, "new_session", new_session)
    fetcher = af.Fetcher()
    with pytest.raises(af.NoProxy):
        fetcher.page("20260930", 1)
    assert len(made[0].pages) == 1     # 抽不到出口之后没有再发任何请求（不走直连）


def test_page_gives_up_after_tries(offline, monkeypatch):
    made = []

    def new_session():
        s = FakeSession(raise_always=TimeoutError())
        made.append(s)
        return s

    monkeypatch.setattr(af, "new_session", new_session)
    with pytest.raises(af.FetchFailed, match="20260930 第 2 页取不到（试了 6 次，最后一次：TimeoutError"):
        af.Fetcher().page("20260930", 2)
    assert len(made) == 6              # 每次重试都换了一个出口


def test_whole_period_walks_every_page(offline, monkeypatch):
    by_page = {1: body(rows_of(500, 0), 1200), 2: body(rows_of(500, 500), 1200), 3: body(rows_of(200, 1000), 1200)}
    monkeypatch.setattr(af, "new_session", lambda: FakeSession(by_page))
    fetcher = af.Fetcher()
    rows = fetcher.whole_period("20260930")
    assert len(rows) == 1200 and len({r["SECURITY_CODE"] for r in rows}) == 1200
    assert offline == []               # 全程没换出口
    assert [p[0] for p in fetcher.session.pages] == [1, 2, 3]


@pytest.mark.parametrize("by_page, message", [
    ({1: body(rows_of(500, 0), 600), 2: body(rows_of(100, 500), 601)}, "总行数变了（600 → 601）"),
    ({1: body(rows_of(500, 0), 600), 2: body(rows_of(50, 500), 600)}, "取到 550 行，东财说有 600 行"),
])
def test_whole_period_refuses_inconsistent_pages(offline, monkeypatch, by_page, message):
    monkeypatch.setattr(af, "new_session", lambda: FakeSession(by_page))
    with pytest.raises(af.FetchFailed, match=message):
        af.Fetcher().whole_period("20260930")


def test_whole_period_empty_is_zero_rows(offline, monkeypatch):
    monkeypatch.setattr(af, "new_session", lambda: FakeSession({1: EMPTY}))
    assert af.Fetcher().whole_period("20261231") == []


def test_to_dataset_same_as_old_mapping():
    raw = [dict(ROW, SECURITY_CODE="000001"),
           dict(ROW, SECURITY_CODE="600519", WEIGHTAVG_ROE=24.5, YSTZ=None),
           dict(ROW, SECURITY_CODE="430047", BASIC_EPS=None, UPDATE_DATE=None),           # 缺值：数值空、没有公告日
           dict(ROW, SECURITY_CODE="830799", BASIC_EPS=0.5),
           dict(ROW, SECURITY_CODE="830799", SECURITY_NAME_ABBR="同代码后一行")]            # 同一代码两行，留后一行
    got = af.to_dataset({"20260930": raw}).reset_index(drop=True)

    # 参照：原脚本的映射代码（原样），喂 akshare 风格的中文列
    ak = pd.DataFrame(raw).rename(columns={"SECURITY_CODE": "股票代码", "SECURITY_NAME_ABBR": "股票简称",
                                           "UPDATE_DATE": "最新公告日期", "BASIC_EPS": "每股收益",
                                           "WEIGHTAVG_ROE": "净资产收益率", "SJLTZ": "净利润-同比增长",
                                           "YSTZ": "营业总收入-同比增长", "BPS": "每股净资产"})
    for col in ["每股收益", "净利润-同比增长", "营业总收入-同比增长", "每股净资产", "净资产收益率"]:
        ak[col] = pd.to_numeric(ak[col], errors="coerce")
    ak["最新公告日期"] = pd.to_datetime(ak["最新公告日期"], errors="coerce").dt.date
    ak["_period"] = "20260930"
    combined = ak

    def make_secucode(code):
        code = str(code).zfill(6)
        if code.startswith(('0', '3')):
            return f"{code}.SZ"
        elif code.startswith('6'):
            return f"{code}.SH"
        elif code.startswith('8') or code.startswith('4'):
            return f"{code}.BJ"
        return f"{code}.SZ"

    old = pd.DataFrame({
        'SECURITY_CODE': combined['股票代码'].apply(lambda x: str(x).zfill(6)),
        'SECURITY_NAME_ABBR': combined['股票简称'],
        'REPORTDATE': combined['_period'],
        'BASIC_EPS': combined['每股收益'],
        'WEIGHTAVG_ROE': combined['净资产收益率'],
        'SJLTZ': combined['净利润-同比增长'],
        'YSTZ': combined['营业总收入-同比增长'],
        'BPS': combined['每股净资产'],
        'QDATE': combined['最新公告日期'].astype(str),
        'DATATYPE': combined['_period'].apply(lambda p: f"{p[:4]}年 " + {'0331': '一季报', '0630': '半年报', '0930': '三季报', '1231': '年报'}.get(p[4:], '')),
        'DATAYEAR': combined['_period'].str[:4],
        'NOTICE_DATE': combined['最新公告日期'].astype(str),
        'SECUCODE': combined['股票代码'].apply(make_secucode),
    }).drop_duplicates(subset=['SECURITY_CODE', 'REPORTDATE'], keep='last').reset_index(drop=True)
    pd.testing.assert_frame_equal(got, old)
    assert list(got.columns) == list(old.columns) and len(got) == 4
    assert got.loc[3, "SECURITY_NAME_ABBR"] == "同代码后一行"     # 同代码留最后一行
    assert sorted(set(got["SECUCODE"].str[-2:])) == ["BJ", "SH", "SZ"]
    assert pd.isna(got.loc[2, "QDATE"]) and pd.isna(got.loc[2, "BASIC_EPS"])        # 缺值和原来一样：日期空、数值空


def test_main_writes_rows_and_prints(monkeypatch, tmp_path, capsys):
    class FakeFetcher:
        def whole_period(self, period):
            return rows_of(3) if period == "20260930" else []

    monkeypatch.setattr(af, "Fetcher", FakeFetcher)
    out = tmp_path / "a.csv"
    assert af.main(out=str(out), now=datetime(2026, 11, 28)) == 0
    assert len(pd.read_csv(out)) == 3
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "  Fetched 20251231: 0 rows" and lines[-2] == "  Fetched 20260930: 3 rows"
    assert lines[-1] == f"Saved 3 rows to {out}"


def test_main_retries_a_period_once(monkeypatch, tmp_path, capsys):
    failed_once = []

    class FakeFetcher:
        def whole_period(self, period):
            if period == "20260331" and not failed_once:     # 第一期后的那一期第一次失败
                failed_once.append(period)
                raise af.FetchFailed("20260331 翻到第 2 页时总行数变了（600 → 601）")
            return rows_of(2)

    monkeypatch.setattr(af, "Fetcher", FakeFetcher)
    out = tmp_path / "a.csv"
    assert af.main(out=str(out), now=datetime(2026, 11, 28)) == 0
    assert capsys.readouterr().out.splitlines()[1] == "  Retry 20260331: 20260331 翻到第 2 页时总行数变了（600 → 601）"
    assert len(pd.read_csv(out)) == 8


def test_main_leaves_old_file_alone_on_failure(monkeypatch, tmp_path):
    class FakeFetcher:
        def whole_period(self, period):
            raise af.FetchFailed(f"{period} 第 1 页取不到（试了 6 次，最后一次：TimeoutError）")

    monkeypatch.setattr(af, "Fetcher", FakeFetcher)
    out = tmp_path / "a.csv"
    out.write_text("old\n")
    with pytest.raises(af.FetchFailed):
        af.main(out=str(out), now=datetime(2026, 11, 28))
    assert out.read_text() == "old\n"
