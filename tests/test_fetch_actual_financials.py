"""store/scripts/fetch_actual_financials.py（2026-11-28 晚改走代理池、自己翻页）的离线测试。

不联网、不抽代理：new_session 换成假连接，按页号给回包。"""
import importlib.util
import os
from datetime import datetime

import pandas as pd
import pytest

SCRIPT = os.environ.get("AF_SCRIPT") or os.path.join(os.path.dirname(__file__), "../store/scripts/fetch_actual_financials.py")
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


# ============================================================================
# 以下为 2026-12-08 治理对齐（SZ3-106：第 1 页探针复用本地 + 周日整取 + 原子写）新增。
# 上面 17 条原测试保持原样；两道防写生产 store 闸门照样板 test_fetch_cboe_historical.py
# 原样抄（SZ3-105：当天一版测试曾把生产汇总表覆盖成假数据）。
# ============================================================================
import builtins
import io
import tempfile

_SANDBOX_AF = tempfile.TemporaryDirectory(prefix="fetch_actual_financials-test-")
af.OUT = os.path.join(_SANDBOX_AF.name, "actual_financials.csv")   # 闸 1：加载即改指临时目录
# （main 的默认参数在 def 时已绑原路径，默认路径真要写盘由闸 2 兜住）
PROD_STORE = "/data/fmdata/store/"         # ~/fmdata 是它的符号链接，路径先 resolve 再比


def _in_prod_store(path) -> bool:
    try:
        return os.path.realpath(os.fsdecode(path)).startswith(PROD_STORE)
    except TypeError:                                    # 文件描述符之类：不是路径
        return False


@pytest.fixture(autouse=True)
def _no_writes_into_production_store(monkeypatch):
    """闸 2：用例期间往生产 store 里写（含改名进去）一律报错。"""
    real_open, real_os_open = builtins.open, os.open
    real_rename, real_replace = os.rename, os.replace

    def guarded_open(file, mode="r", *args, **kwargs):
        if any(ch in mode for ch in "wax+") and _in_prod_store(file):
            raise RuntimeError(f"测试里不许写生产 store：{file}")
        return real_open(file, mode, *args, **kwargs)

    def guarded_os_open(path, flags, *args, **kwargs):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND) and _in_prod_store(path):
            raise RuntimeError(f"测试里不许写生产 store：{path}")
        return real_os_open(path, flags, *args, **kwargs)

    def guarded_rename(src, dst, *args, **kwargs):
        if _in_prod_store(src) or _in_prod_store(dst):
            raise RuntimeError(f"测试里不许改名生产 store 里的文件：{src} → {dst}")
        return real_rename(src, dst, *args, **kwargs)

    def guarded_replace(src, dst, *args, **kwargs):
        if _in_prod_store(src) or _in_prod_store(dst):
            raise RuntimeError(f"测试里不许覆盖生产 store 里的文件：{src} → {dst}")
        return real_replace(src, dst, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", guarded_open)
    monkeypatch.setattr(io, "open", guarded_open)
    monkeypatch.setattr(os, "open", guarded_os_open)
    monkeypatch.setattr(os, "rename", guarded_rename)
    monkeypatch.setattr(os, "replace", guarded_replace)


# ---------- 增量/原子写用例的公共布置 ----------

class PeriodSession:
    """按 (报告期, 页号) 给回包的假连接：同一页号在不同报告期下数据不同（FakeSession 只认页号，做不到）。"""

    def __init__(self, by_period_page):
        self.by_period_page = by_period_page
        self.requests = []                       # 按顺序记 (报告期, 页号)
        self.closed = False

    def get(self, url, params=None, timeout=None):
        period = params["filter"].split("'")[1].replace("-", "")
        page = int(params["pageNumber"])
        self.requests.append((period, page))
        return FakeResponse(self.by_period_page[(period, page)])

    def close(self):
        self.closed = True


def _wire_real_fetcher(monkeypatch, by_period_page):
    """让真 Fetcher（带 fetch_or_reuse 的那个）用按 (报告期, 页号) 给回包的假连接。"""
    session = PeriodSession(by_period_page)
    monkeypatch.setattr(af, "new_session", lambda: session)
    return session


def _two_period_pages():
    """假上游：20251231 / 20260331 还没人披露（EMPTY），20260630 / 20260930 各 600 行
    （第 1 页 500 + 第 2 页 100）。按 (报告期, 页号) 给回包。"""
    return {
        ("20251231", 1): EMPTY,
        ("20260331", 1): EMPTY,
        ("20260630", 1): body(rows_of(500, 0), 600),
        ("20260630", 2): body(rows_of(100, 500), 600),
        ("20260930", 1): body(rows_of(500, 1000), 600),
        ("20260930", 2): body(rows_of(100, 1500), 600),
    }


# ---------- 两道闸各自管用 ----------

def test_guard_writes_into_production_store_are_blocked(tmp_path):
    target = "/home/ubuntu/fmdata/store/fundamentals/actual_financials.csv"
    assert _in_prod_store(target)                     # 经 ~/fmdata 符号链接写的也认得
    assert not _in_prod_store(str(tmp_path / "x.csv"))
    assert af.OUT.startswith(_SANDBOX_AF.name)        # 闸 1：加载即已改指临时目录
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open(target, "w")
    with pytest.raises(RuntimeError, match="不许覆盖生产 store"):
        os.replace(str(tmp_path / "a.csv"), target)   # 原子写最后那步 os.replace 也被拦
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        pd.DataFrame({"a": [1]}).to_csv(target)       # to_csv 走的也是被拦的 open


# ---------- main() 增量闸门 ----------

def test_main_reuses_unchanged_periods_with_only_page1(monkeypatch, tmp_path, capsys):
    now = datetime(2026, 11, 28)                      # 周六，允许复用
    _wire_real_fetcher(monkeypatch, _two_period_pages())
    out = tmp_path / "a.csv"
    assert af.main(out=str(out), now=now) == 0        # 第一遍：整期翻页，写出本地文件
    first_df = pd.read_csv(out, dtype={"SECURITY_CODE": str, "REPORTDATE": str})
    assert len(first_df) == 1200
    stamp = os.stat(out).st_mtime_ns
    os.utime(out, ns=(stamp - 3600 * 10**9, stamp - 3600 * 10**9))   # 把 mtime 拨老 1 小时

    session = _wire_real_fetcher(monkeypatch, _two_period_pages())
    capsys.readouterr()
    assert af.main(out=str(out), now=now) == 0        # 第二遍：每期只探第 1 页
    assert session.requests == [("20251231", 1), ("20260331", 1),
                                ("20260630", 1), ("20260930", 1)]    # 没翻第 2 页
    lines = capsys.readouterr().out.splitlines()
    assert lines == ["  Fetched 20251231: 0 rows",
                     "  Fetched 20260331: 0 rows",
                     "  Reused 20260630: 600 rows (unchanged)",
                     "  Reused 20260930: 600 rows (unchanged)",
                     f"Saved 1200 rows to {out}"]
    second_df = pd.read_csv(out, dtype={"SECURITY_CODE": str, "REPORTDATE": str})
    pd.testing.assert_frame_equal(second_df, first_df)               # 输出逐行一致
    assert os.stat(out).st_mtime_ns > stamp - 3600 * 10**9           # 全复用也重写：mtime 更新


def test_main_refetches_period_when_count_changes(monkeypatch, tmp_path, capsys):
    now = datetime(2026, 11, 28)
    _wire_real_fetcher(monkeypatch, _two_period_pages())
    out = tmp_path / "a.csv"
    assert af.main(out=str(out), now=now) == 0

    # 上游来了第 601 行：20260630 变成 601 行（第 1 页不变、第 2 页多 1 行），20260930 不变
    by_page = _two_period_pages()
    by_page[("20260630", 1)] = body(rows_of(500, 0), 601)
    by_page[("20260630", 2)] = body(rows_of(101, 500), 601)
    session = _wire_real_fetcher(monkeypatch, by_page)
    capsys.readouterr()
    assert af.main(out=str(out), now=now) == 0
    # 变了的那期：第 1 页只拉一次（探针兼第一页，不重拉），接着翻第 2 页；没变的那期仍只探第 1 页
    assert session.requests == [("20251231", 1), ("20260331", 1),
                                ("20260630", 1), ("20260630", 2), ("20260930", 1)]
    df = pd.read_csv(out, dtype={"SECURITY_CODE": str, "REPORTDATE": str})
    assert (df["REPORTDATE"] == "20260630").sum() == 601
    assert (df["REPORTDATE"] == "20260930").sum() == 600
    assert "000600" in set(df["SECURITY_CODE"])       # 新来的那行也在
    lines = capsys.readouterr().out.splitlines()
    assert "  Fetched 20260630: 601 rows" in lines
    assert "  Reused 20260930: 600 rows (unchanged)" in lines


def test_main_refetches_period_when_page1_value_revised(monkeypatch, tmp_path, capsys):
    now = datetime(2026, 11, 28)
    _wire_real_fetcher(monkeypatch, _two_period_pages())
    out = tmp_path / "a.csv"
    assert af.main(out=str(out), now=now) == 0

    # count 还是 600，但第 1 页里 000123 的 EPS 和公告日改了（财报修订）
    by_page = _two_period_pages()
    page1 = by_page[("20260630", 1)]["result"]["data"]
    idx = next(i for i, r in enumerate(page1) if r["SECURITY_CODE"] == "000123")
    page1[idx] = dict(page1[idx], BASIC_EPS=9.99, UPDATE_DATE="2026-11-20 00:00:00")
    session = _wire_real_fetcher(monkeypatch, by_page)
    capsys.readouterr()
    assert af.main(out=str(out), now=now) == 0
    assert session.requests == [("20251231", 1), ("20260331", 1),
                                ("20260630", 1), ("20260630", 2), ("20260930", 1)]
    df = pd.read_csv(out, dtype={"SECURITY_CODE": str, "REPORTDATE": str})
    row = df.loc[df["SECURITY_CODE"] == "000123"].iloc[0]
    assert row["BASIC_EPS"] == 9.99 and row["NOTICE_DATE"] == "2026-11-20"
    assert "  Fetched 20260630: 600 rows" in capsys.readouterr().out.splitlines()


def test_main_sunday_and_force_full_skip_reuse(monkeypatch, tmp_path, capsys):
    _wire_real_fetcher(monkeypatch, _two_period_pages())
    out = tmp_path / "a.csv"
    assert af.main(out=str(out), now=datetime(2026, 11, 28)) == 0    # 周六先写出本地文件
    assert len(pd.read_csv(out)) == 1200

    full_walk = [("20251231", 1), ("20260331", 1),
                 ("20260630", 1), ("20260630", 2), ("20260930", 1), ("20260930", 2)]

    # 周日（2026-11-29）：有本地也不复用，全部整期翻完
    session = _wire_real_fetcher(monkeypatch, _two_period_pages())
    capsys.readouterr()
    assert af.main(out=str(out), now=datetime(2026, 11, 29)) == 0
    assert session.requests == full_walk
    assert "  Reused" not in capsys.readouterr().out

    # 非周日 + force_full=True：同样全部整期翻完
    session = _wire_real_fetcher(monkeypatch, _two_period_pages())
    capsys.readouterr()
    assert af.main(out=str(out), now=datetime(2026, 11, 30), force_full=True) == 0   # 周一
    assert session.requests == full_walk
    assert "  Reused" not in capsys.readouterr().out


def test_main_atomic_write_leaves_no_tmp_and_preserves_old_on_failure(monkeypatch, tmp_path):
    out = tmp_path / "a.csv"

    class OkFetcher:
        def whole_period(self, period):
            return rows_of(2) if period == "20260930" else []

    monkeypatch.setattr(af, "Fetcher", OkFetcher)
    assert af.main(out=str(out), now=datetime(2026, 11, 28)) == 0
    assert [p.name for p in tmp_path.iterdir()] == ["a.csv"]          # 成功后没有 .tmp 残留

    # 某期翻页失败（整期重试一次仍失败）：不写盘，旧文件逐字节不变，也没有半截文件
    class FlakyFetcher:
        def whole_period(self, period):
            if period == "20260331":
                raise af.FetchFailed(f"{period} 第 1 页取不到（试了 6 次，最后一次：TimeoutError）")
            return rows_of(2)

    monkeypatch.setattr(af, "Fetcher", FlakyFetcher)
    before = out.read_bytes()
    with pytest.raises(af.FetchFailed):
        af.main(out=str(out), now=datetime(2026, 11, 28))
    assert out.read_bytes() == before
    assert [p.name for p in tmp_path.iterdir()] == ["a.csv"]


def test_incremental_output_matches_full_fetch_byte_for_byte(monkeypatch, tmp_path, capsys):
    now = datetime(2026, 11, 28)
    out = tmp_path / "a.csv"
    _wire_real_fetcher(monkeypatch, _two_period_pages())
    assert af.main(out=str(out), now=now) == 0         # 全量：整期翻页写盘
    full_bytes = out.read_bytes()

    session = _wire_real_fetcher(monkeypatch, _two_period_pages())
    capsys.readouterr()
    assert af.main(out=str(out), now=now) == 0         # 全部复用：每期只探第 1 页、整份原子重写
    assert session.requests == [("20251231", 1), ("20260331", 1), ("20260630", 1), ("20260930", 1)]
    assert out.read_bytes() == full_bytes              # CSV 逐字节一致
    assert "  Reused 20260930: 600 rows (unchanged)" in capsys.readouterr().out.splitlines()


def test_reused_bj_codes_and_equal_count_key_loss(tmp_path, monkeypatch):
    out=tmp_path/"data.csv"
    now=datetime(2026,11,28)
    class Stub:
        code="920001"
        def whole_period(self,p):
            return [dict(ROW,SECURITY_CODE=self.code)] if p=="20260930" else []
    monkeypatch.setattr(af,"Fetcher",Stub)
    af.main(out,now)
    assert "920001.BJ" in out.read_text()
    old=out.read_bytes()
    Stub.code="920002"
    with pytest.raises(af.FetchFailed,match="missing=1"):
        af.main(out,now,True)
    assert out.read_bytes()==old
    import json
    review=out.with_suffix(".review.json")
    assert json.loads(review.read_text())["removed"]==["920001"]
    assert review.stat().st_mode & 0o077 == 0
    Stub.code="920001"
    af.main(out,now)
    assert json.loads(review.read_text())["pending"] is False


def test_reviewed_history_is_scoped_and_reversible(monkeypatch, tmp_path):
    import json
    import hashlib
    import gzip
    from scripts.spot_policy import review_items
    from types import SimpleNamespace
    import csv

    file = tmp_path / "fundamentals/data.csv"
    universe = tmp_path / "reference/stock_list.csv"
    universe.parent.mkdir()
    universe.write_text("symbol,ts_code\n" + "".join(
        f"{i:06},{i:06}.SZ\n" for i in range(1, 5001)))
    now = datetime(2026, 12, 25, 3, 15)
    periods = ("20251231", "20260630")
    other = dict(ROW, SECURITY_CODE="830001", SECURITY_NAME_ABBR="fixture")
    class Stub:
        remove = False
        lose_listed = False
        duplicate = False
        def whole_period(self, period):
            rows = [] if self.lose_listed else [dict(ROW, BPS=15 if self.remove else 12)]
            if period in periods and not self.remove:
                rows.append(other)
            if self.duplicate:
                rows += rows
            return rows

    monkeypatch.setattr(af, "Fetcher", Stub)
    af.main(file, now)
    old = file.read_bytes()
    digest = hashlib.sha256(old).hexdigest()
    Stub.remove = True
    report = file.with_suffix(".review.json")
    with pytest.raises(af.FetchFailed, match="missing=2"):
        af.main(file, now)
    assert file.read_bytes() == old
    failure = json.loads(report.read_text())
    assert [p["period"] for p in failure["problems"]] == list(periods)
    checker = SimpleNamespace(Item=lambda *args: args)
    assert all(p in review_items(checker, "demo", [], failure)[0][-1] for p in periods)
    root = af.review_root(file)
    root.mkdir()
    approval = dict(periods={p: {"830001": "fixture"} for p in periods},
                    reviewed_at="2026-12-25", reason="test", snapshot_sha256=digest)
    def approve(data):
        af.record_review(root / "approved.json", data)
    for bad in [dict(approval, snapshot_sha256="unknown"),
                dict(approval, periods={periods[0]: {"830001":"fixture"}}),
                dict(approval, periods={p: {"830001":"wrong"} for p in periods})]:
        approve(bad)
        with pytest.raises(af.FetchFailed):
            af.main(file, now)
        assert file.read_bytes() == old
    approve(approval)
    af.main(file, now)
    assert gzip.decompress((root / "history" / (digest + ".csv.gz")).read_bytes()) == old
    rows = list(csv.DictReader(file.open()))
    assert len(rows) == 6
    assert all(float(r["BPS"]) == (12 if r["SECURITY_CODE"] == "830001" else 15) for r in rows)
    status = json.loads(report.read_text())
    assert status["pending"] is False
    assert review_items(checker, "demo", rows, status) == []
    assert review_items(checker, "demo", rows, {"pending":False})
    af.main(file, now)
    active = file.read_bytes()
    original = universe.read_text()
    for bad in ["symbol,ts_code\n", original + "830001,830001.BJ\n"]:
        universe.write_text(bad)
        with pytest.raises(af.FetchFailed):
            af.main(file, now)
        assert file.read_bytes() == active
    universe.write_text(original)
    Stub.lose_listed = True
    with pytest.raises(af.FetchFailed):
        af.main(file, now)
    Stub.lose_listed = False
    Stub.duplicate = True
    with pytest.raises(af.FetchFailed):
        af.main(file, now)
    assert file.read_bytes() == active
    Stub.duplicate = False
    Stub.remove = False
    af.main(file, now)
    assert all(r["UPSTREAM_STATUS"] == "reported" for r in csv.DictReader(file.open()))
    Stub.remove = True
    with pytest.raises(af.FetchFailed):
        af.main(file, now)  # the old approval does not grant a second withdrawal
