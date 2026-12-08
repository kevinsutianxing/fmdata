"""fetch_margin_detail（stage3 改增量稿）离线单元测试。

全离线：SSE 用假 session、SZSE 用假 akshare、日历用假模块，不发任何网络请求；
自带两道防写 /data/fmdata/store/ 闸门（做法同 tests/test_fetch_cboe_historical.py）。

跑法：
  cd /data/fmdata && \
  MARGIN_DETAIL_SCRIPT=/tmp/gov-align-20261208/stage3/fetch_margin_detail.py \
    python3 -m pytest /tmp/gov-align-20261208/stage3/test_fetch_margin_detail.py -q -p no:cacheprovider
"""
import builtins
import datetime as dt
import importlib.util
import io
import json
import os
import tempfile
import zipfile
from pathlib import Path

import pandas as pd
import pytest
import requests

SCRIPT = Path(os.environ.get("MARGIN_DETAIL_SCRIPT") or "/data/fmdata/store/scripts/fetch_margin_detail.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比

_spec = importlib.util.spec_from_file_location("fetch_margin_detail_stage3", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义，__main__ 保护，惰性加载 akshare，无副作用

PROD_OUTPUT = str(mod.OUTPUT_CSV)           # 脚本默认落点（生产路径），只用于断言
_SANDBOX = tempfile.TemporaryDirectory(prefix="fetch_margin_detail-test-")
mod.OUTPUT_CSV = Path(_SANDBOX.name) / "margin_detail.csv"   # 闸 1：从这一行起模块默认只写临时目录


def _in_prod_store(path) -> bool:
    try:
        return os.path.realpath(os.fsdecode(path)).startswith(PROD_STORE)
    except TypeError:
        return False


@pytest.fixture(autouse=True)
def _no_writes_into_production_store(monkeypatch):
    """闸 2：用例期间往生产 store 里写（含改名 / 覆盖进去）一律报错。"""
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


@pytest.fixture(autouse=True)
def _fast_sleep(monkeypatch):
    monkeypatch.setattr(mod, "_sleep", lambda *_a, **_k: None)


@pytest.fixture(autouse=True)
def _stub_calendar(monkeypatch):
    """默认把日历指到宽工作日假日历；个别用例自己再覆盖。"""
    monkeypatch.setattr(mod, "trade_calendar", _Cal(_iso_days("2026-10-01", "2027-01-31")))


# ---------- 假日历 / 日期工具 ----------

def _iso_days(start_iso, end_iso, holidays=()):
    """[start, end] 内的工作日（ISO 串），去掉 holidays。"""
    d0, d1 = dt.date.fromisoformat(start_iso), dt.date.fromisoformat(end_iso)
    out, cur = [], d0
    while cur <= d1:
        if cur.weekday() < 5 and cur.isoformat() not in holidays:
            out.append(cur.isoformat())
        cur += dt.timedelta(days=1)
    return out


def _yyyymmdd(iso_list):
    return [d.replace("-", "") for d in iso_list]


class _Cal:
    """trade_calendar 的假替身。"""

    def __init__(self, days, ok=True):
        self.days, self.ok = list(days), ok

    def available(self):
        return self.ok and bool(self.days)

    def trading_days(self, market, start=None, end=None):
        if not self.ok or market != "A_SHARE":
            return None
        return [d for d in self.days if (start is None or d >= start) and (end is None or d <= end)]


def _window_days(now_str, days_back):
    """与 window_trade_days 同口径的窗口日期（ISO），用于构造期望值。"""
    now = dt.datetime.fromisoformat(now_str)
    end = now.astimezone(mod.CN_TZ).date() - dt.timedelta(days=1)
    start = end - dt.timedelta(days=days_back - 1)
    return _iso_days(start.isoformat(), end.isoformat())


NOW = "2026-12-09T03:15:00+08:00"           # 03:15 治理班次；昨天=2026-12-08（周二）
D = _yyyymmdd(_window_days(NOW, 7))         # 7 自然日 → 5 个交易日


# ---------- 数据桩 ----------

def _sse_rows(day, n):
    return [
        {
            "信用交易日期": day, "标的证券代码": str(600000 + i), "标的证券简称": f"S{i}",
            "融资余额": 1000 + i, "融资买入额": 10 + i, "融资偿还额": 9 + i,
            "融券余量": 5 + i, "融券卖出量": 1 + i, "融券偿还量": 2 + i, "SOURCE": "SSE",
        }
        for i in range(n)
    ]


def _szse_rows(day, n):
    return [
        {
            "信用交易日期": day, "标的证券代码": f"{i:06d}", "标的证券简称": f"Z{i}",
            "SOURCE": "SZSE", "证券代码": f"{i:06d}", "证券简称": f"Z{i}",
            "融资买入额": 20 + i, "融资余额": 2000 + i, "融券卖出量": 3 + i,
            "融券余量": 7 + i, "融券余额": 8 + i, "融资融券余额": 2008 + i,
        }
        for i in range(n)
    ]


def _make_base(path, days, sse_n=520, szse_n=560, mutate=None):
    """用 write_atomic 本身造一份规范顺序的底表，保证逐字节可比。"""
    frames = []
    for d in days:
        frames.append(pd.DataFrame(_sse_rows(d, sse_n)))
        frames.append(pd.DataFrame(_szse_rows(d, szse_n)))
    df = pd.concat(frames, ignore_index=True).reindex(columns=mod.COLUMNS)
    if mutate is not None:
        df = mutate(df)
    mod.write_atomic(df, Path(path))


def _patch_fetch(monkeypatch, sse_by_day, szse_by_day, fail_days=()):
    calls = []

    def fake_sse(day, session=None, timeout=20):
        calls.append(("SSE", day))
        if day in fail_days:
            raise requests.exceptions.ConnectionError("boom")
        return pd.DataFrame(sse_by_day.get(day, []))

    def fake_szse(day):
        calls.append(("SZSE", day))
        if day in fail_days:
            raise requests.exceptions.ConnectionError("boom")
        return pd.DataFrame(szse_by_day.get(day, []))

    monkeypatch.setattr(mod, "fetch_sse", fake_sse)
    monkeypatch.setattr(mod, "fetch_szse", fake_szse)
    return calls


def _run_main(monkeypatch, tmp_path, base_days, *, now=NOW, days_back=7, force_full=False,
              sse_by_day=None, szse_by_day=None, fail_days=(), mutate=None,
              out_name="margin_detail.csv"):
    out = Path(tmp_path) / out_name
    if base_days:
        _make_base(out, base_days, mutate=mutate)
    monkeypatch.setattr(mod, "DAYS_BACK", days_back)
    calls = _patch_fetch(monkeypatch, sse_by_day or {}, szse_by_day or {}, fail_days)
    argv = ["--now", now] + (["--force-full"] if force_full else []) + ["--out", str(out)]
    rc = mod.main(argv)
    return rc, out, calls


# ---------- 两道闸各自管用 ----------

def test_guard_no_writes_into_production_store(tmp_path):
    # 闸 1：脚本默认落点确实是生产路径（所以必须防），但测试进程里已被改指临时目录
    assert _in_prod_store(PROD_OUTPUT)
    assert not _in_prod_store(mod.OUTPUT_CSV)
    assert _in_prod_store("/home/ubuntu/fmdata/store/fundamentals/margin_detail.csv")  # 经符号链接写的也认得
    assert not _in_prod_store(str(tmp_path / "x.csv"))
    target = PROD_STORE + "fundamentals/margin_detail.csv"
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open(target, "w")
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        Path("/home/ubuntu/fmdata/store/fundamentals/x.csv").write_text("x")   # io.open 那条路
    with pytest.raises(RuntimeError, match="不许改名"):
        os.rename(tmp_path / "a.csv", target)
    with pytest.raises(RuntimeError, match="不许覆盖"):
        os.replace(tmp_path / "a.csv", target)
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        os.open(target, os.O_WRONLY | os.O_TRUNC)
    assert Path(target).exists()   # 生产文件没被碰


# ---------- 交易日窗口 ----------

def test_window_trade_days_uses_calendar_and_ends_yesterday(monkeypatch):
    now = dt.datetime(2026, 12, 9, 3, 15, tzinfo=mod.CN_TZ)
    holidays = {"2026-12-04"}
    monkeypatch.setattr(mod, "trade_calendar", _Cal(_iso_days("2026-11-01", "2026-12-31", holidays)))
    days = mod.window_trade_days(now, 30)
    end = dt.date(2026, 12, 8)
    start = end - dt.timedelta(days=29)
    expected = _yyyymmdd(_iso_days(start.isoformat(), end.isoformat(), holidays))
    assert days == expected
    assert days[-1] == "20261208" and "20261209" not in days   # 截至昨天
    for weekend in ("20261205", "20261206", "20261114", "20261115"):
        assert weekend not in days                              # 周末跳过
    assert "20261204" not in days                               # 假日跳过
    assert len(days) >= 20
    # 日历不可用 → 退回「周一到周五」
    monkeypatch.setattr(mod, "trade_calendar", _Cal([], ok=False))
    fallback = mod.window_trade_days(now, 30)
    assert fallback == _yyyymmdd(_iso_days(start.isoformat(), end.isoformat()))
    assert "20261204" in fallback


# ---------- SSE：翻页取全 + 截断校验 ----------

class _FakeResp:
    def __init__(self, payload):
        self._payload = payload
        self.text = json.dumps(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        pass


class _FakeSseSession:
    def __init__(self, pages):
        self.pages = pages
        self.calls = []

    def get(self, url, params=None, timeout=None, **kw):
        self.calls.append((url, dict(params or {})))
        page = int(params["pageHelp.pageNo"])
        assert page in self.pages, f"unexpected page {page}"
        return _FakeResp(self.pages[page])

    def close(self):
        pass


def _sse_payload_rows(n, start=0):
    return [
        {
            "opDate": "2026-12-07", "stockCode": str(680000 + start + i),
            "securityAbbr": f"S{i}", "rzye": str(1000 + i), "rzmre": "10",
            "rzche": "9", "rqyl": "5", "rqmcl": "1", "rqchl": "2",
        }
        for i in range(n)
    ]


def test_fetch_sse_paginates_all_pages_and_raises_on_truncation():
    date_str = "20261207"
    pages = {
        1: {"result": _sse_payload_rows(2000), "pageHelp": {"total": 2020, "pageCount": 2, "pageNum": 1}},
        2: {"result": _sse_payload_rows(20, start=2000), "pageHelp": {"total": 2020, "pageCount": 2, "pageNum": 2}},
    }
    session = _FakeSseSession(pages)
    df = mod.fetch_sse(date_str, session=session)
    assert len(df) == 2020
    assert df["标的证券代码"].nunique() == 2020                    # 两页拼回 0 重复
    assert list(df.columns) == list(mod.SSE_COLUMNS)
    assert (df["SOURCE"] == "SSE").all()
    assert (df["信用交易日期"] == "20261207").all()                # opDate 规整成 YYYYMMDD
    assert pd.api.types.is_numeric_dtype(df["融资余额"])
    assert len(session.calls) == 2
    first = session.calls[0][1]
    assert first["pageHelp.beginPage"] == "1" and first["pageHelp.endPage"] == "21"
    assert session.calls[1][1]["pageHelp.beginPage"] == "2"
    assert session.calls[1][1]["pageHelp.endPage"] == "22"
    assert first["tabType"] == "mxtype"
    assert first["detailsDate"] == date_str
    # 截断：total=2020 只回 2000 条 → RuntimeError，不静默
    bad = _FakeSseSession({1: {"result": _sse_payload_rows(2000), "pageHelp": {"total": 2020, "pageCount": 1}}})
    with pytest.raises(RuntimeError, match="截断"):
        mod.fetch_sse(date_str, session=bad)
    assert len(bad.calls) == 1
    # 无数据：total=0 → 空表（列齐）
    empty = _FakeSseSession({1: {"result": [], "pageHelp": {"total": 0, "pageCount": 0}}})
    df0 = mod.fetch_sse(date_str, session=empty)
    assert len(df0) == 0 and list(df0.columns) == list(mod.SSE_COLUMNS)


# ---------- SZSE：补日期 / 统一代码，保留旧列 ----------

class _FakeAk:
    def __init__(self, df=None, exc=None):
        self.df, self.exc = df, exc
        self.calls = []

    def stock_margin_detail_szse(self, date=None):
        self.calls.append(date)
        if self.exc is not None:
            raise self.exc
        return self.df


def test_fetch_szse_populates_date_and_unified_code_and_preserves_legacy_cols(monkeypatch):
    date_str = "20261208"
    legacy = pd.DataFrame({
        "证券代码": ["000001", "2", "300750"],
        "证券简称": ["平安银行", "万科A", "中际旭创"],
        "融资买入额": ["100", "200", "300"],
        "融资余额": [1000, 2000, 3000],
        "融券卖出量": [1, 2, 3],
        "融券余量": [10, 20, 30],
        "融券余额": [100, 200, 300],
        "融资融券余额": [1100, 2200, 3300],
    })
    fake = _FakeAk(df=legacy)
    monkeypatch.setattr(mod, "_AK", fake)
    df = mod.fetch_szse(date_str)
    assert fake.calls == [date_str]
    assert len(df) == 3
    assert list(df.columns) == list(mod.SZSE_COLUMNS)
    assert (df["信用交易日期"] == date_str).all()                 # 补填了日期
    assert (df["SOURCE"] == "SZSE").all()
    row = df[df["证券代码"] == "000002"].iloc[0]
    assert row["标的证券代码"] == "000002"                        # zfill(6) 保住前导零
    assert row["标的证券简称"] == "万科A"                          # 标的证券简称 = 证券简称
    assert list(df["融资余额"]) == [1000, 2000, 3000]             # 原有列原值保留
    assert pd.api.types.is_numeric_dtype(df["融资买入额"])        # 字符串数值转成了数值
    assert list(df["融资买入额"]) == [100, 200, 300]
    # 空表 → 空 DataFrame（列齐）
    monkeypatch.setattr(mod, "_AK", _FakeAk(df=pd.DataFrame()))
    empty = mod.fetch_szse(date_str)
    assert len(empty) == 0 and list(empty.columns) == list(mod.SZSE_COLUMNS)
    # 「无当日数据」类解析错误 → 空表
    monkeypatch.setattr(mod, "_AK", _FakeAk(exc=ValueError("Length mismatch")))
    assert len(mod.fetch_szse(date_str)) == 0
    monkeypatch.setattr(mod, "_AK", _FakeAk(exc=zipfile.BadZipFile("not zip")))
    assert len(mod.fetch_szse(date_str)) == 0
    # 网络类错误 → 向上抛，不吞成空表
    monkeypatch.setattr(mod, "_AK", _FakeAk(exc=requests.exceptions.ConnectionError("boom")))
    with pytest.raises(requests.exceptions.ConnectionError):
        mod.fetch_szse(date_str)


# ---------- read_base ----------

def test_read_base_rejects_legacy_csv_with_blank_szse_dates(tmp_path):
    out = tmp_path / "legacy.csv"
    sse = pd.DataFrame(_sse_rows("20261207", 3))
    szse = pd.DataFrame(_szse_rows("20261207", 3)).assign(**{"信用交易日期": ""})   # 旧版深市行日期为空
    pd.concat([sse, szse], ignore_index=True).reindex(columns=mod.COLUMNS).to_csv(out, index=False)
    assert mod.read_base(out) is None   # → 触发整窗重建


def test_read_base_rejects_missing_empty_and_malformed(tmp_path):
    assert mod.read_base(tmp_path / "nope.csv") is None
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    assert mod.read_base(empty) is None
    bad = tmp_path / "bad.csv"
    pd.DataFrame([{"a": 1, "b": 2}]).to_csv(bad, index=False)
    assert mod.read_base(bad) is None
    ok = tmp_path / "ok.csv"
    _make_base(ok, ["20261207"], sse_n=3, szse_n=3)
    base = mod.read_base(ok)
    assert base is not None and len(base) == 6
    sz = base[base["SOURCE"] == "SZSE"]
    assert (sz["标的证券代码"].str.len() == 6).all()   # 前导零没丢
    assert (sz["信用交易日期"] == "20261207").all()
    ss = base[base["SOURCE"] == "SSE"]
    assert ss["证券代码"].isna().all()                  # SSE 行遗留列为空


# ---------- main()：增量 / 不调上游 / 整窗重建 ----------

def test_main_incremental_fetches_only_missing_days(monkeypatch, tmp_path):
    d = D
    assert len(d) == 5
    rc, out, calls = _run_main(
        monkeypatch, tmp_path, d[:4],
        sse_by_day={x: _sse_rows(x, 520) for x in d},
        szse_by_day={x: _szse_rows(x, 560) for x in d},
    )
    assert rc == 0
    assert calls == [("SSE", d[4]), ("SZSE", d[4])]    # 只补缺的第 5 天
    base = mod.read_base(out)
    assert sorted(base["信用交易日期"].unique()) == d
    assert len(base) == 5 * (520 + 560)
    assert (base.loc[base["SOURCE"] == "SZSE", "标的证券代码"].str.startswith("0")).all()


def test_main_no_need_days_rewrites_without_upstream(monkeypatch, tmp_path):
    out = tmp_path / "margin_detail.csv"
    _make_base(out, D)
    before = out.read_bytes()
    os.utime(out, (1_000_000_000, 1_000_000_000))
    rc, out, calls = _run_main(monkeypatch, tmp_path, None, sse_by_day={}, szse_by_day={})
    assert rc == 0
    assert calls == []                                  # 窗口已齐：0 次上游调用
    assert out.read_bytes() == before                   # 内容不变
    assert out.stat().st_mtime != 1_000_000_000         # 仍原子重写（mtime 更新）


def test_main_sunday_rebuilds_whole_window(monkeypatch, tmp_path):
    base_date = dt.datetime.fromisoformat(NOW).date()
    sunday = base_date + dt.timedelta(days=(6 - base_date.weekday()) % 7)
    assert sunday.weekday() == 6
    now = dt.datetime.combine(sunday, dt.time(8, 0), tzinfo=mod.CN_TZ)
    end = sunday - dt.timedelta(days=1)
    start = end - dt.timedelta(days=6)
    days = _yyyymmdd(_iso_days(start.isoformat(), end.isoformat()))
    assert len(days) == 5

    def sentinel(df):
        for col in ("融资余额", "融资买入额", "融资偿还额", "融券余量",
                    "融券卖出量", "融券偿还量", "融券余额", "融资融券余额"):
            df[col] = -999
        return df

    rc, out, calls = _run_main(
        monkeypatch, tmp_path, days, now=now.isoformat(), mutate=sentinel,
        sse_by_day={x: _sse_rows(x, 520) for x in days},
        szse_by_day={x: _szse_rows(x, 560) for x in days},
    )
    assert rc == 0
    assert calls == [p for x in days for p in (("SSE", x), ("SZSE", x))]   # 整窗重取
    assert "-999" not in out.read_text()                                   # 旧行全部丢弃
    assert mod.read_base(out)["信用交易日期"].nunique() == 5


def test_main_force_full_rebuilds_whole_window(monkeypatch, tmp_path):
    def sentinel(df):
        for col in ("融资余额", "融资买入额", "融资偿还额", "融券余量",
                    "融券卖出量", "融券偿还量", "融券余额", "融资融券余额"):
            df[col] = -999
        return df

    rc, out, calls = _run_main(
        monkeypatch, tmp_path, D, force_full=True, mutate=sentinel,
        sse_by_day={x: _sse_rows(x, 520) for x in D},
        szse_by_day={x: _szse_rows(x, 560) for x in D},
    )
    assert rc == 0
    assert calls == [p for x in D for p in (("SSE", x), ("SZSE", x))]      # --force-full 整窗重取
    assert "-999" not in out.read_text()


# ---------- main()：最后一天容忍 / 上游失败保护 / 裁窗 / 修复 ----------

def test_main_last_day_not_published_yet_is_tolerated(monkeypatch, tmp_path):
    d = D
    # 两边都空（03:15 昨日未发）→ 不报错、不并入、保留前几天并重写保 mtime
    out = tmp_path / "margin_detail.csv"
    _make_base(out, d[:4])
    os.utime(out, (1_000_000_000, 1_000_000_000))
    monkeypatch.setattr(mod, "DAYS_BACK", 7)
    calls = _patch_fetch(monkeypatch, {}, {})
    rc = mod.main(["--now", NOW, "--out", str(out)])
    assert rc == 0
    assert calls == [("SSE", d[4]), ("SZSE", d[4])]
    assert sorted(mod.read_base(out)["信用交易日期"].unique()) == d[:4]
    assert out.stat().st_mtime != 1_000_000_000
    # 只出单边 → 同样当未出全、不并入半边数据
    rc2, out2, calls2 = _run_main(
        monkeypatch, tmp_path, d[:4],
        sse_by_day={d[4]: _sse_rows(d[4], 520)}, szse_by_day={},
        out_name="margin_detail2.csv",
    )
    assert rc2 == 0
    assert ("SSE", d[4]) in calls2 and ("SZSE", d[4]) in calls2
    base2 = mod.read_base(out2)
    assert sorted(base2["信用交易日期"].unique()) == d[:4]
    assert not (base2["信用交易日期"] == d[4]).any()


def test_main_upstream_failure_leaves_existing_csv_untouched(monkeypatch, tmp_path):
    d = D
    out = tmp_path / "margin_detail.csv"
    _make_base(out, [d[0], d[1], d[3], d[4]])           # 历史缺日 d[2]
    before = out.read_bytes()
    monkeypatch.setattr(mod, "DAYS_BACK", 7)
    _patch_fetch(
        monkeypatch,
        {x: _sse_rows(x, 520) for x in d},
        {x: _szse_rows(x, 560) for x in d},
        fail_days={d[2]},
    )
    with pytest.raises(requests.exceptions.ConnectionError):
        mod.main(["--now", NOW, "--out", str(out)])
    assert out.read_bytes() == before                    # 旧 CSV 逐字节不变
    assert not list(tmp_path.glob(".*.tmp"))             # 无临时文件残留


def test_main_thin_side_on_missing_day_raises(monkeypatch, tmp_path):
    d = D
    out = tmp_path / "margin_detail.csv"
    _make_base(out, [d[0], d[1], d[3], d[4]])
    before = out.read_bytes()
    monkeypatch.setattr(mod, "DAYS_BACK", 7)
    _patch_fetch(monkeypatch, {d[2]: _sse_rows(d[2], 100)}, {d[2]: _szse_rows(d[2], 560)})
    with pytest.raises(RuntimeError, match="两融数据不全"):
        mod.main(["--now", NOW, "--out", str(out)])
    assert out.read_bytes() == before
    assert not list(tmp_path.glob(".*.tmp"))


def test_main_trims_old_days_outside_30d_window(monkeypatch, tmp_path):
    out = tmp_path / "margin_detail.csv"
    _make_base(out, D)
    old = pd.concat(
        [pd.DataFrame(_sse_rows("20261001", 60)), pd.DataFrame(_szse_rows("20261001", 70))],
        ignore_index=True,
    ).reindex(columns=mod.COLUMNS)
    combined = pd.concat([mod.read_base(out), old], ignore_index=True)
    mod.write_atomic(combined, out)                      # 底表混入超过 30 自然日的旧行
    expected = tmp_path / "expected.csv"
    _make_base(expected, D)                              # 期望：只剩窗口内 5 天
    rc, out, calls = _run_main(monkeypatch, tmp_path, None, sse_by_day={}, szse_by_day={})
    assert rc == 0
    assert calls == []                                   # 窗口内齐全，不调上游
    assert out.read_bytes() == expected.read_bytes()     # 旧行被裁掉


def test_main_repairs_thin_day_in_base(monkeypatch, tmp_path):
    d = D

    def thin_day(df):
        mask = (df["信用交易日期"] == d[2]) & (df["SOURCE"] == "SSE")
        drop = df.index[mask][100:]                      # 该天 SSE 只留 100 行（< 50% 中位数）
        return df.drop(index=drop).reset_index(drop=True)

    rc, out, calls = _run_main(
        monkeypatch, tmp_path, d, mutate=thin_day,
        sse_by_day={x: _sse_rows(x, 520) for x in d},
        szse_by_day={x: _szse_rows(x, 560) for x in d},
    )
    assert rc == 0
    assert calls == [("SSE", d[2]), ("SZSE", d[2])]      # 识别出缺损日并重拉
    base = mod.read_base(out)
    day3 = base[base["信用交易日期"] == d[2]]
    assert (day3["SOURCE"] == "SSE").sum() == 520        # 已替换为完整数据
    assert len(base) == 5 * (520 + 560)                  # 没有追加重复


def test_main_rebuild_with_no_data_errors_and_writes_nothing(monkeypatch, tmp_path):
    monkeypatch.setattr(mod, "DAYS_BACK", 1)
    calls = _patch_fetch(monkeypatch, {}, {})
    out = tmp_path / "margin_detail.csv"
    with pytest.raises(RuntimeError, match="整窗重建"):
        mod.main(["--now", NOW, "--out", str(out)])
    assert not out.exists()                              # 绝不写空 CSV
    assert calls == [("SSE", D[-1]), ("SZSE", D[-1])]
    assert not list(tmp_path.glob(".*.tmp"))


# ---------- write_atomic ----------

def test_write_atomic_dedupes_sorts_and_keeps_column_order(tmp_path):
    out = tmp_path / "m.csv"
    rows = _sse_rows("20261208", 2) + _sse_rows("20261207", 1) + _szse_rows("20261207", 1)
    dup = dict(_sse_rows("20261207", 1)[0])
    dup["融资余额"] = 777
    rows.append(dup)
    df = pd.DataFrame(rows).reindex(columns=mod.COLUMNS)
    mod.write_atomic(df, out)
    base = mod.read_base(out)
    assert list(base.columns) == list(mod.COLUMNS)
    assert list(base["信用交易日期"].unique()) == ["20261207", "20261208"]
    assert list(base["SOURCE"]) == ["SSE", "SZSE", "SSE", "SSE"]   # 排序正确
    d07 = base[base["信用交易日期"] == "20261207"]
    assert len(d07) == 2
    assert 777 in set(d07["融资余额"])                               # 同键保留最后一条
