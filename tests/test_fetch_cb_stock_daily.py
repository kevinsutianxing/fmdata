"""fetch_cb_stock_daily 离线单元测试（2026-12-08 改增量时立）。

覆盖：read_base（表能不能用）、decide（增量还是整表重建：周日 / 日历不可用 / 落后太多 / 表尾缺行或行数偏少 /
      日期倒挂）、fetch_days / fetch_codes（按交易日取全市场再筛、按代码补历史、调用出错往上抛）、
      build_incremental（补新交易日、新正股补历史、上游没出全的那天不并入、没新数不动行、和整表重建逐行相同）、
      main（--out 不动 store、没新数也重写且逐字节相同、--force-full 走整表重建、默认路径写 store 并登记）。
全离线：TushareFetcher 和 build_cb_panel 的那几个函数都换成 FakeWorld，不发网络请求。

🔴 这个文件碰不到生产数据，靠下面两道闸（2026-12-08 立：当天一版测试把生产汇总表覆盖成了 42 行假数据）：
  1. 脚本一加载完，就把它的 STORE_DIR 换成临时目录——后面的用例不管先写什么，写的都是临时目录；
  2. 每个用例期间，往 /data/fmdata/store 下写文件的调用（open / os.open / rename / replace）一律报错。
"""
import builtins
import datetime as dt
import importlib.util
import io
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(os.environ.get("CB_STOCK_SCRIPT") or "/data/fmdata/scripts/fetch_cb_stock_daily.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比

_spec = importlib.util.spec_from_file_location("fetch_cb_stock_daily", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义，__main__ 保护，无副作用

_SANDBOX = tempfile.TemporaryDirectory(prefix="fetch_cb_stock_daily-test-")
mod.STORE_DIR = Path(_SANDBOX.name)                          # 闸 1：从这一行起只能写临时目录


def _in_prod_store(path) -> bool:
    try:
        return os.path.realpath(os.fsdecode(path)).startswith(PROD_STORE)
    except TypeError:                                        # 文件描述符之类：不是路径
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


UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 8, 11, 15, tzinfo=UTC)           # 周二 19:15 北京时间
SUNDAY = dt.datetime(2026, 12, 13, 3, 15, tzinfo=UTC)        # 周日 11:15 北京时间
# 假日历：2026-05-04 起的所有工作日都开市（没有节假日）
CAL_DAYS = [d.date().isoformat() for d in pd.bdate_range("2026-05-04", "2026-12-31")]
RAW_COLS = ["ts_code", "trade_date", "close", "pct_chg"]


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    """默认把日历指到不存在的路径；用到日历的用例自己再打开。"""
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))


def _calendar_on(tmp_path, monkeypatch):
    path = tmp_path / "calendar.csv"
    lines = ["market,date,early_close", "HK,2026-01-05,0", "US,2026-01-05,0"]
    lines += [f"A_SHARE,{d},0" for d in CAL_DAYS]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(path))


class FakeWorld:
    """假上游 + 假 build_cb_panel：cb_basic 一张表，加上每个交易日的全市场日线。"""

    def __init__(self, bonds, panel):
        self.bonds = pd.DataFrame(bonds)        # code, stock_code, stk_code, list_date, delist_date
        self.panel = panel                      # {"YYYYMMDD": [原始行]}
        self.calls = []                         # [(接口名, 参数)]
        self.fail = set()                       # 哪个 trade_date / ts_code 的调用抛错

    # TushareFetcher
    def _call(self, api_name, cache_key=None, **kw):
        self.calls.append((api_name, dict(kw)))
        if api_name == "cb_basic":
            return self.bonds.copy()
        if api_name == "trade_cal":
            days = sorted(d for d in self.panel if kw["start_date"] <= d <= kw["end_date"])
            return pd.DataFrame({"cal_date": days, "is_open": [1] * len(days)})
        assert api_name == "daily", api_name
        if "trade_date" in kw:
            key = kw["trade_date"]
            rows = list(self.panel.get(key, []))
        else:
            key = kw["ts_code"]
            rows = [r for d in sorted(self.panel) for r in self.panel[d]
                    if r["ts_code"] == key and kw["start_date"] <= d <= kw["end_date"]]
        if key in self.fail:
            raise RuntimeError(f"boom {key}")
        return pd.DataFrame(rows, columns=RAW_COLS) if rows else pd.DataFrame(columns=RAW_COLS)

    # build_cb_panel 的三个函数 + fetch_stock_panel（照 2026-12-08 以前的做法：每个交易日取一次全市场再筛）
    def fetch_cb_basic(self, fetcher):
        return fetcher._call("cb_basic", None)

    def window_bonds(self, basic, start, end):
        s, e = int(start), int(end)
        mask = (basic["list_date"] <= e) & (basic["delist_date"].isna() | (basic["delist_date"] >= s))
        return basic.loc[mask].drop_duplicates("code")

    def _trade_days(self, fetcher, start, end):
        return sorted(d for d in self.panel if start <= d <= end)

    def fetch_stock_panel(self, fetcher, codes, days):
        wanted = {c.zfill(6) for c in codes}
        rows = []
        for day in days:
            df = fetcher._call("daily", None, trade_date=day)
            df = df[df["ts_code"].str[:6].isin(wanted)].copy()
            df["stock_code"] = df["ts_code"].str[:6]
            df["date"] = pd.to_datetime(df["trade_date"].astype(str), format="%Y%m%d")
            rows.append(df[["stock_code", "date", "close", "pct_chg"]].rename(
                columns={"close": "stock_close", "pct_chg": "stock_pct_chg"}))
        return pd.concat(rows, ignore_index=True)


def _ymd(day: str) -> str:
    return day.replace("-", "")


def _world(n_stocks=10, start="2026-05-04", end="2026-12-08", extra_bonds=()):
    """10 只股票在窗口内每个工作日都交易；前 5 只一直是转债正股，extra_bonds 里再放新发的。"""
    stocks = [f"{i:06d}" for i in range(1, n_stocks + 1)]
    days = [_ymd(d) for d in CAL_DAYS if start <= d <= end]
    panel = {d: [{"ts_code": f"{s}.SZ", "trade_date": d, "close": 10.0 + i + 0.01 * int(d[-2:]),
                  "pct_chg": round(0.1 * ((i + int(d[-2:])) % 7 - 3), 2)}
                 for i, s in enumerate(stocks)] for d in days}
    bonds = [{"code": f"1{i:05d}", "stock_code": s, "stk_code": f"{s}.SZ",
              "list_date": 20220104, "delist_date": None} for i, s in enumerate(stocks[:5])]
    bonds += list(extra_bonds)
    return FakeWorld(bonds, panel)


def _base(world, through="2026-12-04", drop_days=(), thin=None):
    """现成的表：一直是正股的那 5 只，截至 through 的行（和整表重建的结果逐列相同）。"""
    codes = set(world.bonds.loc[world.bonds["list_date"] == 20220104, "stock_code"])
    frame = mod._finish(world.fetch_stock_panel(world, codes, sorted(world.panel)))
    frame = frame[frame["date"] <= pd.Timestamp(through)]
    for day in drop_days:
        frame = frame[frame["date"] != pd.Timestamp(day)]
    if thin:
        day, keep = thin
        part = frame[frame["date"] == pd.Timestamp(day)]
        frame = pd.concat([frame[frame["date"] != pd.Timestamp(day)], part.head(keep)], ignore_index=True)
    return frame.reset_index(drop=True)


def _same(left, right):
    """两份结果逐行逐列相同（行号不算：整表重建的结果本来就不重排行号）。"""
    pd.testing.assert_frame_equal(left.reset_index(drop=True), right.reset_index(drop=True))


def _wire(monkeypatch, world):
    """接上假上游；假世界的窗口从 2026-05-04 起（--start 的默认值跟着改）。"""
    monkeypatch.setattr(mod, "TushareFetcher", lambda: world)
    monkeypatch.setattr(mod, "_builder", lambda: world)
    monkeypatch.setattr(mod, "WINDOW_START", "2026-05-04")


# ── 两道闸 ──────────────────────────────────────────────────────────────────

def test_guard_store_dir_is_sandboxed():
    assert str(mod.STORE_DIR).startswith(tempfile.gettempdir())
    assert not _in_prod_store(mod.STORE_DIR)


def test_guard_writing_into_production_store_is_blocked():
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open(PROD_STORE + "market/_never_written.csv", "w")
    with pytest.raises(RuntimeError, match="不许覆盖生产 store"):
        os.replace("/tmp/x", PROD_STORE + "market/_never_written.csv")
    assert not os.path.exists(PROD_STORE + "market/_never_written.csv")


# ── read_base ───────────────────────────────────────────────────────────────

def test_read_base_missing_file_returns_none(tmp_path):
    assert mod.read_base(tmp_path / "nope.csv") is None


def test_read_base_rejects_unusable_tables(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("stock_code,date,stock_close,stock_pct_chg\n", encoding="utf-8")
    assert mod.read_base(path) is None                                   # 没行
    path.write_text("stock_code,date,stock_close\n000001,2022-01-04,1\n", encoding="utf-8")
    assert mod.read_base(path) is None                                   # 缺列
    path.write_text("stock_code,date,stock_close,stock_pct_chg\n000001,not-a-date,1,0\n", encoding="utf-8")
    assert mod.read_base(path) is None                                   # 坏日期
    path.write_text("stock_code,date,stock_close,stock_pct_chg\n000001,2026-01-05,1,0\n", encoding="utf-8")
    assert mod.read_base(path) is None                                   # 起点太晚：不是完整的表


def test_read_base_keeps_leading_zeros_and_round_trips_floats(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("stock_code,date,stock_close,stock_pct_chg,source,source_is_pit\n"
                    "000001,2022-01-04,12.34,0.11999999999999999,tushare_daily,True\n", encoding="utf-8")
    base = mod.read_base(path)
    assert base is not None
    assert base.loc[0, "stock_code"] == "000001"
    assert base.loc[0, "date"] == pd.Timestamp("2022-01-04")
    assert base.loc[0, "stock_pct_chg"] == 0.12                          # 和 tushare 给的是同一个 double


# ── decide ──────────────────────────────────────────────────────────────────

def test_decide_without_base_needs_full_rebuild():
    assert mod.decide(None, "20261208", now=NOW) == (None, "表不能用（不存在、没行或格式不对）")


def test_decide_lists_trading_days_after_table_end(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    lag, reason = mod.decide(_base(world, through="2026-12-04"), "20261208", now=NOW)
    assert (lag, reason) == (["2026-12-07", "2026-12-08"], None)
    assert mod.decide(_base(world, through="2026-12-08"), "2026-12-08", now=NOW) == ([], None)


def test_decide_needs_full_on_sunday(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    assert mod.decide(_base(world), "20261213", now=SUNDAY) == (None, "周日整表重建")
    assert mod.decide(_base(world), "20261212", now=NOW)[1] is None      # 周六：照常增量


def test_decide_needs_full_without_calendar():
    world = _world()
    assert mod.decide(_base(world), "20261208", now=NOW) == (None, "交易日历不可用")


def test_decide_needs_full_when_table_is_far_behind(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world(start="2026-09-01")
    lag, reason = mod.decide(_base(world, through="2026-09-30"), "2026-12-08", now=NOW)
    assert lag is None and reason.startswith("落后 ")
    assert "超过 30" in reason


def test_decide_needs_full_on_gap_or_thin_day(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    lag, reason = mod.decide(_base(world, drop_days=["2026-12-03"]), "20261208", now=NOW)
    assert lag is None and "2026-12-03 只有 0 行" in reason
    lag, reason = mod.decide(_base(world, thin=("2026-12-02", 2)), "20261208", now=NOW)
    assert lag is None and "2026-12-02 只有 2 行" in reason
    # 表尾 120 天以前的缺口这一班不管（周日那班整表重建）
    old = _world(start="2026-05-04")
    assert mod.decide(_base(old, drop_days=["2026-07-01"]), "20261208", now=NOW)[1] is None


def test_decide_needs_full_when_table_is_ahead_of_end(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    assert mod.decide(_base(world, through="2026-12-08"), "20261204", now=NOW) == (None, "表尾日期晚于截止日")


# ── fetch_days / fetch_codes ────────────────────────────────────────────────

def test_fetch_days_keeps_only_wanted_codes(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    got = mod.fetch_days(world, {"000001", "000002"}, ["2026-12-07", "2026-12-08"])
    assert list(got.columns) == mod.COLUMNS
    assert got.groupby("stock_code").size().to_dict() == {"000001": 2, "000002": 2}
    assert str(got["date"].dtype).startswith("datetime64")
    assert got["stock_close"].notna().all() and got["stock_pct_chg"].notna().all()
    assert world.calls == [("daily", {"trade_date": "20261207"}), ("daily", {"trade_date": "20261208"})]


def test_fetch_days_skips_empty_day_and_raises_on_error():
    world = _world(end="2026-12-07")                                     # 12-08 上游没有数
    assert len(mod.fetch_days(world, {"000001"}, ["2026-12-07", "2026-12-08"])) == 1
    world.fail.add("20261207")
    with pytest.raises(RuntimeError, match="boom 20261207"):
        mod.fetch_days(world, {"000001"}, ["2026-12-07"])


def test_fetch_codes_backfills_whole_window_by_ts_code():
    new_bond = {"code": "900001", "stock_code": "000007", "stk_code": "000007.SZ",
                "list_date": 20261207, "delist_date": None}
    world = _world(extra_bonds=[new_bond], start="2026-11-02")
    bonds = world.window_bonds(world.fetch_cb_basic(world), "20220101", "20261208")
    world.calls.clear()
    got = mod.fetch_codes(world, bonds, ["000007"], "2022-01-01", "2026-12-08")
    assert set(got["stock_code"]) == {"000007"} and len(got) == len(world.panel)
    assert world.calls == [("daily", {"ts_code": "000007.SZ", "start_date": "20220101", "end_date": "20261208"})]
    world.fail.add("000007.SZ")
    with pytest.raises(RuntimeError, match="boom 000007"):
        mod.fetch_codes(world, bonds, ["000007"], "2022-01-01", "2026-12-08")


# ── build_incremental ───────────────────────────────────────────────────────

def test_incremental_appends_new_days_and_matches_full_rebuild(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    _wire(monkeypatch, world)
    base = _base(world, through="2026-12-04")
    world.calls.clear()
    got = mod.build_incremental("2022-01-01", "2026-12-08", base, ["2026-12-07", "2026-12-08"])
    _same(got, mod.build("2022-01-01", "2026-12-08"))
    daily = [kw for api, kw in world.calls if api == "daily"]
    assert [kw["trade_date"] for kw in daily[:2]] == ["20261207", "20261208"]    # 表里已有的日子不再取
    assert len(daily) == 2 + len(world.panel)                                     # 后面那一段是对照用的整表重建


def test_incremental_backfills_new_underlying_stock(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    new_bond = {"code": "900001", "stock_code": "000007", "stk_code": "000007.SZ",
                "list_date": 20261207, "delist_date": None}
    world = _world(extra_bonds=[new_bond])
    _wire(monkeypatch, world)
    base = _base(world, through="2026-12-04")             # 那时 000007 还不是正股，表里没有它
    assert "000007" not in set(base["stock_code"])
    got = mod.build_incremental("2022-01-01", "2026-12-08", base, ["2026-12-07", "2026-12-08"])
    _same(got, mod.build("2022-01-01", "2026-12-08"))
    assert "000007" in set(got[got["date"] == pd.Timestamp("2026-05-04")]["stock_code"])   # 历史补到了窗口头


def test_incremental_leaves_out_day_upstream_has_not_fully_published(tmp_path, monkeypatch, capsys):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    world.panel["20261208"] = world.panel["20261208"][:1]           # 10 只里只出了 1 只
    _wire(monkeypatch, world)
    got = mod.build_incremental("2022-01-01", "2026-12-08", _base(world, through="2026-12-04"),
                                ["2026-12-07", "2026-12-08"])
    assert got["date"].max() == pd.Timestamp("2026-12-07")
    assert "2026-12-08 只取到 1 行" in capsys.readouterr().out


def test_incremental_with_nothing_new_keeps_every_row(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    _wire(monkeypatch, world)
    base = _base(world, through="2026-12-08")
    world.calls.clear()
    got = mod.build_incremental("2022-01-01", "2026-12-08", base, [])
    _same(got, mod._finish(base.copy()))
    assert [api for api, _ in world.calls] == ["cb_basic"]


def test_incremental_new_underlying_without_any_bars_changes_nothing(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    new_bond = {"code": "900002", "stock_code": "000099", "stk_code": "000099.SZ",
                "list_date": 20261207, "delist_date": None}
    world = _world(extra_bonds=[new_bond], end="2026-12-04")
    _wire(monkeypatch, world)
    base = _base(world, through="2026-12-04")
    got = mod.build_incremental("2022-01-01", "2026-12-04", base, [])
    _same(got, mod._finish(base.copy()))                    # 列的类型也没被空表带偏
    assert str(got["date"].dtype).startswith("datetime64") and got["stock_pct_chg"].dtype.kind == "f"


def test_incremental_ignores_bond_with_blank_underlying_code(tmp_path, monkeypatch):
    """真数据里有：cb_basic 的 stk_code 是空的，window_bonds 把它变成 "000nan"。"""
    _calendar_on(tmp_path, monkeypatch)
    blank = {"code": "900003", "stock_code": "000nan", "stk_code": None,
             "list_date": 20251216, "delist_date": None}
    world = _world(extra_bonds=[blank], end="2026-12-04")
    _wire(monkeypatch, world)
    base = _base(world, through="2026-12-04")
    world.calls.clear()
    got = mod.build_incremental("2022-01-01", "2026-12-04", base, [])
    _same(got, mod._finish(base.copy()))
    assert [api for api, _ in world.calls] == ["cb_basic"]          # "000nan" 不是代码，不去问上游


# ── main ────────────────────────────────────────────────────────────────────

def _run_main(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["fetch_cb_stock_daily.py", *argv])
    return mod.main()


def test_main_writes_to_given_path_and_leaves_store_alone(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    _wire(monkeypatch, world)
    monkeypatch.setattr(mod, "register_dataset",
                        lambda *a, **k: pytest.fail("给了 --out 就不该登记数据集"))
    out = tmp_path / "x" / "stock_daily_for_cb.csv"
    base = _base(world, through="2026-12-04")
    out.parent.mkdir()
    base.to_csv(out, index=False)
    assert _run_main(monkeypatch, "--out", str(out), "--now", NOW.isoformat()) == 0
    got = pd.read_csv(out, dtype={"stock_code": str})
    assert len(got) == len(base) + 2 * 5
    assert not (mod.STORE_DIR / "market").exists()


def test_main_rewrites_identical_file_when_nothing_is_new(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world(end="2026-12-07")                          # 12-08 上游还没有数
    _wire(monkeypatch, world)
    out = tmp_path / "stock_daily_for_cb.csv"
    _base(world, through="2026-12-07").to_csv(out, index=False)
    before, old_mtime = out.read_bytes(), out.stat().st_mtime - 3600
    os.utime(out, (old_mtime, old_mtime))
    assert _run_main(monkeypatch, "--out", str(out), "--now", NOW.isoformat()) == 0
    assert out.read_bytes() == before                         # 逐字节相同
    assert out.stat().st_mtime > old_mtime                    # 修改时间刷新了
    assert not out.with_suffix(".csv.tmp").exists()


def test_main_force_full_takes_the_old_path(tmp_path, monkeypatch, capsys):
    _calendar_on(tmp_path, monkeypatch)
    world = _world()
    _wire(monkeypatch, world)
    out = tmp_path / "stock_daily_for_cb.csv"
    out.write_text("garbage\n", encoding="utf-8")
    assert _run_main(monkeypatch, "--force-full", "--out", str(out), "--now", NOW.isoformat()) == 0
    assert len([1 for api, _ in world.calls if api == "daily"]) == len(world.panel)   # 每个交易日各取一次
    assert "mode=整表重建" in capsys.readouterr().out
    assert len(pd.read_csv(out)) == 5 * len(world.panel)


def test_main_default_path_writes_into_store_and_registers(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    world = _world(end="2026-12-07")
    _wire(monkeypatch, world)
    registered = []
    monkeypatch.setattr(mod, "scan_csv", lambda *a, **k: {"rows": 1})
    monkeypatch.setattr(mod, "register_dataset", lambda name, meta: registered.append((name, meta)))
    assert _run_main(monkeypatch, "--force-full", "--now", NOW.isoformat()) == 0
    written = mod.STORE_DIR / "market" / "stock_daily_for_cb.csv"
    assert written.exists() and len(pd.read_csv(written)) == 5 * len(world.panel)
    assert registered and registered[0][0] == "stock_daily_for_cb"
    assert registered[0][1]["file"] == "market/stock_daily_for_cb.csv"
