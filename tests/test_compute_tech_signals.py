"""compute_tech_signals 离线单元测试（2026-12-08 改「日线按交易日取 + 缓存只补缺的日子 + 已到最近收盘日不调上游」时立）。

覆盖：window_days（最近 N 个交易日；读不到日历退回工作日）、up_to_date（表里已到最近一个已收盘的交易日）、
      fetch_days（按交易日取全市场、只留名单里的；触到单次上限 / 往前的某一天没出全 / 调用出错 → 抛错；
      最后一天没出、没出全都不算错）、drop_unfinished_last_day、thin_days、
      load_cache（读不了、列不对、名单多了股票、窗口中间缺日子 → 不用）、
      collect_bars（没缓存整窗重取；缓存齐全不调上游；只补缺的交易日；--refresh；缓存里有天没到齐就作废重取；
      重取回来还没到齐就抛错；窗口外的旧日子不留）、split_by_stock、
      main（已最新 → 不调上游、原样重写；落后 → 重算并把日线存进缓存；第二天只取一天；周日整窗重取；
      --force；--out 不碰 store；最新一天没到齐就不算、不进缓存）、
      最近 WINDOW_DAYS 根算出的指标和「全部历史」逐列相同。
全离线：tushare 的 pro_api 换成假的，不发网络请求。

🔴 这个文件碰不到生产数据，靠下面两道闸（2026-12-08 立：当天一版测试把生产汇总表覆盖成了 42 行假数据）：
  1. 脚本一加载完，就把它的 STORE 换成临时目录——后面的用例不管先写什么，写的都是临时目录；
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

import numpy as np
import pandas as pd
import pytest

SCRIPT = Path(os.environ.get("TECH_SIGNALS_SCRIPT") or "/data/fmdata/scripts/compute_tech_signals.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比

_spec = importlib.util.spec_from_file_location("compute_tech_signals", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义，__main__ 保护，无副作用

_SANDBOX = tempfile.TemporaryDirectory(prefix="compute_tech_signals-test-")
mod.STORE = _SANDBOX.name                                     # 闸 1：从这一行起只能写临时目录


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
    monkeypatch.setattr(mod, "MIN_MARKET_ROWS", 6)            # 假市场一天只有 10 行；真市场是 5,4xx～5,5xx 行


CN = dt.timezone(dt.timedelta(hours=8))
TUE_EVENING = dt.datetime(2026, 12, 8, 19, 15, tzinfo=CN)      # 周二收盘后：今天的日线已出
WED_DAWN = dt.datetime(2026, 12, 9, 3, 15, tzinfo=CN)          # 周三凌晨：最近收盘日还是 12-08
WED_EVENING = dt.datetime(2026, 12, 9, 19, 15, tzinfo=CN)      # 周三收盘后：该到 12-09
SUNDAY = dt.datetime(2026, 12, 13, 10, 15, tzinfo=CN)          # 周日：整窗重取
END, NEXT = "20261208", "20261209"
# 假日历 = 假行情的日子：2020-01-02 起的工作日
DAYS = [d.date().isoformat() for d in pd.bdate_range("2020-01-02", "2026-12-09")]
DAYS_YMD = [d.replace("-", "") for d in DAYS]
CODES = [f"{i:06d}.SZ" for i in range(1, 21)]                # 全市场 20 只
LISTED = CODES[:8]                                            # tech_indicators 名单 8 只（另 12 只不在名单里）
FIELDS = "ts_code,trade_date,open,high,low,close,vol,amount".split(",")


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    """默认把日历指到不存在的路径；用到日历的用例自己再打开。"""
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))


def _calendar_on(tmp_path, monkeypatch):
    path = tmp_path / "calendar.csv"
    lines = ["market,date,early_close", "HK,2026-01-05,0", "US,2026-01-05,0"]
    lines += [f"A_SHARE,{d},0" for d in DAYS]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(path))


def _market(seed=7):
    """10 只股票、DAYS 里每个交易日的行情（随机游走，可复现）。"""
    rng = np.random.default_rng(seed)
    rows = []
    for code in CODES:
        n = len(DAYS)
        close = 10 * np.exp(np.cumsum(rng.normal(0, 0.02, n)))
        open_ = close * (1 + rng.normal(0, 0.005, n))
        high = np.maximum(open_, close) * (1 + np.abs(rng.normal(0, 0.005, n)))
        low = np.minimum(open_, close) * (1 - np.abs(rng.normal(0, 0.005, n)))
        rows.append(pd.DataFrame({"ts_code": code, "trade_date": DAYS, "open": open_, "high": high, "low": low,
                                  "close": close, "vol": 1000.0, "amount": 1e6}))
    return pd.concat(rows, ignore_index=True)


class FakePro:
    """假的 tushare pro_api：只认 daily(trade_date=…, fields=…) 和 daily(ts_code=…, …)。"""

    def __init__(self, panel):
        panel = panel.assign(trade_date=panel["trade_date"].str.replace("-", ""))   # 和 tushare 一样是 YYYYMMDD
        self.by_day = {day: part for day, part in panel.groupby("trade_date")}
        self.by_code = {code: part.sort_values("trade_date").reset_index(drop=True)
                        for code, part in panel.groupby("ts_code")}
        self.calls = []
        self.fail = set()

    def daily(self, **kw):
        self.calls.append(kw)
        key = kw.get("trade_date") or kw.get("ts_code")
        if key in self.fail:
            raise RuntimeError(f"boom {key}")
        part = self.by_day.get(key) if "trade_date" in kw else self.by_code.get(key)
        if part is None:
            return pd.DataFrame(columns=FIELDS)
        return part[kw.get("fields", ",".join(FIELDS)).split(",")].reset_index(drop=True)

    def fetched_days(self):
        return [c["trade_date"] for c in self.calls]


def _window(end=END):
    return mod.window_days(dt.date(int(end[:4]), int(end[4:6]), int(end[6:8])))


def _collect(tmp_path, pro, codes=LISTED, days=None, refresh=False):
    """像 main 那样取一遍；缓存在临时目录里。"""
    return mod.collect_bars(pro, codes, days or _window(), str(tmp_path / "bars.parquet"), refresh=refresh)


def _store_list(*codes):
    """在（临时）store 里放 tech_indicators.csv。"""
    folder = Path(mod.STORE) / "market"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "tech_indicators.csv").write_text(
        "ts_code,name\n" + "\n".join(f"{c},股票{c[:6]}" for c in (codes or LISTED)) + "\n", encoding="utf-8")


def _run_main(monkeypatch, tmp_path, pro, *argv):
    """main() 的公共布置：假上游、缓存指到临时目录（绝不碰生产缓存）。"""
    monkeypatch.setenv("TUSHARE_TOKEN", "dummy-test-token")   # SZ3-108：令牌走环境变量，绝不读真实 .env
    monkeypatch.setattr(mod.ts, "pro_api", lambda token: pro if pro else pytest.fail("不该调上游"))
    monkeypatch.setattr(sys, "argv", ["compute_tech_signals.py", "--cache", str(tmp_path / "bars.parquet"), *argv])
    return mod.main()


def _table(path: Path, latest: str) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"ts_code,trade_date,rsi_6\n000001.SZ,{latest},55.5\n", encoding="utf-8")
    return path.read_bytes()


# ── 两道闸 ──────────────────────────────────────────────────────────────────

def test_guard_store_is_sandboxed_and_cache_is_outside_store():
    assert str(mod.STORE).startswith(tempfile.gettempdir())
    assert not _in_prod_store(mod.STORE)
    assert not _in_prod_store(mod.CACHE)                     # 治理会扫 store 里的散落文件，缓存在 store 外


def test_guard_writing_into_production_store_is_blocked():
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open(PROD_STORE + "market/_never_written.csv", "w")
    with pytest.raises(RuntimeError, match="不许覆盖生产 store"):
        os.replace("/tmp/x", PROD_STORE + "market/_never_written.csv")
    assert not os.path.exists(PROD_STORE + "market/_never_written.csv")


# ── window_days / up_to_date ────────────────────────────────────────────────

def test_window_days_takes_last_n_trading_days(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    assert mod.window_days(dt.date(2026, 12, 8), 5) == DAYS_YMD[-6:-1]
    assert _window() == DAYS_YMD[-mod.WINDOW_DAYS - 1:-1] and len(_window()) > 400
    assert mod.window_days(dt.date(2020, 1, 10), 10 ** 6) == DAYS_YMD[:7]     # 没有那么多就全给


def test_window_days_falls_back_to_weekdays_without_calendar():
    assert mod.window_days(dt.date(2026, 12, 8), 5) == DAYS_YMD[-6:-1]        # 退回工作日
    assert mod.window_days(dt.date(2026, 12, 13), 3) == ["20261209", "20261210", "20261211"]   # 截止日是周日


def test_up_to_date_compares_with_last_closed_session(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    path = tmp_path / "tech_signals.csv"
    assert mod.up_to_date(str(path), TUE_EVENING) is False                   # 表不存在
    _table(path, "20261207")
    assert mod.up_to_date(str(path), TUE_EVENING) is False                   # 周二晚上：该到 12-08
    _table(path, END)
    assert mod.up_to_date(str(path), TUE_EVENING) is True
    assert mod.up_to_date(str(path), WED_DAWN) is True                       # 周三凌晨：最近收盘日还是 12-08
    assert mod.up_to_date(str(path), WED_EVENING) is False                   # 周三晚上：该到 12-09
    path.write_text("ts_code,trade_date,rsi_6\n", encoding="utf-8")
    assert mod.up_to_date(str(path), WED_DAWN) is False                      # 只有表头
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "nope.csv"))
    _table(path, END)
    assert mod.up_to_date(str(path), WED_DAWN) is False                      # 日历读不到：照常算


# ── fetch_days / drop_unfinished_last_day / thin_days ───────────────────────

def test_fetch_days_keeps_listed_stocks_and_split_sorts_each_stock():
    pro = FakePro(_market())
    table = mod.fetch_days(pro, LISTED, DAYS_YMD[-4:])
    assert list(table.columns) == FIELDS and set(table["ts_code"]) == set(LISTED)   # 不在名单里的不进来
    assert len(table) == 4 * len(LISTED)
    assert pro.fetched_days() == DAYS_YMD[-4:] and pro.calls[0]["fields"] == mod.FIELDS
    frames = mod.split_by_stock(table)
    assert set(frames) == set(LISTED)
    for code, frame in frames.items():
        assert list(frame["trade_date"]) == DAYS_YMD[-4:] and frame.index[0] == 0
        assert frame["ts_code"].eq(code).all()


def test_fetch_days_tolerates_a_last_day_upstream_has_not_published():
    last = DAYS_YMD[-1]
    pro = FakePro(_market())
    del pro.by_day[last]
    table = mod.fetch_days(pro, LISTED, DAYS_YMD[-3:])
    assert last not in mod._days(table) and len(table) == 2 * len(LISTED)
    pro = FakePro(_market())
    pro.by_day[last] = pro.by_day[last].head(3)
    table = mod.fetch_days(pro, LISTED, DAYS_YMD[-3:])
    assert int(table["trade_date"].eq(last).sum()) == 3       # 最后一天全市场只出了 3 行：不算错，由调用方剔掉


def test_fetch_days_raises_instead_of_computing_on_broken_days():
    middle, last = DAYS_YMD[-2], DAYS_YMD[-1]
    pro = FakePro(_market())
    pro.by_day[last] = pd.concat([pro.by_day[last]] * 600, ignore_index=True)   # 6,000 行：触到单次上限
    with pytest.raises(RuntimeError, match="单次上限"):
        mod.fetch_days(pro, LISTED, [middle, last])

    pro = FakePro(_market())
    del pro.by_day[middle]                                                    # 往前的某一天取回空
    with pytest.raises(RuntimeError, match="上游没出全"):
        mod.fetch_days(pro, LISTED, [middle, last])

    pro = FakePro(_market())
    pro.by_day[middle] = pro.by_day[middle].head(3)                           # 往前的某一天只有 3 行
    with pytest.raises(RuntimeError, match="上游没出全"):
        mod.fetch_days(pro, LISTED, [middle, last])

    pro = FakePro(_market())
    pro.fail.add(middle)                                                      # 调用出错：往上抛
    with pytest.raises(RuntimeError, match="boom"):
        mod.fetch_days(pro, LISTED, [middle, last])


def test_fetch_days_keeps_numeric_columns_as_float64():
    pro = FakePro(_market())
    days = DAYS_YMD[-3:]
    pro.by_day[days[1]] = pro.by_day[days[1]].astype(object)             # 有一天的上游数据是 object 列
    table = mod.fetch_days(pro, LISTED, days)
    assert table[mod.PRICE_COLS].dtypes.eq("float64").all() and table["close"].notna().all()
    empty = mod.fetch_days(pro, LISTED, ["20990105"])                       # 那天上游还没有数：空表，数值列也是 float64
    assert empty.empty and empty[mod.PRICE_COLS].dtypes.eq("float64").all()
    pro.by_day[days[1]] = pro.by_day[days[1]].assign(close="abc")
    with pytest.raises(RuntimeError, match="不是数字"):
        mod.fetch_days(pro, LISTED, days)


def test_drop_unfinished_last_day():
    days = DAYS_YMD[-3:]
    panel = _market()
    full = mod.fetch_days(FakePro(panel), LISTED, days)
    assert len(mod.drop_unfinished_last_day(full, days, len(LISTED))) == 3 * len(LISTED)   # 到齐了：不动

    thin_panel = panel[~((panel["trade_date"] == DAYS[-1]) & ~panel["ts_code"].isin(LISTED[:3]))]
    thin = mod.fetch_days(FakePro(thin_panel), LISTED, days)                # 最后一天名单里只到了 3 / 8 只
    assert len(thin) == 2 * len(LISTED) + 3
    assert set(mod.drop_unfinished_last_day(thin, days, len(LISTED))["trade_date"]) == set(days[:2])

    none_panel = panel[panel["trade_date"] != DAYS[-1]]
    none = mod.fetch_days(FakePro(none_panel), LISTED, days)                # 最后一天一只都没到
    assert len(mod.drop_unfinished_last_day(none, days, len(LISTED))) == 2 * len(LISTED)


def test_thin_days_is_relative_to_the_best_day():
    days = DAYS_YMD[-3:]
    panel = _market()
    table = mod.fetch_days(FakePro(panel), LISTED, days)
    assert mod.thin_days(table) == []
    partial = panel[~((panel["trade_date"] == DAYS[-2]) & panel["ts_code"].isin(LISTED[2:]))]
    table = mod.fetch_days(FakePro(partial), LISTED, days)   # 中间那天名单里只到了 2 / 8 只（不在名单里的照常）
    assert mod.thin_days(table) == [days[1]]
    assert mod.thin_days(table, days[1]) == []              # 指定不算的那天被跳过


# ── 缓存 ────────────────────────────────────────────────────────────────────

def test_load_cache_accepts_only_usable_cache(tmp_path):
    days = _window()
    path = str(tmp_path / "bars.parquet")
    table, _ = _collect(tmp_path, FakePro(_market()))
    mod.save_cache(table, path)
    assert mod.load_cache(path, LISTED, days) is not None                       # 齐全
    assert mod.load_cache(path, LISTED, _window(NEXT)) is not None              # 缺的只是最新一天
    assert mod.load_cache(path, LISTED + ["999999.SZ"], days) is None           # 名单里多了股票
    holed = table[~table["trade_date"].isin(days[100:200])]
    mod.save_cache(holed, path)
    assert mod.load_cache(path, LISTED, days) is not None                      # 内部空洞可定位修复
    wrong_types = table.copy()
    wrong_types["close"] = wrong_types["close"].astype(str)
    mod.save_cache(wrong_types, path)
    assert mod.load_cache(path, LISTED, days) is None                          # 数值列变成了字符串
    mod.save_cache(table, path)
    pd.DataFrame({"a": [1]}).to_parquet(path, index=False)
    assert mod.load_cache(path, LISTED, days) is None                           # 列不对
    Path(path).write_bytes(b"not a parquet file")
    assert mod.load_cache(path, LISTED, days) is None                           # 写坏了
    Path(path).unlink()
    assert mod.load_cache(path, LISTED, days) is None                           # 没有文件


def test_collect_bars_without_cache_fetches_the_whole_window(tmp_path):
    pro = FakePro(_market())
    table, how = _collect(tmp_path, pro)
    assert how == f"整窗重取 {mod.WINDOW_DAYS} 个交易日" and pro.fetched_days() == _window()
    assert set(mod._days(table)) == set(_window()) and set(table["ts_code"]) == set(LISTED)
    assert not (tmp_path / "bars.parquet").exists()                # 取数这一步自己不写缓存


def test_collect_bars_uses_complete_cache_without_calling_upstream(tmp_path):
    pro = FakePro(_market())
    table, _ = _collect(tmp_path, pro)
    mod.save_cache(table, str(tmp_path / "bars.parquet"))
    pro.calls.clear()
    again, how = _collect(tmp_path, pro)
    assert how == "用缓存，没调上游" and pro.calls == []
    pd.testing.assert_frame_equal(again, table)
    assert not (tmp_path / "bars.parquet.tmp").exists()


def test_cache_path_scans_the_table_a_constant_number_of_times(tmp_path, monkeypatch):
    """2026-12-08 踩过：_days(table)（九十万行转字符串再建集合）被写在按天数循环的条件里，取一次缓存就是几百遍，
    真数据上卡了七分钟。离线测试的表太小看不出来，这里数调用次数。"""
    pro = FakePro(_market())
    table, _ = _collect(tmp_path, pro)
    mod.save_cache(table, str(tmp_path / "bars.parquet"))
    calls = []
    real = mod._days
    monkeypatch.setattr(mod, "_days", lambda frame: calls.append(1) or real(frame))
    mod.load_cache(str(tmp_path / "bars.parquet"), LISTED, _window())
    assert len(calls) <= 1 and calls.clear() is None
    how = mod.collect_bars(pro, LISTED, _window(), str(tmp_path / "bars.parquet"))[1]
    assert how == "用缓存，没调上游" and len(calls) <= 5     # load_cache、补缺、剔最后一天各一次：是常数，不是天数


def test_collect_bars_fetches_only_the_days_the_cache_lacks(tmp_path):
    pro = FakePro(_market())
    table, _ = _collect(tmp_path, pro, days=_window("20261207"))
    mod.save_cache(table, str(tmp_path / "bars.parquet"))
    pro.calls.clear()
    table, how = _collect(tmp_path, pro)
    assert pro.fetched_days() == [END] and how == "用缓存，只补 1 个交易日"
    assert set(mod._days(table)) == set(_window()) and mod.thin_days(table, END) == []
    mod.save_cache(table, str(tmp_path / "bars.parquet"))
    pro.calls.clear()
    assert _collect(tmp_path, pro)[1] == "用缓存，没调上游"


def test_collect_bars_refreshes_when_asked_or_when_cache_has_a_thin_day(tmp_path):
    path = str(tmp_path / "bars.parquet")
    pro = FakePro(_market(seed=3))
    table, _ = _collect(tmp_path, pro)
    mod.save_cache(table, path)
    pro.calls.clear()
    again, how = _collect(tmp_path, pro, refresh=True)
    assert how.startswith("整窗重取") and len(pro.calls) == mod.WINDOW_DAYS
    pd.testing.assert_frame_equal(again, table)

    hole = DAYS_YMD[-11]                                  # 窗口中间这天名单里的股票没到齐
    damaged = table[~((table["trade_date"] == hole) & table["ts_code"].isin(LISTED[2:]))]
    mod.save_cache(damaged, path)
    pro.calls.clear()
    fixed, how = _collect(tmp_path, pro)
    assert pro.fetched_days() == [hole]   # 只修复不完整截面
    pd.testing.assert_frame_equal(fixed, table)


def test_collect_bars_raises_when_even_a_refresh_is_not_complete(tmp_path):
    panel = _market()
    partial = panel[~((panel["trade_date"] == DAYS[-11]) & panel["ts_code"].isin(LISTED[2:]))]   # 窗口中间那天只到了 2 / 8 只
    with pytest.raises(RuntimeError, match="没到齐"):
        _collect(tmp_path, FakePro(partial), refresh=True)
    assert not (tmp_path / "bars.parquet").exists()


def test_collect_bars_keeps_only_the_window(tmp_path):
    pro = FakePro(_market())
    old = mod.fetch_days(pro, LISTED, DAYS_YMD[-(mod.WINDOW_DAYS + 60):])      # 缓存比窗口多存了 60 个旧日子
    mod.save_cache(old, str(tmp_path / "bars.parquet"))
    pro.calls.clear()
    table, how = _collect(tmp_path, pro)
    assert set(mod._days(table)) == set(_window()) and len(table) == len(LISTED) * mod.WINDOW_DAYS


# ── 指标：最近 WINDOW_DAYS 根 = 全部历史 ────────────────────────────────────

def test_window_reproduces_full_history_indicators():
    pro = FakePro(_market(seed=11))
    frames = mod.split_by_stock(mod.fetch_days(pro, LISTED, DAYS_YMD[-mod.WINDOW_DAYS:]))
    worst = 0.0
    for code in LISTED:
        whole = pro.daily(ts_code=code, fields=",".join(FIELDS))              # 老做法：一只股票的全部历史
        assert len(whole) == len(DAYS) > 1700
        old = mod.compute_signals(whole).iloc[-1]
        new = mod.compute_signals(frames[code]).iloc[-1]
        assert list(old.index) == list(new.index) and old["ts_code"] == new["ts_code"] == code
        for col in old.index:
            if col == "ts_code":
                continue
            a, b = float(old[col]), float(new[col])
            if col == "trade_date" or np.isnan(a) or np.isnan(b):
                assert a == b or (np.isnan(a) and np.isnan(b)), (code, col, a, b)
                continue
            rel = abs(a - b) / max(abs(a), 1e-12)
            worst = max(worst, rel)
            assert rel < 1e-6, (code, col, a, b)
    assert worst < 1e-6


# ── main ────────────────────────────────────────────────────────────────────

def test_main_skips_upstream_and_preserves_file_when_current(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    out = Path(mod.STORE) / "market" / "tech_signals.csv"
    before = _table(out, END)
    old_mtime = out.stat().st_mtime - 3600
    os.utime(out, (old_mtime, old_mtime))
    assert _run_main(monkeypatch, tmp_path, None, "--now", TUE_EVENING.isoformat()) == 0   # 调了上游就会 pytest.fail
    assert out.read_bytes() == before and out.stat().st_mtime == old_mtime
    assert not os.path.exists(str(out) + ".tmp") and not (tmp_path / "bars.parquet").exists()


def test_main_recomputes_when_table_is_behind_and_saves_cache(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    _store_list()
    out = Path(mod.STORE) / "market" / "tech_signals.csv"
    _table(out, "20261207")
    pro = FakePro(_market())
    assert _run_main(monkeypatch, tmp_path, pro, "--now", TUE_EVENING.isoformat()) == 0
    got = pd.read_csv(out, dtype={"ts_code": str})
    assert len(got) == len(LISTED) and str(got["trade_date"].max()) == END
    assert len(pro.calls) == mod.WINDOW_DAYS
    cached = pd.read_parquet(tmp_path / "bars.parquet")
    assert set(mod._days(cached)) == set(_window()) and not (tmp_path / "bars.parquet.tmp").exists()
    assert not os.path.exists(str(out) + ".tmp")


def test_main_next_day_fetches_only_that_day(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    _store_list()
    out = Path(mod.STORE) / "market" / "tech_signals.csv"
    _table(out, "20261207")
    assert _run_main(monkeypatch, tmp_path, FakePro(_market()), "--now", TUE_EVENING.isoformat()) == 0
    assert _run_main(monkeypatch, tmp_path, FakePro(_market()), "--now", WED_DAWN.isoformat()) == 0   # 凌晨那班：表已最新，不调上游
    pro = FakePro(_market())
    assert _run_main(monkeypatch, tmp_path, pro, "--now", WED_EVENING.isoformat()) == 0
    assert pro.fetched_days() == [NEXT]                                   # 只取了 12-09 这一天
    assert str(pd.read_csv(out)["trade_date"].max()) == NEXT
    assert set(mod._days(pd.read_parquet(tmp_path / "bars.parquet"))) == set(_window(NEXT))


def test_main_initializes_missing_cache_on_sunday(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    _store_list()
    out = Path(mod.STORE) / "market" / "tech_signals.csv"
    _table(out, NEXT)                                                     # 表已经最新
    pro = FakePro(_market())
    assert _run_main(monkeypatch, tmp_path, pro, "--now", SUNDAY.isoformat()) == 0
    assert len(pro.calls) == mod.WINDOW_DAYS and len(pd.read_csv(out)) == len(LISTED)   # 空缓存初始化


def test_main_force_recomputes_with_cache(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    _store_list()
    out = Path(mod.STORE) / "market" / "tech_signals.csv"
    _table(out, "20261207")
    assert _run_main(monkeypatch, tmp_path, FakePro(_market()), "--now", TUE_EVENING.isoformat()) == 0
    pro = FakePro(_market())
    assert _run_main(monkeypatch, tmp_path, pro, "--force", "--now", TUE_EVENING.isoformat()) == 0
    assert pro.calls == [] and len(pd.read_csv(out)) == len(LISTED)       # 表已最新、缓存齐全：重算，不调上游


def test_main_out_path_leaves_store_untouched(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    monkeypatch.setattr(mod, "STORE", str(tmp_path / "fresh_store"))       # 空的 store
    _store_list()
    out = tmp_path / "y" / "tech_signals.csv"
    assert _run_main(monkeypatch, tmp_path, FakePro(_market()), "--out", str(out), "--now", TUE_EVENING.isoformat()) == 0
    assert len(pd.read_csv(out)) == len(LISTED)
    assert not (Path(mod.STORE) / "market" / "tech_signals.csv").exists()


def test_main_leaves_out_a_last_day_that_is_not_complete(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    _store_list()
    panel = _market()
    panel = panel[~((panel["trade_date"] == DAYS[-2]) & ~panel["ts_code"].isin(LISTED[:3]))]   # 12-08 只到了 3 / 8 只
    out = tmp_path / "y" / "tech_signals.csv"
    assert _run_main(monkeypatch, tmp_path, FakePro(panel), "--out", str(out), "--now", TUE_EVENING.isoformat()) == 0
    assert str(pd.read_csv(out)["trade_date"].max()) == DAYS_YMD[-3]          # 算到 12-07
    assert END not in mod._days(pd.read_parquet(tmp_path / "bars.parquet"))        # 没到齐的那天没进缓存


def test_main_without_list_exits_nonzero(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    monkeypatch.setattr(mod, "STORE", str(tmp_path / "fresh_store"))       # 空的 store：没有名单
    out = tmp_path / "t.csv"
    assert _run_main(monkeypatch, tmp_path, FakePro(_market()), "--out", str(out)) == 1
    assert not out.exists() and not (tmp_path / "bars.parquet").exists()


# ── 令牌不写死在源码里（SZ3-108）───────────────────────────────────────────

def test_source_has_no_hardcoded_token():
    import re
    src = SCRIPT.read_text(encoding="utf-8")
    assert not re.search(r'^\s*TOKEN\s*=\s*["\']', src, re.M)
    assert not re.search(r'["\'][0-9a-fA-F]{32,}["\']', src)


def test_resolve_token_prefers_env_then_env_file_then_raises(tmp_path, monkeypatch):
    env_file = tmp_path / "fake.env"
    env_file.write_text("# comment\nOTHER=1\nTUSHARE_TOKEN=from-file-token\n", encoding="utf-8")
    monkeypatch.setenv("TUSHARE_TOKEN", "from-env-token")
    assert mod.resolve_token(str(env_file)) == "from-env-token"
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    assert mod.resolve_token(str(env_file)) == "from-file-token"
    with pytest.raises(RuntimeError, match="TUSHARE_TOKEN 未设置"):
        mod.resolve_token(str(tmp_path / "missing.env"))


def test_main_raises_without_token_when_fetching_and_skips_when_current(tmp_path, monkeypatch):
    _calendar_on(tmp_path, monkeypatch)
    _store_list()
    out = Path(mod.STORE) / "market" / "tech_signals.csv"
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    monkeypatch.setattr(mod, "ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setattr(mod.ts, "pro_api", lambda token: pytest.fail("不该调上游"))
    # 表已最新：不调上游，不需要令牌也退出 0
    _table(out, END)
    monkeypatch.setattr(sys, "argv", ["compute_tech_signals.py", "--cache", str(tmp_path / "bars.parquet"), "--now", TUE_EVENING.isoformat()])
    assert mod.main() == 0
    # 表落后：需要调上游，缺令牌报错
    _table(out, "20261207")
    monkeypatch.setattr(sys, "argv", ["compute_tech_signals.py", "--cache", str(tmp_path / "bars.parquet"), "--now", TUE_EVENING.isoformat()])
    with pytest.raises(RuntimeError, match="TUSHARE_TOKEN 未设置"):
        mod.main()


def test_rotation_covers_history_and_recent_every_week():
    import datetime
    dates = _window()
    coverage = set()
    for i in range(8):
        chosen = mod.review_days(dates, datetime.date(2026,12,6) + datetime.timedelta(weeks=i))
        assert set(dates[-5:]) <= chosen
        assert len(chosen) < len(dates) // 4
        coverage.update(chosen)
    assert coverage == set(dates)


def test_partial_cache_only_repairs_missing_dates(tmp_path):
    days = _window()
    pro = FakePro(_market())
    panel, _ = _collect(tmp_path, pro)
    missing = days[8:10]
    mod.save_cache(panel[~panel.trade_date.isin(missing)], str(tmp_path / "bars.parquet"))
    pro.calls.clear()
    rebuilt, _ = _collect(tmp_path, pro)
    assert pro.fetched_days() == missing
    pd.testing.assert_frame_equal(rebuilt, panel)
