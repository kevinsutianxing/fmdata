"""fetch_cboe_historical 离线单元测试（2026-11-27 立；2026-12-08 改增量闸门、加限流退避时重写）。

覆盖: 增量闸门（只取本地还没到「上游应已有」那个交易日的标的，个股 / ETF 和指数各算各的；
全部已到 → 不调上游、汇总表内容不变但重写一遍；点名 / 日历不可用 → 全部照取）、
expected_available_date 助手、
fetch_history 的退避重试（429 / Retry-After / 5xx / 非 JSON / 空数据 / 其它错误 / 额度用完）、
latest_date_by_symbol、部分失败时保留成功的、末行列出失败的标的和原因。
2026-12-08 对齐（和 IV 曲面脚本共用 cboe_fetch.py）：被拖慢时不干等、连续两只就整班停下、
源站一时拒掉的 403 按限流等、写表时丢掉不在美股交易日上的行（表里原有的和新取的一起查）。
全离线: urlopen 和 fetch_history 一律打桩，不发网络请求，STORE/SUMMARY_PATH 全指临时目录。

🔴 这个文件碰不到生产数据，靠下面两道闸（2026-12-08 立：当天一版测试把生产汇总表覆盖成了
42 行假数据，19 分钟后重取全史才恢复）：
  1. 脚本一加载完，就把它的 STORE / SUMMARY_PATH 换成临时目录——后面的用例不管先写什么，
     写的都是临时目录；
  2. 每个用例期间，往 /data/fmdata/store 下写文件的调用（open / os.open / rename / replace）
     一律报错。别的测试文件要套用，把这两段原样抄过去，或等仓库级的 conftest 护栏。
"""
import builtins
import csv
import datetime as dt
import email.message
import importlib.util
import io
import os
import sys
import tempfile
import time
import urllib.error
from pathlib import Path

import pytest

SCRIPT = Path(os.environ.get("CBOE_HIST_SCRIPT") or "/data/fmdata/store/scripts/fetch_cboe_historical.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比

_spec = importlib.util.spec_from_file_location("fetch_cboe_historical", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用

_SANDBOX = tempfile.TemporaryDirectory(prefix="fetch_cboe_historical-test-")
mod.STORE = Path(_SANDBOX.name)                              # 闸 1：从这一行起只能写临时目录
mod.SUMMARY_PATH = Path(_SANDBOX.name) / "cboe_historical_summary.csv"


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

# 11-23 周一 ～ 12-02 周三，缺 11-26（感恩节休市）；11-27 提前收盘
CAL_DAYS = ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27",
            "2026-11-30", "2026-12-01", "2026-12-02"]
UTC = dt.timezone.utc


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    """默认把日历指到不存在的路径 (退回原逻辑)；用到日历的用例自己再改。"""
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))
    monkeypatch.setattr(mod, "_CAL_NOTICE_PRINTED", False)


def _write_calendar(path: Path, us_days, early=()) -> None:
    lines = ["market,date,early_close", "A_SHARE,2026-11-25,0", "HK,2026-11-25,0"]
    lines += [f"US,{d},{1 if d in early else 0}" for d in us_days]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_summary(path: Path, dates_by_symbol: dict) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(mod.FIELDS)
        for sym, d in dates_by_symbol.items():
            w.writerow([sym, d, 1, 1, 1, 1, 1000, "2026-11-25T22:00:00Z"])


def _all_at(date: str) -> dict:
    return {t: date for t in mod.DEFAULT_TICKERS}


def _payload(date="2026-11-26"):
    return {"timestamp": f"{date} 12:18:27",
            "data": [{"date": date, "open": "1", "high": "1", "low": "1", "close": "1", "volume": "10"}]}


def _setup_main(monkeypatch, tmp_path, expected, fail=(), last_date="2026-11-26"):
    """main() 公共布置: STORE/SUMMARY_PATH/闸门助手/sleep/FMDATA_PARAMS + 记录调用的桩。
    expected 是 expected_available_date 的返回值 (None = 日历不可用)；写成 {"stock": …, "index": …}
    时两类各用各的。fail 里的标的取失败，其余回一行 last_date 的数据。
    返回 (取了哪些标的, 每次等了几秒)。"""
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "SUMMARY_PATH", tmp_path / "summary.csv")
    monkeypatch.setattr(mod, "expected_available_date",
                        lambda kind, *a, **k: expected[kind] if isinstance(expected, dict) else expected)
    calls, sleeps = [], []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    monkeypatch.delenv("FMDATA_PARAMS", raising=False)

    def stub_fetch_history(ticker, budget=None, fetcher=None):
        calls.append(ticker)
        if ticker in fail:
            raise RuntimeError(f"fetch failed for {ticker}: HTTPError: HTTP Error 429: Too Many Requests")
        return _payload(last_date)

    monkeypatch.setattr(mod, "fetch_history", stub_fetch_history)
    return calls, sleeps


# ---------- 两道闸各自管用 ----------

def test_guard_script_is_sandboxed_on_load():
    # 没经过任何布置就读写 mod.SUMMARY_PATH：落点必须在临时目录，不在生产 store
    assert not _in_prod_store(mod.SUMMARY_PATH)
    _write_summary(mod.SUMMARY_PATH, {"SPY": "2026-11-25"})
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH) == {"SPY": "2026-11-25"}


def test_guard_writes_into_production_store_are_refused(tmp_path):
    target = PROD_STORE + "market/cboe_historical/cboe_historical_summary.csv"
    assert _in_prod_store("/home/ubuntu/fmdata/store/market/x.csv")      # 经符号链接写的也认得
    assert not _in_prod_store(str(tmp_path / "x.csv"))
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open(target, "w")
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open("/home/ubuntu/fmdata/store/market/cboe_historical/cboe_historical_summary.csv", "w")
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        Path(target).write_text("x")              # io.open 那条路
    with pytest.raises(RuntimeError, match="不许改名"):
        os.rename(tmp_path / "a.csv", target)
    with pytest.raises(RuntimeError, match="不许覆盖"):
        os.replace(tmp_path / "a.csv", target)
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        os.open(target, os.O_WRONLY | os.O_TRUNC)
    assert not Path(target).exists() or Path(target).stat().st_size > 1000000   # 没被写小


# ---------- main() 增量闸门 ----------

def test_main_skips_when_all_defaults_already_there(tmp_path, monkeypatch, capsys):
    calls, sleeps = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    summary = mod.SUMMARY_PATH
    _write_summary(summary, _all_at("2026-11-25"))
    mod.upsert_cumulative([], summary)               # 和生产一样：文件由 upsert 写出（已排序）
    before = summary.read_bytes()
    old = time.time() - 3600
    os.utime(summary, (old, old))
    rc = mod.main()
    assert rc == 0
    assert calls == [] and sleeps == []
    assert summary.read_bytes() == before            # 内容不变
    assert os.path.getmtime(summary) > old           # 但重写了一遍（治理按修改时间看这班跑没跑）
    out = capsys.readouterr().out
    assert "[calendar]" in out and "42/42" in out


def test_main_fetches_only_the_symbols_behind(tmp_path, monkeypatch, capsys):
    dates = dict(_all_at("2026-11-25"), AAPL="2026-11-24", MSFT="2026-11-23")
    calls, sleeps = _setup_main(monkeypatch, tmp_path, "2026-11-25", fail={"AAPL"})
    _write_summary(mod.SUMMARY_PATH, dates)
    rc = mod.main()
    assert calls == ["MSFT", "AAPL"]                 # 只取落后的两只，按 DEFAULT_TICKERS 的顺序
    assert len(sleeps) == 1 and 3.0 < sleeps[0] <= 3.5   # 只有取成功的那只后面停一下，补足「至少隔 3.5 秒」
    assert rc == 1
    out = capsys.readouterr().out
    assert "40 只已到、跳过，只取 2 只" in out
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH)["MSFT"] == "2026-11-26"
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH)["SPY"] == "2026-11-25"   # 没动的原样保留


def test_main_stock_and_index_have_their_own_dates(tmp_path, monkeypatch, capsys):
    # 指数比个股早一天出：只有 6 个指数该取
    calls, _ = _setup_main(monkeypatch, tmp_path, {"stock": "2026-11-25", "index": "2026-11-26"})
    _write_summary(mod.SUMMARY_PATH, _all_at("2026-11-25"))
    assert mod.main() == 0
    assert calls == [t for t in mod.DEFAULT_TICKERS if t.startswith("_")]      # 6 个指数
    out = capsys.readouterr().out
    assert "个股 / ETF 2026-11-25、指数 2026-11-26" in out
    assert "36 只已到、跳过，只取 6 只" in out
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH)["_VIX"] == "2026-11-26"
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH)["SPY"] == "2026-11-25"


def test_main_fetches_all_when_either_date_unavailable(tmp_path, monkeypatch):
    # 任何一类算不出「应该已经有」的日期，就退回全部照取
    calls, _ = _setup_main(monkeypatch, tmp_path, {"stock": "2026-11-25", "index": None})
    _write_summary(mod.SUMMARY_PATH, _all_at("2026-11-25"))
    assert mod.main() == 0
    assert calls == mod.DEFAULT_TICKERS


def test_main_no_alert_when_upstream_still_behind(tmp_path, monkeypatch, capsys):
    # 该取的取到了，但上游还没出到那一天：不算失败（数据落不落后由 08:40 / 08:50 的看门狗判）
    calls, _ = _setup_main(monkeypatch, tmp_path, "2026-11-25", last_date="2026-11-24")
    _write_summary(mod.SUMMARY_PATH, dict(_all_at("2026-11-25"), AAPL="2026-11-24"))
    assert mod.main() == 0
    assert calls == ["AAPL"]
    assert "tickers_ok=1/1" in capsys.readouterr().out


def test_main_fetches_when_summary_missing(tmp_path, monkeypatch):
    calls, _ = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    assert mod.main() == 0
    assert calls == mod.DEFAULT_TICKERS             # 表不存在：42 只全取


def test_main_fetches_when_calendar_unavailable(tmp_path, monkeypatch):
    # 助手返回 None → 行为与改前相同 (表齐全也照抓)
    calls, _ = _setup_main(monkeypatch, tmp_path, None)
    _write_summary(mod.SUMMARY_PATH, _all_at("2026-11-25"))
    assert mod.main() == 0
    assert calls == mod.DEFAULT_TICKERS


def test_main_fetches_when_named_tickers_given(tmp_path, monkeypatch):
    # 点名标的 = 调用方明确要数据, 闸门不生效 (表已经齐了也真抓)
    calls, _ = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    _write_summary(mod.SUMMARY_PATH, _all_at("2026-11-25"))
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["aapl", "MSFT"]}')
    assert mod.main() == 0
    assert calls == ["AAPL", "MSFT"]


# ---------- expected_available_date 助手 ----------

def test_expected_available_date_follows_cboe_publish_schedule(tmp_path, monkeypatch):
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, CAL_DAYS, early=("2026-11-27",))
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))
    stock = lambda h, m, d=25: mod.expected_available_date("stock", dt.datetime(2026, 11, d, h, m, tzinfo=UTC))
    index = lambda h, m, d=25: mod.expected_available_date("index", dt.datetime(2026, 11, d, h, m, tzinfo=UTC))
    # 周三 09:33 / 17:09（美东）= 22:33 那班 / 次日 06:09 那班：两类都到周二
    assert stock(14, 33) == stock(22, 9) == "2026-11-24"
    assert index(14, 33) == index(22, 9) == "2026-11-24"
    # 个股：周三 07:30（美东，当天的文件还没出）→ 算周二出的那份 → 周一
    assert stock(12, 30) == "2026-11-23"
    # 指数：周三 19:10（美东）还不算周三的；20:30 才算
    assert index(0, 10, d=26) == "2026-11-24"           # 周二 19:10 美东
    assert index(1, 30, d=26) == "2026-11-25"           # 周二 20:30 美东
    # 周六 09:33（美东）: 个股 → 周五（提前收盘也是开市日）出的那份 → 周三（周四是感恩节）；指数 → 周五
    assert stock(14, 33, d=28) == "2026-11-25"
    assert index(14, 33, d=28) == "2026-11-27"
    # 周六 21:33（美东，周日那班是周日 00:33 美东、同一个道理）: 个股还是周三，指数周五
    assert stock(2, 33, d=29) == "2026-11-25"
    assert index(2, 33, d=29) == "2026-11-27"
    # 周一 17:09（美东）= 周二 06:09 那班 → 都是上周五
    assert stock(22, 9, d=30) == "2026-11-27"
    assert index(22, 9, d=30) == "2026-11-27"


def test_expected_available_date_naive_now_is_utc(tmp_path, monkeypatch):
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, CAL_DAYS)
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))
    assert mod.expected_available_date("stock", dt.datetime(2026, 11, 25, 14, 33)) == "2026-11-24"


def test_expected_available_date_unavailable_returns_none(tmp_path, monkeypatch):
    # autouse fixture 已把日历指到不存在路径
    assert mod.expected_available_date("stock", dt.datetime(2026, 11, 26, 22, 7, tzinfo=UTC)) is None
    assert mod.expected_available_date("index", dt.datetime(2026, 11, 26, 22, 7, tzinfo=UTC)) is None


# ---------- 相邻两次请求的间隔 ----------

def test_pause_left_fills_up_to_min_spacing(monkeypatch):
    clock = {"now": 100.0}
    monkeypatch.setattr(mod.time, "monotonic", lambda: clock["now"])
    clock["now"] = 101.0                                   # 取了 1 秒 → 再睡 2.5 秒
    assert mod.pause_left(100.0) == 2.5
    clock["now"] = 107.0                                   # 取了 7 秒（网络慢）→ 不再等
    assert mod.pause_left(100.0) == 0.0
    assert mod.MIN_SPACING_S == 3.5


# ---------- fetch_history 退避重试（urlopen 打桩） ----------

GOOD = b'{"timestamp": "2026-12-08 12:18:27", "data": [{"date": "2026-12-08", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "10"}]}'
cf = sys.modules["cboe_fetch"]   # 脚本加载时 import 进来的那一份（和脚本同一个目录）


class _Resp:
    def __init__(self, body: bytes):
        self._body = body

    def read(self, n=None):                # 共用那一层是分块读的（边收边看速度）；不分块的读法也留着
        out, self._body = (self._body, b"") if n is None else (self._body[:n], self._body[n:])
        return out

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _http_error(code, retry_after=None):
    hdrs = email.message.Message()
    if retry_after:
        hdrs["Retry-After"] = retry_after
    return urllib.error.HTTPError("https://example.invalid/x.json", code, "x", hdrs, None)


def _stub_upstream(monkeypatch, outcomes):
    """outcomes 依次是每次请求的结果: bytes = 响应体, 异常 = 抛出; 用完后重复最后一个。
    返回记录请求次数的列表。"""
    calls = []

    def fake_urlopen(req, timeout=None):
        calls.append(req.full_url)
        outcome = outcomes[min(len(calls) - 1, len(outcomes) - 1)]
        if isinstance(outcome, Exception):
            raise outcome
        return _Resp(outcome)

    monkeypatch.setattr(cf.urllib.request, "urlopen", fake_urlopen)
    return calls


def _no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", sleeps.append)
    return sleeps


def test_fetch_history_retries_429_with_backoff(monkeypatch):
    calls = _stub_upstream(monkeypatch, [_http_error(429), _http_error(429), GOOD])
    sleeps = _no_sleep(monkeypatch)
    payload = mod.fetch_history("SPY", budget=mod.RetryBudget(1000))
    assert payload["timestamp"] == "2026-12-08 12:18:27"
    assert len(calls) == 3 and calls[0].endswith("/SPY.json")
    assert sleeps == [15, 30]


def test_fetch_history_honours_retry_after(monkeypatch):
    _stub_upstream(monkeypatch, [_http_error(429, retry_after="45"), GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_history("SPY", budget=mod.RetryBudget(1000))["data"]
    assert sleeps == [45]


def test_fetch_history_5xx_uses_long_backoff(monkeypatch):
    _stub_upstream(monkeypatch, [_http_error(503), GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_history("SPY", budget=mod.RetryBudget(1000))["data"]
    assert sleeps == [15]


def test_fetch_history_retries_non_json_body(monkeypatch):
    _stub_upstream(monkeypatch, [b"", GOOD])         # 指数文件重新生成时回过空 / 非 JSON
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_history("_RUT", budget=mod.RetryBudget(1000))["data"]
    assert sleeps == [15]


def test_fetch_history_retries_empty_data(monkeypatch):
    _stub_upstream(monkeypatch, [b'{"timestamp": "x", "data": []}', GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_history("SPY", budget=mod.RetryBudget(1000))["data"]
    assert sleeps == [15]


def test_fetch_history_403_keeps_quick_retries(monkeypatch):
    calls = _stub_upstream(monkeypatch, [_http_error(403)])
    sleeps = _no_sleep(monkeypatch)
    with pytest.raises(RuntimeError, match="HTTPError: HTTP Error 403"):
        mod.fetch_history("SPY", budget=mod.RetryBudget(1000))
    assert len(calls) == 3 and sleeps == [2, 4]      # 和改前一样：快试两次就放弃


def test_fetch_history_network_error_keeps_quick_retries(monkeypatch):
    calls = _stub_upstream(monkeypatch, [urllib.error.URLError("timed out")])
    sleeps = _no_sleep(monkeypatch)
    with pytest.raises(RuntimeError, match="URLError: <urlopen error timed out>"):
        mod.fetch_history("SPY", budget=mod.RetryBudget(1000))
    assert len(calls) == 3 and sleeps == [2, 4]


def test_fetch_history_stops_when_budget_used_up(monkeypatch):
    calls = _stub_upstream(monkeypatch, [_http_error(429)])
    sleeps = _no_sleep(monkeypatch)
    budget = mod.RetryBudget(20)
    with pytest.raises(RuntimeError, match="额度已用完"):
        mod.fetch_history("SPY", budget=budget)
    assert len(calls) == 3 and sleeps == [15, 5]     # 第二次只领到剩下的 5 秒，第三次的 60 秒领不到就不试了
    with pytest.raises(RuntimeError, match="额度已用完"):
        mod.fetch_history("QQQ", budget=budget)
    assert len(calls) == 4 and sleeps == [15, 5]     # 后面的标的不再长等


# ---------- latest_date_by_symbol ----------

def test_latest_date_by_symbol_max_per_symbol(tmp_path):
    p = tmp_path / "summary.csv"
    _write_summary(p, {"AAPL": "2026-11-24"})
    with open(p, "a", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["AAPL", "2026-11-25", 1, 1, 1, 1, 1000, "ts"])
        w.writerow(["MSFT", "2026-11-25", 1, 1, 1, 1, 1000, "ts"])
    assert mod.latest_date_by_symbol(p) == {"AAPL": "2026-11-25", "MSFT": "2026-11-25"}


def test_latest_date_by_symbol_missing_file(tmp_path):
    assert mod.latest_date_by_symbol(tmp_path / "no-such.csv") == {}


# ---------- 失败时的产出 ----------

def test_partial_failure_returns_error_but_keeps_successes(tmp_path, monkeypatch, capsys):
    _setup_main(monkeypatch, tmp_path, "2026-11-25", fail={"AAPL", "MSFT"})
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["AAPL", "MSFT", "NVDA"]}')   # 布置里会清掉它，所以放在后面
    rc = mod.main()
    assert rc == 1
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH) == {"NVDA": "2026-11-26"}   # 成功的落盘，失败的没写
    captured = capsys.readouterr()
    assert captured.err == ""                       # 全在 stdout（cron 告警截的是 stdout+stderr 合并的日志末尾）
    lines = captured.out.strip().split("\n")
    assert lines[-2].endswith("tickers_ok=1/3")
    assert lines[-1] == "failed tickers (2): AAPL, MSFT｜HTTPError: HTTP Error 429: Too Many Requests ×2"


# ---------- 和 IV 曲面脚本共用的一层 (cboe_fetch, 2026-12-08 对齐) ----------
# 拖慢、源站一时拒掉的 403、交易日过滤、整班停下。cf 是脚本加载时 import 进来的那一份 (和脚本同一个目录)。

cf = sys.modules["cboe_fetch"]


class _Trickle(_Resp):
    """把一份文件拖慢了给：每读一块给 piece 字节、假时钟往前走 1 秒 (piece=1024 就是 1 KB/s)。"""

    def __init__(self, body: bytes, piece: int, clock: dict):
        super().__init__(body)
        self._piece, self._clock = piece, clock

    def read(self, n=None):
        self._clock["now"] += 1.0
        out, self._body = self._body[:self._piece], self._body[self._piece:]
        return out


def _fake_clock(monkeypatch, start=1000.0):
    clock = {"now": start}
    monkeypatch.setattr(time, "monotonic", lambda: clock["now"])
    return clock


def _big_json(n_rows):
    row = b'{"date": "2026-12-08", "open": "1", "high": "1", "low": "1", "close": "1", "volume": "10"},'
    return b'{"timestamp": "x", "data": [' + row * n_rows + b'{"date": "2026-12-08", "close": "1"}]}'


def _quiet_fetcher():
    return cf.Fetcher(mod.RetryBudget(1000), log=lambda *a, **k: None)


def test_fetch_history_gives_up_when_cboe_trickles(monkeypatch):
    # 1 KB/s 地给（限流时的样子）：第一个字节到了以后收了 15 秒、平均还不到 4 KB/s → 这一次不要了；只再试一次
    clock = _fake_clock(monkeypatch)
    body = b"x" * (200 * 1024) + GOOD          # 够大，15 秒内下不完
    calls = []

    def fake_urlopen(req, timeout=None):
        calls.append(req.full_url)
        return _Trickle(body, 1024, clock)

    monkeypatch.setattr(cf.urllib.request, "urlopen", fake_urlopen)
    sleeps = _no_sleep(monkeypatch)
    with pytest.raises(RuntimeError, match="Cboe 在拖慢"):
        mod.fetch_history("SPY", budget=mod.RetryBudget(1000))
    assert len(calls) == 2 and calls[0].endswith("/SPY.json")
    assert sleeps == [15]


def test_fetch_history_gives_up_at_the_deadline_without_retrying(monkeypatch):
    # 8 KB/s（过了 4 KB/s 那条线，不算被限流拖着）下一份 3 MB 的文件：300 秒还没下完就放弃，不再试
    # （速度正常、只是文件大，重试一遍还得这么久），也不算进「连续几只被拖慢」
    clock = _fake_clock(monkeypatch)
    calls = []
    def trickle(req, timeout=None):
        calls.append(req.full_url)
        return _Trickle(_big_json(35000), 8192, clock)
    monkeypatch.setattr(cf.urllib.request, "urlopen", trickle)
    sleeps = _no_sleep(monkeypatch)
    fetcher = _quiet_fetcher()
    with pytest.raises(RuntimeError, match="300 秒还没下完"):
        mod.fetch_history("SPY", fetcher=fetcher)
    assert len(calls) == 1 and sleeps == [] and fetcher.slow_streak == 0


def test_fetch_history_waits_for_a_slow_but_finite_download(monkeypatch):
    # 20 KB/s（偶尔出现的慢）：600 KB 要 30 秒，时限内下得完 → 照旧等它下完，不算失败
    clock = _fake_clock(monkeypatch)
    monkeypatch.setattr(cf.urllib.request, "urlopen", lambda req, timeout=None: _Trickle(_big_json(7000), 20480, clock))
    sleeps = _no_sleep(monkeypatch)
    assert len(mod.fetch_history("SPY", budget=mod.RetryBudget(1000))["data"]) == 7001
    assert sleeps == []


def test_run_aborts_when_two_tickers_in_a_row_are_trickled(monkeypatch):
    clock = _fake_clock(monkeypatch)
    body = b"x" * (200 * 1024) + GOOD
    monkeypatch.setattr(cf.urllib.request, "urlopen", lambda req, timeout=None: _Trickle(body, 1024, clock))
    _no_sleep(monkeypatch)
    fetcher = _quiet_fetcher()
    with pytest.raises(RuntimeError, match="拖慢"):
        mod.fetch_history("SPY", fetcher=fetcher)          # 第一只：只算这一只失败
    with pytest.raises(cf.AbortRun, match="整班停下"):
        mod.fetch_history("QQQ", fetcher=fetcher)          # 连着第二只：整班停下


def test_slow_streak_is_broken_by_a_ticker_that_succeeds(monkeypatch):
    clock = _fake_clock(monkeypatch)
    body = b"x" * (200 * 1024) + GOOD
    outcomes = iter([_Trickle(body, 1024, clock), _Trickle(body, 1024, clock), _Resp(GOOD),
                     _Trickle(body, 1024, clock), _Trickle(body, 1024, clock)])
    monkeypatch.setattr(cf.urllib.request, "urlopen", lambda req, timeout=None: next(outcomes))
    _no_sleep(monkeypatch)
    fetcher = _quiet_fetcher()
    with pytest.raises(RuntimeError, match="拖慢"):
        mod.fetch_history("SPY", fetcher=fetcher)
    assert mod.fetch_history("QQQ", fetcher=fetcher)["data"]            # 中间有一只取到了
    with pytest.raises(RuntimeError, match="拖慢"):                      # 下一只不算「连着第二只」
        mod.fetch_history("NVDA", fetcher=fetcher)
    assert fetcher.slow_streak == 1


def test_fetch_history_waits_out_a_403_from_the_origin(monkeypatch):
    # 2026-12-08 实测：同一份文件前后几十秒内一会儿 403、正文是 XML 的 AccessDenied，一会儿 200。
    # 这种按限流那一类等 15 秒再试（没带 Referer 的 403 正文不一样，照旧快试两次就放弃，见上一节）。
    denied = urllib.error.HTTPError("https://example.invalid/x.json", 403, "Forbidden",
                                    email.message.Message(), io.BytesIO(b"<?xml?><Error><Code>AccessDenied</Code></Error>"))
    calls = _stub_upstream(monkeypatch, [denied, GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_history("SPY", budget=mod.RetryBudget(1000))["data"]
    assert len(calls) == 2 and sleeps == [15]


def test_upsert_drops_off_trading_day_rows_already_in_table(tmp_path, monkeypatch, capsys):
    # 日历关着时（autouse）先把表写出来：_VIX 停在周日、_SPX 有一根周日的行、另有一行 1999 年的（日历范围外）
    p = tmp_path / "summary.csv"
    _write_summary(p, {"_SPX": "2026-12-04", "_VIX": "2026-12-06"})
    with open(p, "a", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["_SPX", "2026-12-06", 1, 1, 1, 1, 0, "x"])
        w.writerow(["_SPX", "1999-12-31", 1, 1, 1, 1, 1, "x"])
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, ["2026-12-04", "2026-12-07"])
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))
    mod.upsert_cumulative([], p)                       # 没新数也重写一遍（和「全部已到」那班一样）
    with open(p, newline="", encoding="utf-8") as fh:
        kept = sorted((r["symbol"], r["date"]) for r in csv.DictReader(fh))
    assert kept == [("_SPX", "1999-12-31"), ("_SPX", "2026-12-04")]   # 两行周日的丢掉；范围外的那行照留
    out = capsys.readouterr().out
    assert "汇总表丢掉 2 行不在美股交易日上的：_VIX 2026-12-06、_SPX 2026-12-06" in out


def test_upsert_never_drops_a_row_when_calendar_cannot_tell(tmp_path, monkeypatch, capsys):
    # autouse fixture 已把日历指到不存在的路径 → 不丢任何一行，也不打「丢掉」的日志
    p = tmp_path / "summary.csv"
    _write_summary(p, {"_SPX": "2026-12-06"})
    mod.upsert_cumulative([{"symbol": "_VIX", "date": "2026-12-06", "open": 1, "high": 1, "low": 1,
                            "close": 1, "volume": 0, "fetched_at": "x"}], p)
    assert mod.latest_date_by_symbol(p) == {"_SPX": "2026-12-06", "_VIX": "2026-12-06"}
    assert "丢掉" not in capsys.readouterr().out


def test_parse_rows_drops_bars_on_non_trading_days(tmp_path, monkeypatch, capsys):
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, ["2026-12-04", "2026-12-07"])             # 12-06 是周日
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))
    payload = {"timestamp": "x", "data": [{"date": "2026-12-04", "close": "1"},
                                          {"date": "2026-12-06", "close": "7297.07"},
                                          {"date": "2026-12-07", "close": "2"}]}
    assert [r["date"] for r in mod.parse_rows(payload, "_SPX", "x")] == ["2026-12-04", "2026-12-07"]
    assert "[calendar] _SPX: 丢掉 1 行不在美股交易日上的（2026-12-06…2026-12-06）" in capsys.readouterr().out


def test_main_returns_error_and_lists_what_was_not_tried_when_run_aborts(tmp_path, monkeypatch, capsys):
    calls, _ = _setup_main(monkeypatch, tmp_path, "2026-11-25")
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["SPY", "QQQ", "IWM", "SOXQ"]}')   # 布置里会清掉它，所以放在后面
    seen = []

    def abort_on_second(ticker, budget=None, fetcher=None):
        seen.append(ticker)
        if ticker == "QQQ":
            raise cf.AbortRun("fetch aborted for QQQ: 收了 15 秒只到 16 KB（连续 2 只都这样，整班停下）")
        return _payload("2026-11-26")

    monkeypatch.setattr(mod, "fetch_history", abort_on_second)
    rc = mod.main()
    assert rc == 1 and seen == ["SPY", "QQQ"]                 # 点名的要真抓；第二只之后不再调上游
    assert mod.latest_date_by_symbol(mod.SUMMARY_PATH) == {"SPY": "2026-11-26"}   # 取到的那只照旧落盘
    captured = capsys.readouterr()
    assert captured.err == ""
    lines = captured.out.strip().split("\n")
    assert "没轮到的 2 只等下一班" in captured.out
    assert lines[-2].endswith("tickers_ok=1/4 not_tried=2")
    assert lines[-1] == ("failed tickers (1): QQQ｜收了 15 秒只到 16 KB（连续 2 只都这样，整班停下） ×1"
                         "｜整班停下，另有 2 只没轮到")
