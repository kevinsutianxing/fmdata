"""fetch_cboe_iv_surface 防缺陷逻辑离线单元测试 (sz3027, 2026-11-26)。

覆盖: stale 判定 (新/旧时戳)、日档防冲 (现有行更多不覆盖 / 更少或相等覆盖)、
raw 防冲 (已存在不覆盖 / 不存在才写)、运行头一行。
全离线: 不触 fetch_chain / main, 不发网络请求, 不写生产数据目录。
2026-11-27 增: 交易日历跳过 — expected 归属日优先取日历 (含提前收盘/naive/不可用
回退), main() 闸门按「当日日汇总 ⊇ 上一交易日」跳过休市日与重复运行, 不调上游。
2026-12-08 增: 替代源的标的价 (E 节)；和日线脚本对齐 (F / G 节) —— 共用 cboe_fetch.py 的限流退避、
拖慢时限、交易日过滤；期望交易日缺一只就告警、整班停下。

🔴 这个文件原先碰不到生产数据只是「约定」：2026-12-08 起和日线脚本的测试一样加两道闸
（当天另一份测试把生产汇总表覆盖过，SZ3-105）：
  1. 脚本一加载完，就把它的 STORE 换成临时目录；
  2. 每个用例期间，往 /data/fmdata/store 下写文件的调用 (open / os.open / rename / replace) 一律报错。
"""
import builtins
import csv
import datetime as dt
import email.message
import gzip
import importlib.util
import io
import json
import os
import sys
import tempfile
import time
import urllib.error
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPT = Path(os.environ.get("CBOE_IV_SCRIPT") or "/data/fmdata/store/scripts/fetch_cboe_iv_surface.py")

_spec = importlib.util.spec_from_file_location("fetch_cboe_iv_surface", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用
_SANDBOX = tempfile.TemporaryDirectory(prefix="fetch_cboe_iv_surface-test-")
mod.STORE = Path(_SANDBOX.name)                                # 闸 1：从这一行起 main() 只会写临时目录
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比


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


def test_guard_script_is_sandboxed_on_load(tmp_path):
    # 闸 1：没经过任何布置，脚本的数据目录就不在生产 store
    assert not _in_prod_store(mod.STORE)
    assert _in_prod_store("/home/ubuntu/fmdata/store/market/cboe_iv_surface/iv_surface_summary.csv")


def test_guard_writes_into_production_store_are_refused(tmp_path):
    target = PROD_STORE + "market/cboe_iv_surface/iv_surface_summary.csv"
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        open(target, "w")
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        Path(target).write_text("x")              # io.open 那条路
    with pytest.raises(RuntimeError, match="不许改名"):
        os.rename(tmp_path / "a.csv", target)
    with pytest.raises(RuntimeError, match="不许覆盖"):
        os.replace(tmp_path / "a.csv", target)
    with pytest.raises(RuntimeError, match="不许写生产 store"):
        os.open(target, os.O_WRONLY | os.O_TRUNC)
    assert not Path(target).exists() or Path(target).stat().st_size > 1000000   # 没被写小


@pytest.fixture(autouse=True)
def _calendar_off_by_default(tmp_path, monkeypatch):
    """旧用例的断言是按自然日规则写的：默认把日历指到不存在的路径。
    用到日历的用例自己再改 TRADING_CALENDAR_CSV。"""
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))
    monkeypatch.setattr(mod, "_CAL_NOTICE_PRINTED", False)


def _row(**kw):
    base = {k: "" for k in mod.FIELDS}
    base.update({
        "snapshot_date": "20261123", "ticker": "TEST", "tenor_bucket": "30",
        "option_type": "C", "delta_target": "0.25", "iv_mean": "0.3",
    })
    base.update(kw)
    return base


def _write_day_csv(path: Path, nrows: int) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=mod.FIELDS)
        w.writeheader()
        for i in range(nrows):
            w.writerow(_row(ticker=f"T{i}"))


# ---------- A. stale 判定 ----------

def test_expected_us_trade_date_afternoon_utc_is_same_day():
    # UTC 14:00 (≥12 点) → 归当日
    now = dt.datetime(2026, 11, 26, 14, 0, 0, tzinfo=dt.timezone.utc)
    assert mod.expected_us_trade_date(now) == "20261126"


def test_expected_us_trade_date_morning_utc_is_prev_day():
    # UTC 01:30 (<12 点) → 归前一交易日
    now = dt.datetime(2026, 11, 26, 1, 30, 0, tzinfo=dt.timezone.utc)
    assert mod.expected_us_trade_date(now) == "20261125"


def test_stale_fresh_timestamp_not_flagged(capsys):
    # 新时戳: 归属日 == expected → 非 stale
    assert mod.check_stale("AMAT", "2026-11-26T22:00:00", "20261126", "20261126") is False
    assert "[stale]" not in capsys.readouterr().out


def test_stale_frozen_payload_flagged(capsys):
    # 旧时戳: payload 冻结在 11-23, expected 11-26 → stale, 打印提示行
    assert mod.check_stale("AMAT", "2026-11-23T22:09:00", "20261123", "20261126") is True
    out = capsys.readouterr().out
    assert "[stale] AMAT" in out
    assert "observed_at=2026-11-23T22:09:00" in out
    assert "20261123" in out and "20261126" in out


# ---------- A. 运行头 ----------

def test_run_header_single_line(capsys):
    run_start, expected = mod.print_run_header()
    lines = capsys.readouterr().out.strip().split("\n")
    out = lines[-1]                        # 日历不可用的提示（如果有）排在前面，运行头是最后这一行
    assert len(lines) == 1 or lines[0].startswith("[calendar]")
    assert out.startswith("=== run_start=")
    assert out.endswith(" ===")
    assert f"expected_us_trade_date={expected}" in out
    # run_start 为 UTC ISO 形态, 且与 expected 同源 (us_trade_date 能解析)
    assert "T" in run_start
    assert mod.us_trade_date(run_start) == expected


# ---------- B. 日档防冲 ----------

def test_day_summary_keep_when_existing_more(tmp_path, capsys):
    out = tmp_path / "summary_20261123.csv"
    _write_day_csv(out, 5)
    mod.write_day_summary([_row()], out)  # 本次 1 行 < 现有 5 行 → 不覆盖
    assert "[keep]" in capsys.readouterr().out
    assert mod.existing_day_rows(out) == 5  # 原内容未被冲


def test_day_summary_overwrite_when_fewer(tmp_path, capsys):
    out = tmp_path / "summary_20261124.csv"
    _write_day_csv(out, 2)
    new_rows = [_row(ticker="A"), _row(ticker="B"), _row(ticker="C")]
    mod.write_day_summary(new_rows, out)  # 本次 3 行 > 现有 2 行 → 覆盖
    assert "[keep]" not in capsys.readouterr().out
    assert mod.existing_day_rows(out) == 3


def test_day_summary_overwrite_when_equal(tmp_path, capsys):
    out = tmp_path / "summary_20261125.csv"
    _write_day_csv(out, 1)
    mod.write_day_summary([_row(ticker="X")], out)  # 相等 → 覆盖
    assert "[keep]" not in capsys.readouterr().out
    assert mod.existing_day_rows(out) == 1


def test_day_summary_writes_new_file(tmp_path):
    out = tmp_path / "summary_20261126.csv"
    assert mod.existing_day_rows(out) == 0  # 文件不存在算 0
    mod.write_day_summary([_row(), _row(ticker="Y")], out)
    assert mod.existing_day_rows(out) == 2


# ---------- C. raw 防冲 ----------

def test_raw_keep_when_exists(tmp_path, capsys):
    p = tmp_path / "AMAT_20261123.json.gz"
    with gzip.open(p, "wt", encoding="utf-8") as fh:
        json.dump({"old": "original"}, fh)
    assert mod.write_raw_if_absent({"new": "frozen"}, p) is False
    assert "[keep-raw] AMAT_20261123.json.gz" in capsys.readouterr().out
    with gzip.open(p, "rt", encoding="utf-8") as fh:  # 原正本未被冲
        assert json.load(fh) == {"old": "original"}


def test_raw_write_when_absent(tmp_path, capsys):
    p = tmp_path / "ASML_20261125.json.gz"
    assert mod.write_raw_if_absent({"data": 1}, p) is True
    assert "[keep-raw]" not in capsys.readouterr().out
    with gzip.open(p, "rt", encoding="utf-8") as fh:
        assert json.load(fh) == {"data": 1}


# ---------- D. 交易日历 (2026-11-27) ----------

def _write_calendar(path: Path, us_days, early=()) -> None:
    lines = ["market,date,early_close", "A_SHARE,2026-11-25,0", "HK,2026-11-25,0"]
    lines += [f"US,{d},{1 if d in early else 0}" for d in us_days]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _ny(y, m, d, hh, mm, ss=0):
    return dt.datetime(y, m, d, hh, mm, ss, tzinfo=ZoneInfo("America/New_York"))


def _use_calendar(monkeypatch, tmp_path, us_days, early=()) -> None:
    cal = tmp_path / "cal.csv"
    _write_calendar(cal, us_days, early)
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))


THANKSGIVING_CAL = (["2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"],
                    ("2026-11-27",))


def test_cal_expected_thanksgiving_evening(tmp_path, monkeypatch):
    # 感恩节 (11-26) 休市, 周五 06:07 CST 那班 = 周四 17:07 纽约 → 最近已收盘交易日是 11-25
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 26, 17, 7)) == "20261125"


def test_cal_expected_regular_day_after_close(tmp_path, monkeypatch):
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 25, 17, 7)) == "20261125"


def test_cal_expected_early_close_day_after_close(tmp_path, monkeypatch):
    # 提前收盘日 13:00 收盘, 14:00 已收盘 → 当天
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 27, 14, 0)) == "20261127"


def test_cal_expected_early_close_day_before_close(tmp_path, monkeypatch):
    # 提前收盘日 12:59 还没收 → 上一交易日
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 27, 12, 59)) == "20261125"


def test_cal_expected_exact_close_counts_as_closed(tmp_path, monkeypatch):
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 25, 16, 0, 0)) == "20261125"


def test_cal_expected_one_second_before_close_not_closed(tmp_path, monkeypatch):
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(_ny(2026, 11, 25, 15, 59, 59)) == "20261124"


def test_cal_expected_tuesday_after_monday_holiday(tmp_path, monkeypatch):
    # 劳动节 2026-09-07 (周一) 休市; 日历只含 09-04、09-08。
    # 周二 06:07 CST 那班 = 纽约周一 (劳动节) 17:07 → 最近已收盘交易日是周五 09-04
    _use_calendar(monkeypatch, tmp_path, ["2026-09-04", "2026-09-08"])
    assert mod.calendar_expected_us_trade_date(_ny(2026, 9, 7, 17, 7)) == "20260904"


def test_cal_expected_naive_now_treated_as_utc(tmp_path, monkeypatch):
    # naive 2026-11-26 14:00 = 周四 09:00 纽约 → 最近已收盘交易日 11-25
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.calendar_expected_us_trade_date(dt.datetime(2026, 11, 26, 14, 0)) == "20261125"


def test_cal_expected_unavailable_falls_back_to_old_rule(tmp_path, monkeypatch):
    # autouse fixture 已把日历指到不存在路径 → 旧自然日规则: UTC 14:00 归当日
    assert mod.expected_us_trade_date(dt.datetime(2026, 11, 26, 14, 0, tzinfo=dt.timezone.utc)) == "20261126"


def test_cal_unavailable_notice_once_on_stdout(tmp_path, monkeypatch, capsys):
    # 2026-12-08 起脚本的全部输出都走 stdout（cron 告警截的是合并日志的末尾，stderr 的行会排在前面）
    now = dt.datetime(2026, 11, 26, 14, 0, tzinfo=dt.timezone.utc)
    assert mod.calendar_expected_us_trade_date(now) is None
    assert mod.calendar_expected_us_trade_date(now) is None
    captured = capsys.readouterr()
    assert captured.err == ""
    assert captured.out.count("[calendar] 交易日历不可用，按原逻辑执行") == 1


# ---------- E. main() 日历闸门 ----------

def _write_ticker_day_csv(path: Path, tickers) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=mod.FIELDS)
        w.writeheader()
        for t in tickers:
            w.writerow(_row(ticker=t))


def _gate_setup(monkeypatch, tmp_path, cal_value, refuse="runtime"):
    """main() 闸门公共布置: STORE/助手/sleep/FMDATA_PARAMS + 会记录调用的 fetch_chain 桩。
    refuse="assert" → 桩直接 AssertionError("不应调上游"); refuse="runtime" → RuntimeError("stub")
    (脚本把每只记成失败, 最后返回 1)。"""
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "calendar_expected_us_trade_date",
                        (lambda *a, **k: cal_value) if cal_value else (lambda *a, **k: None))
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.delenv("FMDATA_PARAMS", raising=False)
    calls = []

    def stub_fetch_chain(ticker, timeout=60, fetcher=None):
        calls.append(ticker)
        if refuse == "assert":
            raise AssertionError("不应调上游")
        raise RuntimeError("stub")

    monkeypatch.setattr(mod, "fetch_chain", stub_fetch_chain)
    return calls


def test_gate_skips_when_today_covers_prev(tmp_path, monkeypatch, capsys):
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])  # prev_trading_day 需要
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125", refuse="assert")
    rc = mod.main()
    assert rc == 0
    assert calls == []
    out = capsys.readouterr().out
    assert "[calendar]" in out
    assert "20 只，不少于上一交易日的 20 只" in out


def test_gate_fetches_when_today_missing_one(tmp_path, monkeypatch, capsys):
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(19)])  # 缺 T19
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_today_file_missing(tmp_path, monkeypatch, capsys):
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_calendar_unavailable(tmp_path, monkeypatch, capsys):
    # 助手返回 None → 行为与改前相同 (日档齐全也照抓)
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, None)
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_day_files_empty(tmp_path, monkeypatch, capsys):
    # 当天/上一交易日都是空文件 (0 只) → covered 为空不跳
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    rc = mod.main()
    assert calls
    assert rc == 1


def test_gate_fetches_when_named_tickers_given(tmp_path, monkeypatch, capsys):
    # 点名标的 = 调用方明确要数据, 闸门不生效 (哪怕当日日档齐全)
    _use_calendar(monkeypatch, tmp_path, ["2026-11-24", "2026-11-25"])
    _write_ticker_day_csv(tmp_path / "summary_20261125.csv", [f"T{i}" for i in range(20)])
    _write_ticker_day_csv(tmp_path / "summary_20261124.csv", [f"T{i}" for i in range(20)])
    calls = _gate_setup(monkeypatch, tmp_path, "20261125")
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["T1"]}')
    rc = mod.main()
    assert calls == ["T1"]
    assert rc == 1
    assert "[calendar]" not in capsys.readouterr().out


# ---------- E. 替代源的标的价与换源 (2026-12-08, SZ3-085) ----------
# info 在盘后 / 夜盘 / 盘前把「最后一笔」换成那个时段的价、时间戳带时刻, 常规收盘价在 secondaryData;
# 06:07 CST 的正式班次正是美东盘后。全部离线: _nasdaq_get 换成桩, 不发请求、不写文件。

_CLOSE = {"lastSalePrice": "$142.55", "lastTradeTimestamp": "Closed at Mar 9, 2027 4:00 PM ET"}
_CBOE = {"timestamp": "2027-03-05 22:10:00", "data": {"close": 1.0, "iv30": 1.0, "options": [{"option": "x"}]}}


def _info(ts, price, secondary):
    return {"marketStatus": "stub", "primaryData": {"lastTradeTimestamp": ts, "lastSalePrice": price},
            "secondaryData": secondary}


def _secondary(price, day="Mar 9, 2027"):
    return {"lastSalePrice": price, "lastTradeTimestamp": f"Closed at {day} 4:00 PM ET"}


def _stub_nasdaq(monkeypatch, info, chain=None):
    def fake(url, params, timeout=40, retries=2):
        return info if url.endswith("/info") else {"table": {"rows": chain}}
    monkeypatch.setattr(mod, "_nasdaq_get", fake)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)   # info 取几次之间的间隔不等


def _stub_nasdaq_seq(monkeypatch, infos, chain):
    """info 按顺序一轮一个地给 (取几次就消耗几个), 期权链固定。"""
    pool = list(infos)

    def fake(url, params, timeout=40, retries=2):
        return pool.pop(0) if url.endswith("/info") else {"table": {"rows": chain}}
    monkeypatch.setattr(mod, "_nasdaq_get", fake)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)


def _stub_nasdaq_chain(monkeypatch, info, chain, last_trade=None):
    """info 固定; 期权链固定, 顶层带 lastTrade (None = 链里没有这一行)。"""
    def fake(url, params, timeout=40, retries=2):
        return info if url.endswith("/info") else {"lastTrade": last_trade, "table": {"rows": chain}}
    monkeypatch.setattr(mod, "_nasdaq_get", fake)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)


def _chain_rows(mids=None):
    """两个到期日 × 若干档行权价; 认购减认沽的中间价 = 142.55 − 行权价 (平价给的远期就是 142.55)。"""
    if mids is None:
        mids = {135.0: (8.10, 0.55), 140.0: (2.85, 0.30), 145.0: (0.40, 2.85)}
    rows = []
    for group in ("April 16, 2027", "June 18, 2027"):
        rows.append({"expirygroup": group})
        for strike, (call, put) in mids.items():
            rows.append({"strike": f"{strike:.2f}", "c_Bid": call - 0.10, "c_Ask": call + 0.10,
                         "c_Openinterest": "100", "c_Volume": "10", "p_Bid": put - 0.10, "p_Ask": put + 0.10,
                         "p_Openinterest": "200", "p_Volume": "20"})
    return rows


_GOOD = ("20270309", 142.55)      # info 正常时给的常规收盘 (链的平价远期也是它)
_GLITCH = ("20270309", 144.30)    # 接口偶发塞进 secondaryData 的错值: 一样标着 Closed at, 差 1.2%
_LAG_MIDS = {135.0: (10.10, 0.55), 140.0: (4.85, 0.30), 145.0: (2.40, 2.85)}   # 认购高 2.00: 远期 144.55, 离收盘价 1.38%
_FAR_MIDS = {140.0: (10.85, 0.30), 145.0: (8.40, 2.85), 150.0: (5.95, 5.40), 155.0: (3.50, 7.95)}   # 远期 150.55, 5.31%
_VOUCH = "LAST TRADE: $142.55 (AS OF MAR 9, 2027)"     # 链响应顶层自带的一行, 照真实格式写 (月份大写)


@pytest.mark.parametrize("ts, price, secondary, want", [
    ("Mar 9, 2027", "$142.55", None, _GOOD),                 # Closed: 只有日期, 常规收盘就在 primaryData
    ("Mar 9, 2027", "$142.55", _CLOSE, _GOOD),               # 同上, secondaryData 在也一样
    ("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE, _GOOD),    # 盘后 (06:07 班次的形态)
    ("Mar 9, 2027 11:20 PM ET", "$146.03", _CLOSE, _GOOD),   # 夜盘
    ("Mar 10, 2027 2:05 AM ET", "$144.80", _CLOSE, _GOOD),   # 夜盘过了零点: 归属上一个交易日
    ("Mar 10, 2027 4:05 AM ET", "$143.70", _CLOSE, _GOOD),   # 盘前
    ("Mar 10, 2027 9:30 AM ET", "$141.10", _CLOSE, ("20270310", 141.10)),    # 开盘那一分钟起算盘中
    ("Mar 10, 2027 10:15 AM ET", "$141.90", _CLOSE, ("20270310", 141.90)),   # 盘中: 当天的价, 不拿昨收
    ("Mar 10, 2027 12:00 PM ET", "$141.95", _CLOSE, ("20270310", 141.95)),   # 12:00 PM 是中午
    ("Mar 10, 2027 4:00 PM ET", "$143.00", _CLOSE, ("20270310", 143.00)),    # 收盘那一分钟还算盘中
    ("Mar 10, 2027 4:01 PM ET", "$143.05", _CLOSE, _GOOD),   # 收盘后一分钟起算盘后
    ("Mar 10, 2027 12:30 AM ET", "$144.90", _CLOSE, _GOOD),  # 12:30 AM 是凌晨
    ("Mar 17, 2027", "$139.40", None, ("20270317", 139.40)),  # 两位数的日
])
def test_nasdaq_underlying_regular_close(monkeypatch, ts, price, secondary, want):
    _stub_nasdaq(monkeypatch, _info(ts, price, secondary))
    assert mod.nasdaq_underlying("KLAC") == [want]


def test_nasdaq_underlying_after_hours_needs_secondary(monkeypatch):
    # 盘后的价不能当收盘价用: 没有 secondaryData, 每次都解析不出收盘价就报错 (use_fallback 接住, 留 Cboe 的)
    _stub_nasdaq(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", None))
    with pytest.raises(RuntimeError, match="都没拿到常规收盘价"):
        mod.nasdaq_underlying("KLAC")


def test_nasdaq_underlying_bad_price_raises(monkeypatch):
    _stub_nasdaq(monkeypatch, _info("Mar 9, 2027", "--", None))
    with pytest.raises(RuntimeError, match="没有常规时段的收盘价"):
        mod.nasdaq_underlying("KLAC")


def test_nasdaq_underlying_unknown_timestamp_every_time_raises(monkeypatch):
    _stub_nasdaq(monkeypatch, _info("2027-03-09T18:40:00-05:00", "$145.20", _CLOSE))
    with pytest.raises(RuntimeError, match="都没拿到常规收盘价"):
        mod.nasdaq_underlying("KLAC")


def test_nasdaq_underlying_lists_candidates_most_voted_first(monkeypatch):
    good = _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE)
    glitch = _info("Mar 9, 2027 6:40 PM ET", "$145.20", _secondary("$144.30"))
    odd = _info("not a timestamp", "$1", None)
    # 三次取样: 错值出现过就进候选、排在后面; 一次格式认不出不影响; 只有一个候选时就是一个
    for seq, want in (([good, glitch, good], [_GOOD, _GLITCH]), ([glitch, good, good], [_GOOD, _GLITCH]),
                      ([glitch, glitch, good], [_GLITCH, _GOOD]), ([good, odd, good], [_GOOD])):
        _stub_nasdaq_seq(monkeypatch, seq, _chain_rows())
        assert mod.nasdaq_underlying("KLAC") == want


def test_nasdaq_underlying_keeps_all_distinct_candidates(monkeypatch):
    infos = [_info("Mar 9, 2027 6:40 PM ET", "$145.20", _secondary(p)) for p in ("$142.55", "$144.30", "$143.10")]
    _stub_nasdaq_seq(monkeypatch, infos, _chain_rows())
    assert mod.nasdaq_underlying("KLAC") == [("20270309", 142.55), _GLITCH, ("20270309", 143.10)]


def test_nasdaq_chain_in_after_hours_built_on_regular_close(monkeypatch):
    _stub_nasdaq(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows())
    chain = mod.nasdaq_chain("KLAC")
    assert chain["_origin"] == {"source": "nasdaq_option_chain", "iv_type": "nasdaq_mid_iv_bandmean",
                                "session_date": "20270309"}
    assert chain["data"]["close"] == 142.55 and chain["data"]["iv30"] is None
    options = chain["data"]["options"]
    assert len(options) == 12 and {o["option"][:5].strip() for o in options} == {"KLAC"}
    assert all(o["iv"] > 0 for o in options)
    # 远期 = 收盘价 142.55, 落在 140 和 145 之间: 每档只用虚值那一边的中间价
    by_key = {(o["option"][-9], int(o["option"][-8:]) / 1000): o for o in options}
    assert by_key[("P", 140.0)]["bid"] == pytest.approx(0.20)
    assert by_key[("C", 145.0)]["bid"] == pytest.approx(0.30)


def test_nasdaq_chain_picks_candidate_nearest_to_parity_forward(monkeypatch):
    # 接口连续给错值 (2026-12-08 的 ASML 就是这样): 哪个是常规收盘价由期权链的平价远期 (142.55) 说了算
    glitch = _info("Mar 9, 2027 6:40 PM ET", "$145.20", _secondary("$144.30"))
    good = _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE)
    for seq in ([glitch, glitch, good], [glitch, good, glitch], [good, glitch, glitch]):
        _stub_nasdaq_seq(monkeypatch, seq, _chain_rows())
        assert mod.nasdaq_chain("KLAC")["data"]["close"] == 142.55


def test_nasdaq_chain_rejects_close_far_from_parity_forward(monkeypatch):
    # 候选里只有错值、离链的平价远期 1.8%: 不可信, 不出曲面
    off = _info("Mar 9, 2027 6:40 PM ET", "$145.20", _secondary("$145.12"))
    _stub_nasdaq(monkeypatch, off, _chain_rows())
    with pytest.raises(RuntimeError, match="离期权链平价远期"):
        mod.nasdaq_chain("KLAC")


def test_nasdaq_chain_rejects_close_of_another_session(monkeypatch):
    # 离远期最近的候选属于另一个交易日 (链是按多数候选的日期取的): 不要
    other = _info("Mar 9, 2027 6:40 PM ET", "$150.20", _secondary("$149.90"))
    good = _info("Mar 9, 2027 6:40 PM ET", "$145.20", _secondary("$142.55", day="Mar 10, 2027"))
    _stub_nasdaq_seq(monkeypatch, [other, other, good], _chain_rows())
    with pytest.raises(RuntimeError, match="不是 20270309, 不要"):
        mod.nasdaq_chain("KLAC")


# ---------- E2. 期权的收盘报价滞后于股价 (2026-12-16) ----------
# 收盘价离平价远期超过了 1%, 但链响应顶层自带的末笔 ('LAST TRADE: $x (AS OF <日期>)') 的日期和价格都对得上:
# 收盘价没错, 是冷门合约的收盘报价没跟上尾盘 —— 照用。背书对不上、或差得离谱, 照旧不要。


@pytest.mark.parametrize("text, want", [
    ("LAST TRADE: $132.66 (AS OF DEC 15, 2026)", ("20261215", 132.66)),       # 真实格式 (月份大写)
    ("LAST TRADE: $1,271.90 (AS OF DEC 15, 2026)", ("20261215", 1271.9)),      # 千分位
    ("LAST TRADE: $84.3 (AS OF Mar 9, 2027 4:00 PM ET)", ("20270309", 84.3)),  # 带时刻的也认日期
    ("LAST TRADE: $-- (AS OF DEC 15, 2026)", None),      # 价格不是数
    ("LAST TRADE: $132.66 (AS OF DEC 32, 2026)", None),  # 日期不是数
    ("LAST TRADE: $132.66", None),                       # 没有日期
    ("", None),
    (None, None),
])
def test_chain_last_trade_parses_header(text, want):
    assert mod._chain_last_trade({"lastTrade": text}) == want
    assert mod._chain_last_trade({}) is None


def test_nasdaq_chain_keeps_chain_when_last_trade_vouches_for_close(monkeypatch, capsys):
    # 2026-12-15 的 KLAC: 收盘价 132.66 是对的, 链的平价远期 134.41 (差 1.3%) —— 原先当错值扔掉、缺一期
    _stub_nasdaq_chain(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows(_LAG_MIDS), _VOUCH)
    chain = mod.nasdaq_chain("KLAC")
    assert chain["_origin"]["session_date"] == "20270309" and chain["data"]["close"] == 142.55
    assert len(chain["data"]["options"]) == 12 and all(o["iv"] > 0 for o in chain["data"]["options"])
    out = capsys.readouterr()
    assert ("  [fallback-lag] KLAC: 收盘价 142.55 离 2027-04-16 到期的平价远期 144.5500 差 1.38%, "
            "期权链自带的末笔对得上, 照用") in out.out
    assert out.err == ""


@pytest.mark.parametrize("last_trade", [
    None,                                                   # 链里没有这一行
    "LAST TRADE: $142.55 (AS OF MAR 10, 2027)",             # 归属日不是这一天
    "LAST TRADE: $143.90 (AS OF MAR 9, 2027)",              # 末笔价不是这个收盘价
    "LAST TRADE: $0 (AS OF MAR 9, 2027)",                   # 价格不是正数
    "garbage",                                              # 格式认不出
])
def test_nasdaq_chain_still_rejects_when_vouch_does_not_match(monkeypatch, capsys, last_trade):
    _stub_nasdaq_chain(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows(_LAG_MIDS), last_trade)
    with pytest.raises(RuntimeError, match="离期权链平价远期 144.55"):
        mod.nasdaq_chain("KLAC")
    out = capsys.readouterr()
    assert "fallback-lag" not in out.out and out.err == ""
    assert (mod.STORE / "rejected_nasdaq" / "KLAC_20270309.json.gz").exists()   # 拒绝的证据照旧留档


def test_nasdaq_chain_rejects_absurd_gap_even_with_vouch(monkeypatch, capsys):
    # 末笔背了书, 可远期比收盘价高了 5.31%: 不是报价滞后能解释的, 照旧不要
    _stub_nasdaq_chain(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows(_FAR_MIDS), _VOUCH)
    with pytest.raises(RuntimeError, match="离期权链平价远期 150.55"):
        mod.nasdaq_chain("KLAC")
    assert "fallback-lag" not in capsys.readouterr().out


def test_use_fallback_switches_when_chain_lags_but_last_trade_vouches(monkeypatch, capsys):
    _stub_nasdaq_chain(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows(_LAG_MIDS), _VOUCH)
    out = mod.use_fallback("KLAC", _CBOE, "20270309")
    assert out is not _CBOE and out["_origin"]["session_date"] == "20270309" and out["data"]["close"] == 142.55
    logged = capsys.readouterr()
    assert "[fallback-lag] KLAC" in logged.out and "改用 Nasdaq 期权链 (20270309)" in logged.out
    assert logged.err == ""


def test_use_fallback_switches_when_after_hours_chain_matches(monkeypatch, capsys):
    _stub_nasdaq(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows())
    out = mod.use_fallback("KLAC", _CBOE, "20270309")
    assert out is not _CBOE and out["_origin"]["session_date"] == "20270309"
    logged = capsys.readouterr()
    assert "改用 Nasdaq" in logged.out and logged.err == ""   # 2026-12-08 起走 stdout, 和逐标的的那行挨着


def test_use_fallback_keeps_cboe_when_nasdaq_session_differs(monkeypatch, capsys):
    next_day = _secondary("$141.90", day="Mar 10, 2027")
    _stub_nasdaq(monkeypatch, _info("Mar 10, 2027 6:40 PM ET", "$145.20", next_day), _chain_rows())
    assert mod.use_fallback("KLAC", _CBOE, "20270309") is _CBOE   # Nasdaq 已到 3-10, 期望 3-09: 不换
    assert "不换" in capsys.readouterr().out


def test_use_fallback_keeps_cboe_when_nasdaq_fails(monkeypatch, capsys):
    _stub_nasdaq(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", None), _chain_rows())   # 没有常规收盘
    assert mod.use_fallback("KLAC", _CBOE, "20270309") is _CBOE
    assert "Nasdaq 没取到" in capsys.readouterr().out


# ---------- E3. 没取到期望那一期时，告警末行怎么说 (2026-12-16) ----------
# 06:13 的告警末行写「KLAC 停在 20261123」，被读成数据停在 11-23：停的只是 Cboe 的文件，
# 这只一直走替代源、表里到前一个交易日。末行改成三件事分开写：缺哪一期、为什么没换成替代源、表里到哪一天。


@pytest.mark.parametrize("stub, expected, want", [
    ("rejected", "20270309", "Nasdaq 没取到: info 的收盘价 142.55 离期权链平价远期 144.5500 超过 1%, 不可信"),
    ("next_day", "20270309", "Nasdaq 的归属日是 20270310, 不是 20270309"),
    ("long", "20270309", "Nasdaq 没取到: " + "x" * 120),     # 报错原文只带前 120 个字符
])
def test_use_fallback_records_why_it_kept_cboe(monkeypatch, capsys, stub, expected, want):
    notes = {}
    if stub == "rejected":                 # 收盘价离平价远期 1.38%, 链里没有末笔: 照旧拒绝
        _stub_nasdaq_chain(monkeypatch, _info("Mar 9, 2027 6:40 PM ET", "$145.20", _CLOSE), _chain_rows(_LAG_MIDS))
    elif stub == "next_day":               # Nasdaq 已经跨到下一个交易日
        _stub_nasdaq(monkeypatch, _info("Mar 10, 2027 6:40 PM ET", "$145.20", _secondary("$141.90", day="Mar 10, 2027")),
                     _chain_rows())
    else:
        def boom(ticker):
            raise RuntimeError(f"{ticker} " + "x" * 300)
        monkeypatch.setattr(mod, "nasdaq_chain", boom)
    assert mod.use_fallback("KLAC", _CBOE, expected, notes) is _CBOE
    assert notes == {"KLAC": want}
    assert set(_CBOE) == {"timestamp", "data"}      # 留 Cboe 的那份原样不动（它还要进原始档），原因不往里塞


def test_describe_missing_separates_file_date_reason_and_where_the_table_stops(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "STORE", tmp_path)
    notes = {"KLAC": "Nasdaq 没取到: info 的收盘价 132.66 离期权链平价远期 134.4091 超过 1%, 不可信"}
    head = "KLAC: 20261215 这一期没取到 (Cboe 文件停在 20261123, 替代源没换成: " + notes["KLAC"] + "); "
    assert mod.describe_missing("KLAC", "20261123", "20261215", notes) == head + "表里没有这一只"      # 累计表还没有
    mod.append_cumulative([_row(snapshot_date="20261211", ticker="KLAC"), _row(snapshot_date="20261214", ticker="KLAC"),
                           _row(snapshot_date="20261215", ticker="AMAT")], tmp_path / "iv_surface_summary.csv")
    assert mod.describe_missing("KLAC", "20261123", "20261215", notes) == head + "表里到 20261214"     # 只看这一只自己的
    assert mod.describe_missing("RUT", "", "20261215", {}) == (
        "RUT: 20261215 这一期没取到 (Cboe 文件停在 认不出日期, 替代源没换成: 原因见日志); 表里没有这一只")


def test_main_missing_line_tells_which_session_why_and_where_the_table_stops(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path, "20261125", stale={"RUT"})
    mod.append_cumulative([_row(snapshot_date="20261124", ticker="RUT")], tmp_path / "iv_surface_summary.csv")
    why = "Nasdaq 没取到: info 的收盘价 100.0 离期权链平价远期 101.5 超过 1%, 不可信"

    def stub(ticker, payload, expected, notes=None):
        if notes is not None:
            notes[ticker] = why
        return payload
    monkeypatch.setattr(mod, "use_fallback", stub)
    assert mod.main() == 1
    assert capsys.readouterr().out.strip().split("\n")[-1] == (
        "missing tickers (1): RUT｜RUT: 20261125 这一期没取到 (Cboe 文件停在 20261120, 替代源没换成: "
        + why + "); 表里到 20261124")


# ---------- F. 和日线脚本共用的那一层 (cboe_fetch, 2026-12-08 对齐) ----------
# 以前日线脚本有的规矩这里没有：限流退避、被拖慢时不干等、交易日过滤。现在两边共用 cboe_fetch.py。
# cf 是脚本加载时 import 进来的那一份（和脚本同一个目录）。

cf = sys.modules["cboe_fetch"]
IV_GOOD = b'{"timestamp": "2026-11-25 22:10:00", "data": {"close": 1.0, "options": [{"option": "x"}]}}'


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


class _Trickle(_Resp):
    """把一份文件拖慢了给：每读一块给 piece 字节、假时钟往前走 1 秒（piece=1024 就是 1 KB/s）。"""

    def __init__(self, body: bytes, piece: int, clock: dict):
        super().__init__(body)
        self._piece, self._clock = piece, clock

    def read(self, n=None):
        self._clock["now"] += 1.0
        out, self._body = self._body[:self._piece], self._body[self._piece:]
        return out


def _http_error(code, retry_after=None):
    hdrs = email.message.Message()
    if retry_after:
        hdrs["Retry-After"] = retry_after
    return urllib.error.HTTPError("https://example.invalid/x.json", code, "x", hdrs, None)


def _stub_upstream(monkeypatch, outcomes):
    """outcomes 依次是每次请求的结果：bytes = 响应体，异常 = 抛出；用完后重复最后一个。返回请求过的地址。"""
    calls = []

    def fake_urlopen(req, timeout=None):
        calls.append(req.full_url)
        outcome = outcomes[min(len(calls) - 1, len(outcomes) - 1)]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome if isinstance(outcome, _Resp) else _Resp(outcome)   # _Trickle 也是响应

    monkeypatch.setattr(cf.urllib.request, "urlopen", fake_urlopen)
    return calls


def _no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(time, "sleep", sleeps.append)
    return sleeps


def _fetcher():
    return cf.Fetcher(cf.RetryBudget(1000), log=lambda *a, **k: None)


def _fake_clock(monkeypatch, start=1000.0):
    clock = {"now": start}
    monkeypatch.setattr(time, "monotonic", lambda: clock["now"])
    return clock


def test_fetch_chain_retries_429_with_backoff(monkeypatch):
    # 12-04、12-07 两天的 06:07 班次 RUT 都被 429：原先隔 2 秒重试一次就放弃，现在等 15 / 30 / 60 / 60 秒
    calls = _stub_upstream(monkeypatch, [_http_error(429), _http_error(429), IV_GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_chain("RUT", fetcher=_fetcher())["data"]["options"]
    assert [c.rsplit("/", 1)[-1] for c in calls] == ["_RUT.json"] * 3   # 指数先试带下划线的正名
    assert sleeps == [15, 30]


def test_fetch_chain_waits_out_origin_403_and_then_bare_name_fails_fast(monkeypatch):
    # 源站一时拒掉的 403（正文 AccessDenied）按限流等 15 秒；别的 403 还是快试两次就换下一个写法
    denied = urllib.error.HTTPError("https://example.invalid/x.json", 403, "Forbidden",
                                    email.message.Message(), io.BytesIO(b"<Error><Code>AccessDenied</Code></Error>"))
    calls = _stub_upstream(monkeypatch, [denied, _http_error(403), _http_error(403), _http_error(403), IV_GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_chain("RUT", fetcher=_fetcher())["data"]["options"]
    assert [c.rsplit("/", 1)[-1] for c in calls] == ["_RUT.json"] * 3 + ["RUT.json"] * 2
    assert sleeps == [15, 4, 2]           # _RUT：等 15 秒后换成了别的 403，已是第 2 次尝试、再等 4 秒就放弃 → 改试裸名：2 秒后取到


def test_fetch_chain_gives_up_when_cboe_trickles(monkeypatch):
    # 1 KB/s 地给（限流时的样子，白天点名重跑就是这样卡住的）：收了 15 秒平均还不到 4 KB/s → 这一次不要了，只再试一次
    clock = _fake_clock(monkeypatch)
    calls = _stub_upstream(monkeypatch, [_Trickle(b"x" * (200 * 1024) + IV_GOOD, 1024, clock)])
    sleeps = _no_sleep(monkeypatch)
    with pytest.raises(RuntimeError, match="all variants failed for NVDA: 第一个字节到了以后收了 15 秒.*Cboe 在拖慢"):
        mod.fetch_chain("NVDA", fetcher=_fetcher())
    assert len(calls) == 2 and sleeps == [15]


def test_fetch_chain_passes_the_abort_signal_to_the_caller(monkeypatch):
    # 连着第二只都因拖慢失败：整班停下的信号原样往上传，指数也不再试别的写法
    clock = _fake_clock(monkeypatch)
    calls = _stub_upstream(monkeypatch, [_Trickle(b"x" * (200 * 1024) + IV_GOOD, 1024, clock)])
    _no_sleep(monkeypatch)
    fetcher = _fetcher()
    with pytest.raises(RuntimeError, match="拖慢"):
        mod.fetch_chain("SPY", fetcher=fetcher)
    with pytest.raises(cf.AbortRun, match="fetch aborted for _RUT: .*整班停下"):
        mod.fetch_chain("RUT", fetcher=fetcher)
    assert [c.rsplit("/", 1)[-1] for c in calls] == ["SPY.json"] * 2 + ["_RUT.json"] * 2


def test_fetch_chain_empty_options_is_retried(monkeypatch):
    calls = _stub_upstream(monkeypatch, [b'{"timestamp": "x", "data": {"options": []}}', IV_GOOD])
    sleeps = _no_sleep(monkeypatch)
    assert mod.fetch_chain("SPY", fetcher=_fetcher())["data"]["options"]
    assert len(calls) == 2 and sleeps == [15]


def test_us_trade_date_moves_weekend_and_holiday_dates_to_the_prior_session(tmp_path, monkeypatch):
    # 日历：11-20、11-23～11-25、11-27 开市（11-26 感恩节、周末休市）
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    assert mod.us_trade_date("2026-11-23 02:53:17") == "20261120"    # UTC 周一凌晨 → 自然日规则是周日 11-22 → 周五
    assert mod.us_trade_date("2026-11-21 23:02:00") == "20261120"    # UTC 周六晚 → 周六 → 周五（11-07 周六那期就是这么来的）
    assert mod.us_trade_date("2026-11-27 01:04:00") == "20261125"    # 凌晨 → 感恩节 11-26 → 前一个交易日
    assert mod.us_trade_date("2026-11-27 22:10:00") == "20261127"    # 交易日照旧
    assert mod.us_trade_date("1999-12-31 22:00:00") == "19991231"    # 日历范围外的日子原样保留


def test_us_trade_date_keeps_the_natural_rule_when_calendar_unavailable():
    # autouse fixture 已把日历指到不存在路径
    assert mod.us_trade_date("2026-11-22 23:00:00") == "20261122"


def _cum_rows(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def test_append_cumulative_drops_snapshots_dated_on_non_trading_days(tmp_path, monkeypatch, capsys):
    p = tmp_path / "cum.csv"
    mod.append_cumulative([_row(snapshot_date="20261120", ticker="A"), _row(snapshot_date="20261120", ticker="B", tenor_bucket="60"),
                           _row(snapshot_date="20261122", ticker="A")], p)       # 日历关着时先写进去（改前的脚本就是这么写的）
    assert len(_cum_rows(p)) == 3
    _use_calendar(monkeypatch, tmp_path, *THANKSGIVING_CAL)
    mod.append_cumulative([_row(snapshot_date="20261123", ticker="A"), _row(snapshot_date="20261121", ticker="C")], p)
    assert sorted(r["snapshot_date"] + r["ticker"] for r in _cum_rows(p)) == ["20261120A", "20261120B", "20261123A"]
    assert "累计表丢掉 2 行不在美股交易日上的快照" in capsys.readouterr().out   # 表里原有的一行 + 这次的一行


def test_append_cumulative_keeps_everything_when_calendar_cannot_tell(tmp_path, capsys):
    p = tmp_path / "cum.csv"
    mod.append_cumulative([_row(snapshot_date="20261122", ticker="A")], p)
    assert len(_cum_rows(p)) == 1
    assert "丢掉" not in capsys.readouterr().out


# ---------- G. main()：期望交易日缺一只就告警、整班停下 (2026-12-08) ----------

def _opt(ticker, cp):
    return {"option": f"{ticker:<6}270219{cp}00035000", "iv": 0.3, "delta": 0.5 if cp == "C" else -0.5,
            "open_interest": 10, "volume": 1}


def _chain(ticker, ts):
    return {"timestamp": ts, "data": {"close": 100.0, "iv30": 25.0, "options": [_opt(ticker, "C"), _opt(ticker, "P")]}}


def _main_setup(monkeypatch, tmp_path, cal_value, stale=(), fail=(), abort_at=None):
    """main() 公共布置：STORE、日历助手、sleep、点名三只；fetch_chain 换成桩 —— stale 里的回 11-20 的旧链，
    fail 里的请求失败，abort_at 那一只抛整班停下的信号。替代源另有一节测，这里不换。"""
    monkeypatch.setattr(mod, "STORE", tmp_path)
    monkeypatch.setattr(mod, "calendar_expected_us_trade_date",
                        (lambda *a, **k: cal_value) if cal_value else (lambda *a, **k: None))
    monkeypatch.setattr(mod, "use_fallback", lambda ticker, payload, expected, notes=None: payload)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setattr(mod, "print_run_header", lambda: ("2026-11-25T22:07:00Z", "20261125"))   # 期望交易日钉死，不看跑测试的时刻
    monkeypatch.setenv("FMDATA_PARAMS", '{"tickers": ["SPY", "QQQ", "RUT"]}')

    def stub(ticker, timeout=60, fetcher=None):
        if ticker == abort_at:
            raise cf.AbortRun(f"fetch aborted for {ticker}: 收了 15 秒只到 16 KB（连续 2 只都这样，整班停下）")
        if ticker in fail:
            raise RuntimeError(f"all variants failed for {ticker}: HTTPError: HTTP Error 403: Forbidden")
        if ticker in stale:
            return _chain(ticker, "2026-11-20 22:10:00")
        return _chain(ticker, "2026-11-25 22:10:00")

    monkeypatch.setattr(mod, "fetch_chain", stub)


def test_main_exits_zero_when_every_ticker_has_the_expected_session(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path, "20261125")
    assert mod.main() == 0
    captured = capsys.readouterr()
    assert captured.err == ""                                   # 全在 stdout（cron 告警截的是合并日志的末尾）
    assert "tickers_ok=3/3 fresh=3 stale=0 fallback=0" in captured.out
    assert "missing tickers" not in captured.out
    assert (tmp_path / "summary_20261125.csv").exists() and (tmp_path / "iv_surface_summary.csv").exists()
    assert (tmp_path / "raw" / "SPY_20261125.json.gz").exists()


def test_main_alerts_when_one_ticker_is_stale(tmp_path, monkeypatch, capsys):
    # 原先「失败超过 20% 才告警」：Cboe 停更又换不了源的那一只不吭声，12-04、12-07 的缺口就这样悄悄过去
    _main_setup(monkeypatch, tmp_path, "20261125", stale={"RUT"})
    assert mod.main() == 1
    lines = capsys.readouterr().out.strip().split("\n")
    assert "tickers_ok=3/3 fresh=2 stale=1 fallback=0" in lines[-2]
    assert lines[-1] == ("missing tickers (1): RUT｜RUT: 20261125 这一期没取到 (Cboe 文件停在 20261120, "
                         "替代源没换成: 原因见日志); 表里到 20261120")     # 留的是 Cboe 11-20 那份旧链，表里这只也只到 11-20


def test_main_counts_request_failures_as_missing(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path, "20261125", fail={"QQQ"})
    assert mod.main() == 1
    assert capsys.readouterr().out.strip().split("\n")[-1] == "missing tickers (1): QQQ｜请求失败"


def test_main_keeps_the_old_rule_when_calendar_unavailable(tmp_path, monkeypatch, capsys):
    # 日历不可用：期望日本身就算不准，照旧只看请求失败的比例（一只停更不告警）
    _main_setup(monkeypatch, tmp_path, None, stale={"RUT"})
    mod.append_cumulative([_row(snapshot_date="20261124", ticker="RUT")], tmp_path / "iv_surface_summary.csv")
    assert mod.main() == 0
    out = capsys.readouterr().out
    # 日志里照样列出来，只是不告警。停的只是 Cboe 的文件 (11-20)，表里这只到 11-24 —— 12-16 06:13 的告警就是这个样子
    assert ("missing tickers (1): RUT｜RUT: 20261125 这一期没取到 (Cboe 文件停在 20261120, 替代源没换成: "
            "原因见日志); 表里到 20261124") in out


def test_main_returns_error_when_the_run_is_aborted(tmp_path, monkeypatch, capsys):
    _main_setup(monkeypatch, tmp_path, "20261125", abort_at="QQQ")
    assert mod.main() == 1
    out = capsys.readouterr().out
    lines = out.strip().split("\n")
    assert "没轮到的 1 只等下一班" in out
    assert "tickers_ok=1/3 fresh=1 stale=0 fallback=0 not_tried=1" in lines[-2]
    assert lines[-1] == "missing tickers (2): QQQ, RUT｜请求失败｜整班停下，另有 1 只没轮到"
    assert (tmp_path / "raw" / "RUT_20261125.json.gz").exists() is False   # 没轮到的不写


def test_retry_only_missing_merge_and_preserve(tmp_path, monkeypatch):
    _main_setup(monkeypatch, tmp_path, "20261125", fail={"QQQ"})
    assert mod.main() == 1
    monkeypatch.setenv("GVRM_RETRY_MISSING", "1")
    day = tmp_path / "summary_20261125.csv"
    cumulative = tmp_path / "iv_surface_summary.csv"
    before = [p.read_bytes() for p in (day, cumulative)]
    _main_setup(monkeypatch, tmp_path, "20261125", stale={"QQQ"})
    assert mod.main() == 1
    assert before == [p.read_bytes() for p in (day, cumulative)]
    _main_setup(monkeypatch, tmp_path, "20261125", fail={"SPY", "RUT"})
    assert mod.main() == 0
    for p in (day, cumulative):
        assert mod.day_summary_tickers(p) == {"SPY", "QQQ", "RUT"}
    monkeypatch.setattr(mod, "fetch_chain", lambda *a, **k: pytest.fail("unexpected fetch"))
    assert mod.main() == 0
