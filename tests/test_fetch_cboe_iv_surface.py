"""fetch_cboe_iv_surface 防缺陷逻辑离线单元测试 (sz3027, 2026-11-26)。

覆盖: stale 判定 (新/旧时戳)、日档防冲 (现有行更多不覆盖 / 更少或相等覆盖)、
raw 防冲 (已存在不覆盖 / 不存在才写)、运行头一行。
全离线: 不触 fetch_chain / main, 不发网络请求, 不写生产数据目录。
2026-11-27 增: 交易日历跳过 — expected 归属日优先取日历 (含提前收盘/naive/不可用
回退), main() 闸门按「当日日汇总 ⊇ 上一交易日」跳过休市日与重复运行, 不调上游。
"""
import csv
import datetime as dt
import gzip
import importlib.util
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPT = Path(os.environ.get("CBOE_IV_SCRIPT") or "/data/fmdata/store/scripts/fetch_cboe_iv_surface.py")

_spec = importlib.util.spec_from_file_location("fetch_cboe_iv_surface", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义, __main__ 保护, 无副作用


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
    out = capsys.readouterr().out.strip()
    assert out.startswith("=== run_start=")
    assert out.endswith(" ===")
    assert f"expected_us_trade_date={expected}" in out
    # run_start 为 UTC ISO 形态, 且与 expected 同源 (us_trade_date 能解析)
    assert "T" in run_start
    assert mod.us_trade_date(run_start) == expected
    assert out.count("\n") == 0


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


def test_cal_unavailable_notice_once_on_stderr(tmp_path, monkeypatch, capsys):
    now = dt.datetime(2026, 11, 26, 14, 0, tzinfo=dt.timezone.utc)
    assert mod.calendar_expected_us_trade_date(now) is None
    assert mod.calendar_expected_us_trade_date(now) is None
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.count("[calendar] 交易日历不可用，按原逻辑执行") == 1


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

    def stub_fetch_chain(ticker, timeout=60, retries=2):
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


def _chain_rows():
    """两个到期日 × 三档行权价; 认购减认沽的中间价 = 142.55 − 行权价 (平价给的远期就是 142.55)。"""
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
