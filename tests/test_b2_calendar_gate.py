"""B2 任务一/任务二离线测试：港股日线与 GVRM 刷新的休市跳过。

不联网、不 POST fmdata；上游调用全部换成进程内桩（任务一）或指向 127.0.0.1:9
死端口代理（任务二，越过闸门即刻 URLError）。日历用 §1 小日历。
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

# 脚本目录（R1）：B2_SCRIPTS_DIR 显式指定优先；stage 布局（脚本与 tests 同一顶层，
# 顶层下直接有 gvrm_refresh_recipes.py）用顶层；生产布局（/data/fmdata/tests/ 对
# /data/fmdata/scripts/）顶层没有脚本文件，退回顶层下的 scripts/ 子目录。
_top = Path(__file__).resolve().parents[1]
_scripts_dir = (Path(os.environ["B2_SCRIPTS_DIR"]) if os.environ.get("B2_SCRIPTS_DIR")
                else _top if (_top / "gvrm_refresh_recipes.py").is_file()
                else _top / "scripts")
if str(_scripts_dir) not in sys.path:
    sys.path.insert(0, str(_scripts_dir))

import fetch_hk_daily_incremental as hkmod  # noqa: E402

GVRM_SCRIPT = _scripts_dir / "gvrm_refresh_recipes.py"

# §1 小日历（任务一用原样；任务二的用例需覆盖到 11-28 之后，用 §5.1 说明里
# 语义一致的扩展版 SMALL_CAL_GVRM，见该常量处的注释）
SMALL_CAL = """market,date,early_close
A_SHARE,2026-11-24,0
A_SHARE,2026-11-25,0
A_SHARE,2026-11-26,0
A_SHARE,2026-11-27,0
HK,2026-11-24,0
HK,2026-11-25,0
HK,2026-11-27,0
US,2026-11-24,0
US,2026-11-25,0
"""

# 任务二专用：在 §1 小日历基础上给 A_SHARE/HK 各补一行 2026-11-30（开市）。
# §1 日历三个市场的覆盖都止于 11-27，"11-28（周六）两边都休市"按 trade_calendar
# 的语义（覆盖范围外返回 None 而非 False）测不出休市跳过；补 11-30 后 11-28
# 落在覆盖内且未列出，is_trading_day 才是 False，闸门才能触发。
SMALL_CAL_GVRM = """market,date,early_close
A_SHARE,2026-11-24,0
A_SHARE,2026-11-25,0
A_SHARE,2026-11-26,0
A_SHARE,2026-11-27,0
A_SHARE,2026-11-30,0
HK,2026-11-24,0
HK,2026-11-25,0
HK,2026-11-27,0
HK,2026-11-30,0
US,2026-11-24,0
US,2026-11-25,0
"""

CSV_HEADER = "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount\n"


@pytest.fixture(autouse=True)
def _clean_calendar_state():
    hkmod.trade_calendar.reload()
    hkmod._CAL_NOTICE_PRINTED = False
    yield
    hkmod.trade_calendar.reload()
    hkmod._CAL_NOTICE_PRINTED = False


def set_calendar(tmp_path, monkeypatch, text=SMALL_CAL):
    cal = tmp_path / "trading_calendar_small.csv"
    cal.write_text(text, encoding="utf-8")
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(cal))
    hkmod.trade_calendar.reload()
    return cal


def write_store_csv(path, last_date):
    """港股小表，表头照生产；last_date 取 '20261124' / '20261125' / '20261127'。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [CSV_HEADER,
            "00700.HK,20261124,300,310,295,305,300,5,1.67,1000000,305000000\n"]
    if last_date >= "20261125":
        rows.append("00700.HK,20261125,305,315,300,312,305,7,2.3,1100000,343200000\n")
    if last_date >= "20261127":
        rows.append("00700.HK,20261127,312,320,308,318,312,6,1.92,1200000,381600000\n")
    path.write_text("".join(rows), encoding="utf-8")
    return path


def make_stub(calls):
    """fetch_bars 桩：记录调用；13 棒 >=12，最晚 2026-11-27；落在小日历港股
    覆盖段（11-24..11-27）里的日期只有 24/25/27，都是开市日。"""
    dates = ["2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12", "2026-11-13",
             "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20",
             "2026-11-24", "2026-11-25", "2026-11-27"]

    def stub(sym):
        calls.append(sym)
        return "stub-src", [{"date": d, "open": 300.0, "high": 310.0, "low": 295.0,
                             "close": 305.0, "vol": 1000000.0, "amount": 305000000.0}
                            for d in dates]
    return stub


# ---------------- 任务一：fetch_hk_daily_incremental ----------------

def test_expected_hk_session_values(tmp_path, monkeypatch):
    set_calendar(tmp_path, monkeypatch)
    now = datetime(2026, 11, 26, 10, 0, tzinfo=timezone.utc)   # 26 号港股休市
    assert hkmod.calendar_expected_hk_session(now) == "2026-11-25"
    now = datetime(2026, 11, 27, 9, 0, tzinfo=timezone.utc)    # 27 号 17:00 HK，已收盘
    assert hkmod.calendar_expected_hk_session(now) == "2026-11-27"


def test_skip_when_caught_up(tmp_path, monkeypatch, capsys):
    set_calendar(tmp_path, monkeypatch)
    store = tmp_path / "store"
    f = write_store_csv(store / "overseas" / "tencent_hk_daily.csv", "20261125")
    before = f.read_bytes()
    calls = []
    monkeypatch.setattr(hkmod, "fetch_bars", make_stub(calls))
    res = hkmod.process_file(store, "overseas/tencent_hk_daily.csv", ["hk00700"],
                             "2026-11-26", False, False, "2026-11-25")
    err = capsys.readouterr().err
    assert calls == []                                   # 桩没被调
    assert res["appended"] == 0
    assert res["calendar_skipped"] == ["00700.HK"]
    assert "[calendar] 00700.HK" in err
    assert f.read_bytes() == before                      # 文件字节不变（没写盘）


def test_append_missing_session(tmp_path, monkeypatch, capsys):
    set_calendar(tmp_path, monkeypatch)
    store = tmp_path / "store"
    f = write_store_csv(store / "overseas" / "tencent_hk_daily.csv", "20261124")
    calls = []
    monkeypatch.setattr(hkmod, "fetch_bars", make_stub(calls))
    res = hkmod.process_file(store, "overseas/tencent_hk_daily.csv", ["hk00700"],
                             "2026-11-26", False, False, "2026-11-25")
    out = f.read_text(encoding="utf-8")
    assert len(calls) == 1                               # 桩被调 1 次
    assert res["appended"] == 1
    assert res["new"] == ["00700.HK:20261125"]           # 恰好追加 11-25 一根
    assert res["calendar_skipped"] == []
    assert "00700.HK,20261125," in out


def test_empty_expected_session_behaves_as_before(tmp_path, monkeypatch):
    set_calendar(tmp_path, monkeypatch)
    store = tmp_path / "store"
    f = write_store_csv(store / "overseas" / "tencent_hk_daily.csv", "20261124")
    calls = []
    monkeypatch.setattr(hkmod, "fetch_bars", make_stub(calls))
    res = hkmod.process_file(store, "overseas/tencent_hk_daily.csv", ["hk00700"],
                             "2026-11-26", False, False, "")
    assert len(calls) == 1                               # 桩被调（等同日历不可用路径）
    assert res["appended"] == 1
    assert res["new"] == ["00700.HK:20261125"]
    assert res["calendar_skipped"] == []
    assert "00700.HK,20261125," in f.read_text(encoding="utf-8")


def test_calendar_unavailable_notice_once(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("TRADING_CALENDAR_CSV", str(tmp_path / "no-such-calendar.csv"))
    hkmod.trade_calendar.reload()
    hkmod._CAL_NOTICE_PRINTED = False
    now = datetime(2026, 11, 27, 9, 0, tzinfo=timezone.utc)
    assert hkmod.calendar_expected_hk_session(now) is None
    assert hkmod.calendar_expected_hk_session(now) is None
    err = capsys.readouterr().err
    assert err.count("[calendar] 交易日历不可用") == 1    # 连调两次只提示一次


def test_main_dry_run_calendar_skip(tmp_path, monkeypatch, capsys):
    set_calendar(tmp_path, monkeypatch)
    store = tmp_path / "store"
    # main() 在 --symbols hk00700 下会同时处理 daily 与 batch 两个文件（FILE_MAP），
    # 两个都要放好，否则第二个 process_file 直接 FileNotFoundError
    write_store_csv(store / "overseas" / "tencent_hk_daily.csv", "20261127")
    write_store_csv(store / "overseas" / "tencent_hk_daily_batch.csv", "20261127")
    calls = []
    monkeypatch.setattr(hkmod, "fetch_bars", make_stub(calls))
    monkeypatch.setattr(hkmod, "_acquire_single_instance", lambda p: None)  # 别碰生产锁
    monkeypatch.setattr(hkmod, "calendar_expected_hk_session", lambda now=None: "2026-11-27")
    monkeypatch.setattr(sys, "argv",
                        ["x", "--dry-run", "--symbols", "hk00700", "--store-dir", str(store)])
    hkmod.main()
    out = capsys.readouterr().out
    assert calls == []                                   # 不调桩
    summary = json.loads(out.splitlines()[0])
    assert len(summary) == 2
    for item in summary:
        assert item["calendar_skipped"] == ["00700.HK"]
        assert item["appended_would"] == 0


# ---------------- 任务二：gvrm_refresh_recipes（subprocess） ----------------

def run_gvrm(env_extra, args=()):
    """按 §5.1 的环境变量组跑暂存目录里的 gvrm_refresh_recipes.py。
    代理指向 127.0.0.1:9（本机无人听）且不设 no_proxy：一旦越过休市闸门，
    三个 POST 经代理立刻 URLError、退出码 1，请求到不了本机 fmdata。"""
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "FMDATA_ADMIN_KEY": "dummy-not-a-key",
        "http_proxy": "http://127.0.0.1:9",
        "https_proxy": "http://127.0.0.1:9",
    }
    env.update(env_extra)
    return subprocess.run([sys.executable, "-B", str(GVRM_SCRIPT), *args],
                          capture_output=True, text=True, env=env, timeout=120)


def test_gvrm_skip_both_closed(tmp_path):
    cal = tmp_path / "cal.csv"
    cal.write_text(SMALL_CAL_GVRM, encoding="utf-8")
    p = run_gvrm({"TRADING_CALENDAR_CSV": str(cal), "GVRM_REFRESH_TODAY": "2026-11-28"})
    assert p.returncode == 0
    assert "[calendar]" in p.stdout
    assert "不调上游" in p.stdout
    assert p.stderr == ""


def test_gvrm_no_skip_one_market_open(tmp_path):
    cal = tmp_path / "cal.csv"
    cal.write_text(SMALL_CAL_GVRM, encoding="utf-8")     # 11-26 A 股开市、港股休市
    p = run_gvrm({"TRADING_CALENDAR_CSV": str(cal), "GVRM_REFRESH_TODAY": "2026-11-26"})
    assert p.returncode == 1
    assert "failed: URLError" in p.stderr
    assert "[calendar]" not in p.stdout


def test_gvrm_force_bypasses_gate(tmp_path):
    cal = tmp_path / "cal.csv"
    cal.write_text(SMALL_CAL_GVRM, encoding="utf-8")
    p = run_gvrm({"TRADING_CALENDAR_CSV": str(cal), "GVRM_REFRESH_TODAY": "2026-11-28"},
                 args=("--force",))
    assert p.returncode == 1
    assert "failed: URLError" in p.stderr
    assert "[calendar]" not in p.stdout


def test_gvrm_no_skip_when_calendar_unavailable(tmp_path):
    p = run_gvrm({"TRADING_CALENDAR_CSV": str(tmp_path / "no-such-calendar.csv"),
                  "GVRM_REFRESH_TODAY": "2026-11-28"})
    assert p.returncode == 1
    assert "failed: URLError" in p.stderr
    assert "[calendar]" not in p.stdout


def test_gvrm_skip_real_calendar_national_day():
    # 真实日历（不设 TRADING_CALENDAR_CSV）：2026-10-01 国庆 A 股、港股都休市 → 跳过
    p = run_gvrm({"GVRM_REFRESH_TODAY": "2026-10-01"})
    assert p.returncode == 0
    assert "[calendar]" in p.stdout
    assert "不调上游" in p.stdout
