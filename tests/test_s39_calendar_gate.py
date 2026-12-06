"""SZ3-039 离线测试：A 股抓取脚本与 fmdata 治理刷新的休市跳过。

不联网、不调真实上游、不碰生产数据：上游全部换成进程内桩，产出路径指到 tmp_path，日历换成小日历。
主流程测试用「固定时钟」：把脚本模块里的 datetime 换成 now 固定的子类，真实的日历判断照跑。
"""
import importlib.util
import os
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]   # 生产布局 = /data/fmdata；隔离副本布局同形
sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
import trade_calendar  # noqa: E402

CST = timezone(timedelta(hours=8))

# 小日历：11-24(二)～11-27(五)、11-30(一) 开市；11-28(六)、11-29(日) 休市
SMALL_CAL = """market,date,early_close
A_SHARE,2026-11-24,0
A_SHARE,2026-11-25,0
A_SHARE,2026-11-26,0
A_SHARE,2026-11-27,0
A_SHARE,2026-11-30,0
HK,2026-11-27,0
US,2026-11-27,0
"""
# 小日历：国庆。9-30(三)之后下一个交易日是 10-09(五)
HOLIDAY_CAL = """market,date,early_close
A_SHARE,2026-09-29,0
A_SHARE,2026-09-30,0
A_SHARE,2026-10-09,0
HK,2026-09-30,0
US,2026-09-30,0
"""


def load(name, rel):
    """按文件路径导入脚本（文件名带连字符、各测试要全新模块对象时都能用）。"""
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def set_calendar(monkeypatch, text):
    """换小日历：写临时文件 → 改环境变量 → 重载模块缓存。text=None 表示日历文件不存在。"""
    if text is None:
        monkeypatch.setenv("TRADING_CALENDAR_CSV", "/nonexistent/trading_calendar.csv")
    else:
        p = Path(tempfile.mkdtemp()) / "trading_calendar_small.csv"
        p.write_text(text, encoding="utf-8")
        monkeypatch.setenv("TRADING_CALENDAR_CSV", str(p))
    trade_calendar.reload()


def freeze(monkeypatch, mod, when):
    """把脚本模块里的 datetime 换成 now 固定的子类（when 带时区）。"""
    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):
            return when.astimezone(tz) if tz is not None else when.replace(tzinfo=None)
    monkeypatch.setattr(mod, "datetime", Frozen)


def write_csv(path, col, dates):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(col + "\n" + "".join(d + "\n" for d in dates), encoding="utf-8")


class FakeClient:
    """申万 / 东吴客户端的桩：记下每次调用的工具名，按 resp 返回。"""
    last = None
    resp = {}

    def __init__(self, *a, **k):
        self.calls = []
        FakeClient.last = self

    def call(self, tool, args=None, **k):
        self.calls.append(tool)
        return FakeClient.resp.get(tool, {})


class FakeFetcher:
    """tushare 抓取器的桩。"""
    last = None

    def __init__(self, *a, **k):
        self.calls = []
        FakeFetcher.last = self

    def _call(self, func, token=None, **kw):
        self.calls.append(func)
        if func == "index_daily":
            return pd.DataFrame({"trade_date": ["20261126", "20261127"], "close": [4000.0, 4010.0]})
        return pd.DataFrame()


@pytest.fixture(autouse=True)
def _calendar_state(monkeypatch):
    monkeypatch.setattr(time, "sleep", lambda s: None)
    FakeClient.last = None
    FakeClient.resp = {}
    FakeFetcher.last = None
    yield
    os.environ.pop("TRADING_CALENDAR_CSV", None)
    trade_calendar.reload()


# 生产文件：深市 PCF 测试绝不许改到（autouse fixture 每条测试前后比对）
_PROD_PCF_GUARD_PATHS = [
    Path.home() / "fmdata" / "logs" / ".pcf_sz_empty_streak",            # 生产计数文件
    Path("/home/ubuntu/fmdata/store/reference/etf_pcf_components.csv"),  # 生产产出表
    Path("/home/ubuntu/fmdata/store/reference/etf_pcf_header.csv"),
]


@pytest.fixture(autouse=True)
def _prod_pcf_files_untouched():
    """每条测试前后比对生产计数文件与生产产出表的内容，变了就报错。"""
    before = {p: (p.read_bytes() if p.exists() else None) for p in _PROD_PCF_GUARD_PATHS}
    yield
    for p, old in before.items():
        now = p.read_bytes() if p.exists() else None
        assert now == old, f"测试改到了生产文件 {p}"


# ---------------------------------------------------------------------------
# 以下为 §4.2 / §4.3 的准备函数与用例
# ---------------------------------------------------------------------------
import csv as _csv  # noqa: E402

SOO_TABLES = [
    ("soochow_etf_flow.csv", "data_date"),
    ("soochow_stock_flow.csv", "data_date"),
    ("soochow_industry_flow.csv", "data_date"),
    ("soochow_etf_flow_agg.csv", "data_date"),
    ("soochow_timing_section.csv", "date"),
    ("soochow_sentiment_matrix.csv", "date"),
    ("soochow_signal_pool.csv", "date"),
    ("soochow_qdii_status.csv", "data_date"),
]

DAILY_CALLS = ["list_raw_excel_dates", "get_overview", "hist_dates",
               "list_available_sentiment_dates", "list_available_dates",
               "list_multi_news_dates", "signal_pool_overview"]

BRIEF_CALLS = ["list_available_dates", "list_multi_news_dates"]


def cal_lines(out):
    return [l for l in out.splitlines() if "[calendar]" in l]


def fill_soochow(tmp_path):
    for name, col in SOO_TABLES:
        write_csv(tmp_path / name, col, ["2026-11-25", "2026-11-26", "2026-11-27"])


def run_soochow(monkeypatch, tmp_path, argv):
    m = load("s39_soochow", "scripts/fetch_soochow_mcp.py")
    monkeypatch.setattr(m, "STORE", tmp_path)
    monkeypatch.setattr(m, "load_env", lambda: {})
    monkeypatch.setattr(m, "MCP", FakeClient)
    monkeypatch.setattr(m, "_acquire_single_instance", lambda p: object())
    monkeypatch.setattr(sys, "argv", list(argv))
    return m


def run_sw(monkeypatch, tmp_path, argv, pattern=False):
    FakeClient.resp = dict(
        {"get_pattern_map": {"data_date": "20261127", "temperature": {"bullish": 1}},
         "get_macro_snapshot": {"series": [{"series": "x", "latest_date": "20261127"}]}}
        if pattern else
        {"screen_technical": {"data_date": "20261127", "rows": [{"rank": 1}],
                              "funnel": {}, "filters": {}}})
    if pattern:
        m = load("s39_sw_pat", "scripts/fetch_sw_pattern_macro.py")
    else:
        m = load("s39_sw_tech", "scripts/fetch_sw_tech_screen.py")
    monkeypatch.setattr(m, "STORE", tmp_path)
    monkeypatch.setattr(m, "_SwMcpClient", FakeClient)
    monkeypatch.setattr(sys, "argv", list(argv))
    return m


def run_cffex(monkeypatch, tmp_path, argv):
    m = load("s39_cffex", "scripts/fetch_cffex_atm_iv.py")
    outfile = tmp_path / "cffex_atm_iv.csv"
    monkeypatch.setattr(m, "OUT", outfile)
    monkeypatch.setattr(m, "load_shibor", lambda: {})
    monkeypatch.setattr(m, "TushareFetcher", FakeFetcher)
    monkeypatch.setattr(sys, "argv", list(argv))
    return m, outfile


def write_cffex_out(m, path, dates):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = _csv.DictWriter(f, fieldnames=list(m.COLS))
        w.writeheader()
        for d in dates:
            w.writerow({c: (d if c == "date" else "1") for c in m.COLS})


def run_pcf_sse(monkeypatch, tmp_path, argv, watchlist=None, body=None):
    m = load("s39_pcf_sse", "store/scripts/fetch_sse_etf_pcf.py")
    urls = []

    def fake_http_get(url, timeout=20, tries=3):
        urls.append(url)
        return body

    monkeypatch.setattr(m, "http_get", fake_http_get)
    # 生产白名单已填了 9 只真代码；每条测试显式指定用哪份白名单，不给 = 空字典（走宽基替身）
    monkeypatch.setattr(m, "ACTIVE_ETF_WATCHLIST", dict(watchlist or {}))
    monkeypatch.setattr(m, "H_CSV", str(tmp_path / "etf_pcf_header.csv"))
    monkeypatch.setattr(m, "C_CSV", str(tmp_path / "etf_pcf_components.csv"))
    monkeypatch.setattr(sys, "argv", list(argv))
    return m, urls


def run_pcf_szse(monkeypatch, tmp_path, argv):
    m = load("s39_pcf_szse", "store/scripts/fetch_szse_etf_pcf.py")
    urls = []

    def fake_http_get(url, timeout=20, tries=3):
        urls.append(url)
        return None

    monkeypatch.setattr(m, "http_get", fake_http_get)
    monkeypatch.setattr(m, "C_CSV", str(tmp_path / "etf_pcf_components.csv"))
    monkeypatch.setattr(m, "ACTIVE_ETF_WATCHLIST_SZ", {})   # 走宽基替身
    monkeypatch.setattr(m, "STREAK_FILE", str(tmp_path / "pcf_sz_empty_streak"))
    monkeypatch.setattr(sys, "argv", list(argv))
    return m, urls


GOV_RECIPES = {
    "daily_matrix": {"update_freq": "daily", "source": "tushare"},
    "sp500": {"update_freq": "daily", "source": "remote"},
    "soochow_etf_flow": {"update_freq": "daily", "source": "soochow_mcp"},
}


def run_gov(monkeypatch):
    m = load("s39_gov", "scripts/fmdata-governance.py")
    posted = []

    def fake_curl(url, method="GET", data=None, timeout=30):
        posted.append(url)
        return {"rows": 1}

    monkeypatch.setattr(m, "get_fmdata_recipes", lambda: dict(GOV_RECIPES))
    monkeypatch.setattr(m, "audit_agent_recipe_registration", lambda r: None)
    monkeypatch.setattr(m, "curl_json", fake_curl)
    return m, posted


# ---------- 东吴（SOO） ----------

def test_soo_01_saturday_daily_all_local(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()
    out = capsys.readouterr().out
    assert FakeClient.last.calls == BRIEF_CALLS
    assert len(cal_lines(out)) == 5


def test_soo_02_saturday_daily_stale_local(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    for name, col in SOO_TABLES:
        write_csv(tmp_path / name, col, ["2026-11-25", "2026-11-26"])
    m.main()
    out = capsys.readouterr().out
    assert FakeClient.last.calls == DAILY_CALLS
    assert "[calendar]" not in out


def test_soo_03_saturday_daily_force(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily", "--force"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()
    out = capsys.readouterr().out
    assert FakeClient.last.calls == DAILY_CALLS
    assert "[calendar]" not in out


def test_soo_04_saturday_daily_explicit_dates(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path,
                    ["fetch_soochow_mcp.py", "daily", "--dates", "2026-11-27"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == DAILY_CALLS


def test_soo_05_calendar_missing(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, None)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()
    out = capsys.readouterr().out
    assert FakeClient.last.calls == DAILY_CALLS
    assert len([l for l in out.splitlines() if "交易日历不可用" in l]) == 1


def test_soo_06_money_gate_needs_all_four_tables(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    write_csv(tmp_path / "soochow_etf_flow_agg.csv", "data_date", ["2026-11-25", "2026-11-26"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["list_raw_excel_dates", "list_available_dates",
                                     "list_multi_news_dates"]


def test_soo_07_timing_empty_marker_counts(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    write_csv(tmp_path / "soochow_timing_section.csv", "date", ["2026-11-25", "2026-11-26"])
    (tmp_path / "soochow_timing_section.empty").write_text("2026-11-27\n", encoding="utf-8")
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == BRIEF_CALLS


def test_soo_08_money_cmd_gated_zero_upstream(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "money"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()  # 正常返回不抛异常
    capsys.readouterr()
    assert FakeClient.last is not None
    assert FakeClient.last.calls == []


def test_soo_09_monday_early_shift(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "daily"])
    freeze(monkeypatch, m, datetime(2026, 11, 30, 7, 40, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == BRIEF_CALLS


def test_soo_10_weekly_not_gated(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_soochow(monkeypatch, tmp_path, ["fetch_soochow_mcp.py", "weekly"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    fill_soochow(tmp_path)
    m.main()
    capsys.readouterr()
    assert "list_unlock_dates" in FakeClient.last.calls


def test_soo_11_last_closed_session_boundaries(monkeypatch, tmp_path):
    set_calendar(monkeypatch, SMALL_CAL)
    m = load("s39_soochow", "scripts/fetch_soochow_mcp.py")
    assert m.calendar_last_closed_session(datetime(2026, 11, 27, 10, 0, tzinfo=CST)) == "2026-11-26"
    assert m.calendar_last_closed_session(datetime(2026, 11, 27, 14, 59, tzinfo=CST)) == "2026-11-26"
    assert m.calendar_last_closed_session(datetime(2026, 11, 27, 15, 0, tzinfo=CST)) == "2026-11-27"
    assert m.calendar_last_closed_session(datetime(2026, 11, 28, 7, 40, tzinfo=CST)) == "2026-11-27"
    assert m.calendar_last_closed_session(datetime(2026, 11, 30, 7, 40, tzinfo=CST)) == "2026-11-27"


def test_soo_12_calendar_missing_returns_none(monkeypatch, tmp_path):
    set_calendar(monkeypatch, None)
    m = load("s39_soochow", "scripts/fetch_soochow_mcp.py")
    assert m.calendar_last_closed_session(datetime(2026, 11, 28, 9, 0, tzinfo=CST)) is None


# ---------- 申万技术面（SWT） ----------

def test_swt_01_saturday_all_local(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_tech_screen.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    csv_path = tmp_path / "sw_tech_screen.csv"
    write_csv(csv_path, "data_date", ["2026-11-26", "2026-11-27"])
    before = csv_path.read_bytes()
    m.main()
    captured = capsys.readouterr()
    assert FakeClient.last is None
    assert "[calendar]" in captured.out
    assert csv_path.read_bytes() == before


def test_swt_02_saturday_stale_local(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_tech_screen.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_tech_screen.csv", "data_date", ["2026-11-26"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["screen_technical"]


def test_swt_03_force(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_tech_screen.py", "--force"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_tech_screen.csv", "data_date", ["2026-11-26", "2026-11-27"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["screen_technical"]


def test_swt_04_calendar_missing(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, None)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_tech_screen.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_tech_screen.csv", "data_date", ["2026-11-26", "2026-11-27"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["screen_technical"]


def test_swt_05_friday_evening(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_tech_screen.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 27, 19, 5, tzinfo=CST))
    write_csv(tmp_path / "sw_tech_screen.csv", "data_date", ["2026-11-26"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["screen_technical"]


# ---------- 申万形态（SWP） ----------

def test_swp_01_saturday_pattern_skipped_macro_runs(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_pattern_macro.py"], pattern=True)
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_pattern_map.csv", "data_date", ["2026-11-26", "2026-11-27"])
    m.main()
    captured = capsys.readouterr()
    assert FakeClient.last.calls == ["get_macro_snapshot"]
    assert "[calendar]" in captured.out


def test_swp_02_saturday_stale_local(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_pattern_macro.py"], pattern=True)
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_pattern_map.csv", "data_date", ["2026-11-26"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["get_pattern_map", "get_macro_snapshot"]


def test_swp_03_force(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_pattern_macro.py", "--force"], pattern=True)
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_pattern_map.csv", "data_date", ["2026-11-26", "2026-11-27"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["get_pattern_map", "get_macro_snapshot"]


def test_swp_04_calendar_missing(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, None)
    m = run_sw(monkeypatch, tmp_path, ["fetch_sw_pattern_macro.py"], pattern=True)
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 0, tzinfo=CST))
    write_csv(tmp_path / "sw_pattern_map.csv", "data_date", ["2026-11-26", "2026-11-27"])
    m.main()
    capsys.readouterr()
    assert FakeClient.last.calls == ["get_pattern_map", "get_macro_snapshot"]


# ---------- 中金所（CFX） ----------

def test_cfx_01_saturday_all_local(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, outfile = run_cffex(monkeypatch, tmp_path, ["fetch_cffex_atm_iv.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 7, 20, tzinfo=CST))
    write_cffex_out(m, outfile, ["20261127"])
    before = outfile.read_bytes()
    m.main()
    captured = capsys.readouterr()
    assert FakeFetcher.last is None
    assert "[calendar]" in captured.out
    assert outfile.read_bytes() == before


def test_cfx_02_saturday_stale_out(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, outfile = run_cffex(monkeypatch, tmp_path, ["fetch_cffex_atm_iv.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 7, 20, tzinfo=CST))
    write_cffex_out(m, outfile, ["20261126"])
    m.main()
    capsys.readouterr()
    assert FakeFetcher.last is not None
    assert FakeFetcher.last.calls.count("index_daily") == 2
    assert FakeFetcher.last.calls.count("opt_daily") >= 1


def test_cfx_03_no_out_file(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, outfile = run_cffex(monkeypatch, tmp_path, ["fetch_cffex_atm_iv.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 7, 20, tzinfo=CST))
    assert not outfile.exists()
    m.main()
    capsys.readouterr()
    assert FakeFetcher.last is not None
    assert FakeFetcher.last.calls.count("index_daily") == 2


def test_cfx_04_force(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, outfile = run_cffex(monkeypatch, tmp_path, ["fetch_cffex_atm_iv.py", "--force"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 7, 20, tzinfo=CST))
    write_cffex_out(m, outfile, ["20261127"])
    m.main()
    capsys.readouterr()
    assert FakeFetcher.last is not None


def test_cfx_05_friday_evening_equal_counts(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, outfile = run_cffex(monkeypatch, tmp_path, ["fetch_cffex_atm_iv.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 27, 16, 0, tzinfo=CST))
    write_cffex_out(m, outfile, ["20261127"])
    before = outfile.read_bytes()
    m.main()
    captured = capsys.readouterr()
    assert FakeFetcher.last is None
    assert "[calendar]" in captured.out
    assert outfile.read_bytes() == before


def test_cfx_06_calendar_missing(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, None)
    m, outfile = run_cffex(monkeypatch, tmp_path, ["fetch_cffex_atm_iv.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 7, 20, tzinfo=CST))
    write_cffex_out(m, outfile, ["20261127"])
    m.main()
    captured = capsys.readouterr()
    assert FakeFetcher.last is not None
    assert "交易日历不可用" in captured.err


# ---------- 沪市 PCF（PCF-S） ----------

def test_pcf_s1_saturday_no_args(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 8, 40, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert urls == []
    assert "[calendar]" in out
    assert "2026-11-28" in out


def test_pcf_s2_friday_no_args(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 27, 8, 40, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) == 5


def test_pcf_s3_all_mode_not_gated(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py", "--all"])
    monkeypatch.setattr(m, "list_etfs", lambda cls='01': [])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 8, 40, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert urls == []
    assert "ALL mode: 0 ETFs" in out
    assert "[calendar]" not in out


def test_pcf_s4_explicit_code(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py", "510050"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 8, 40, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) == 1


def test_pcf_s5_calendar_missing(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, None)
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 8, 40, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) == 5


def test_pcf_s6_out_of_coverage_not_skipped(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2027, 6, 1, 8, 40, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) == 5


# 首批 9 只沪市主动 ETF（2026-11-23 上市）；代码与全称 2026-11-27 按上交所「ETF公告申购赎回清单」列表核对
SSE_ACTIVE = {
    "581000": "摩根大盘成长主动管理交易型开放式股票证券投资基金",
    "581010": "汇添富均衡策略智选主动管理交易型开放式股票证券投资基金",
    "581020": "华安均衡慧选主动管理交易型开放式股票证券投资基金",
    "581030": "华夏质量甄选主动管理交易型开放式股票证券投资基金",
    "581050": "易方达品质均衡主动管理交易型开放式股票证券投资基金",
    "581060": "永赢景气均衡主动管理交易型开放式股票证券投资基金",
    "581070": "平安红利景气主动管理交易型开放式股票证券投资基金",
    "581080": "招商价值智选主动管理交易型开放式股票证券投资基金",
    "581090": "华泰柏瑞价值精选主动管理交易型开放式股票证券投资基金",
}
# 沪市清单文件的最小样例（结构照真实文件；样例值自编，不是真实持仓）。
# 注：示例名含中文，bytes 字面量不能直接写非 ASCII，故用 str + encode("utf-8")，字节内容与手写 b"…" 等价。
SSE_XML = ('<?xml version="1.0" encoding="UTF-8"?>\n<SSEPortfolioCompositionFile>\n'
           "<FundInstrumentID>581050</FundInstrumentID><TradingDay>20261127</TradingDay>\n"
           "<Components>\n<Component>\n<InstrumentID>600000</InstrumentID>\n<InstrumentName>示例银行</InstrumentName>\n"
           "<Quantity>100</Quantity>\n<SubstitutionFlag>1</SubstitutionFlag>\n"
           "<CreationPremiumRate>0.1</CreationPremiumRate>\n<RedemptionDiscountRate>0.1</RedemptionDiscountRate>\n"
           "</Component>\n</Components>\n</SSEPortfolioCompositionFile>\n").encode("utf-8")


def test_pcf_s7_production_watchlist():
    """生产白名单就是首批 9 只沪市主动 ETF，代码都是 58 开头的 6 位，且与宽基替身不重叠。"""
    m = load("s39_pcf_sse", "store/scripts/fetch_sse_etf_pcf.py")
    assert m.ACTIVE_ETF_WATCHLIST == SSE_ACTIVE
    assert all(c.startswith("58") and len(c) == 6 for c in m.ACTIVE_ETF_WATCHLIST)
    assert not set(m.ACTIVE_ETF_WATCHLIST) & set(m.DEFAULT_WATCH)


def test_pcf_s8_cron_mode_uses_watchlist(monkeypatch, tmp_path, capsys):
    """不带参数 = cron 班次：取的是白名单里的主动 ETF，不取宽基；落表的行 active_etf=True。"""
    set_calendar(monkeypatch, SMALL_CAL)
    watch = {"581050": "示例主动甲", "581000": "示例主动乙"}
    m, urls = run_pcf_sse(monkeypatch, tmp_path, ["fetch_sse_etf_pcf.py"], watchlist=watch, body=SSE_XML)
    freeze(monkeypatch, m, datetime(2026, 11, 27, 8, 40, tzinfo=CST))
    m.main()
    out = capsys.readouterr().out
    assert [u.rsplit("fundCode=", 1)[1] for u in urls] == ["581050", "581000"]
    assert "581050: 20261127 1 components" in out
    assert "saved: header +2 rows" in out
    assert "saved: components +2 rows" in out
    df = pd.read_csv(tmp_path / "etf_pcf_components.csv", dtype=str)
    assert sorted(df.fund_code) == ["581000", "581050"]
    assert set(df.active_etf) == {"True"}


# ---------- 深市 PCF（PCF-Z） ----------

def test_pcf_z1_saturday_no_args(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_szse(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    streak = Path(m.STREAK_FILE)
    streak.write_text("3", encoding="utf-8")
    m.main()
    out = capsys.readouterr().out
    assert urls == []
    assert streak.read_text(encoding="utf-8") == "3"
    assert "[calendar]" in out


def test_pcf_z2_friday_no_args(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_szse(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 27, 9, 5, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) >= 3      # 3 只白名单各发一次索引请求
    assert Path(m.STREAK_FILE).read_text(encoding="utf-8") == "1"


def test_pcf_z3_explicit_code(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, urls = run_pcf_szse(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py", "159915"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) >= 1      # 点名代码不受闸门限制


def test_pcf_z4_calendar_missing(monkeypatch, tmp_path, capsys):
    set_calendar(monkeypatch, None)
    m, urls = run_pcf_szse(monkeypatch, tmp_path, ["fetch_szse_etf_pcf.py"])
    freeze(monkeypatch, m, datetime(2026, 11, 28, 9, 5, tzinfo=CST))
    m.main()
    capsys.readouterr()
    assert len(urls) >= 3


# ---------- 治理（GOV） ----------

@pytest.mark.parametrize("cal,when,expected", [
    (SMALL_CAL, datetime(2026, 11, 27, 19, 15, tzinfo=CST), False),
    (SMALL_CAL, datetime(2026, 11, 28, 3, 15, tzinfo=CST), False),
    (SMALL_CAL, datetime(2026, 11, 28, 19, 15, tzinfo=CST), False),
    (SMALL_CAL, datetime(2026, 11, 29, 3, 15, tzinfo=CST), True),
    (SMALL_CAL, datetime(2026, 11, 29, 19, 15, tzinfo=CST), True),
    (SMALL_CAL, datetime(2026, 11, 30, 3, 15, tzinfo=CST), True),
    (SMALL_CAL, datetime(2026, 11, 30, 14, 59, tzinfo=CST), True),
    (SMALL_CAL, datetime(2026, 11, 30, 15, 0, tzinfo=CST), False),
    (SMALL_CAL, datetime(2026, 11, 30, 19, 15, tzinfo=CST), False),
    (HOLIDAY_CAL, datetime(2026, 10, 1, 19, 15, tzinfo=CST), False),
    (HOLIDAY_CAL, datetime(2026, 10, 2, 3, 15, tzinfo=CST), True),
    (HOLIDAY_CAL, datetime(2026, 10, 2, 19, 15, tzinfo=CST), True),
    (HOLIDAY_CAL, datetime(2026, 10, 9, 7, 0, tzinfo=CST), True),
    (HOLIDAY_CAL, datetime(2026, 10, 9, 19, 15, tzinfo=CST), False),
])
def test_gov_01_no_new_session_matrix(monkeypatch, cal, when, expected):
    set_calendar(monkeypatch, cal)
    m, _ = run_gov(monkeypatch)
    assert m._a_share_no_new_session(when) is expected


def test_gov_02_sunday_refresh(monkeypatch, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, posted = run_gov(monkeypatch)
    freeze(monkeypatch, m, datetime(2026, 11, 29, 19, 15, tzinfo=CST))
    m.refresh_recipes()
    out = capsys.readouterr().out
    assert posted == [f"{m.FMDATA_URL}/fetch/sp500"]
    assert "1 跳过(A股休市)" in out


def test_gov_03_trading_day_refresh(monkeypatch, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, posted = run_gov(monkeypatch)
    freeze(monkeypatch, m, datetime(2026, 11, 27, 19, 15, tzinfo=CST))
    m.refresh_recipes()
    out = capsys.readouterr().out
    assert posted == [f"{m.FMDATA_URL}/fetch/daily_matrix", f"{m.FMDATA_URL}/fetch/sp500"]
    assert "0 跳过(A股休市)" in out


def test_gov_04_force_bypasses(monkeypatch, capsys):
    set_calendar(monkeypatch, SMALL_CAL)
    m, posted = run_gov(monkeypatch)
    freeze(monkeypatch, m, datetime(2026, 11, 29, 19, 15, tzinfo=CST))
    m.refresh_recipes(force=True)
    capsys.readouterr()
    assert f"{m.FMDATA_URL}/fetch/daily_matrix" in posted


def test_gov_05_calendar_missing(monkeypatch, capsys):
    set_calendar(monkeypatch, None)
    m, posted = run_gov(monkeypatch)
    freeze(monkeypatch, m, datetime(2026, 11, 29, 19, 15, tzinfo=CST))
    m.refresh_recipes()
    capsys.readouterr()
    assert f"{m.FMDATA_URL}/fetch/daily_matrix" in posted
    assert m._a_share_no_new_session(datetime(2026, 11, 29, 19, 15, tzinfo=CST)) is None


def test_gov_06_recipe_set(monkeypatch):
    m, _ = run_gov(monkeypatch)
    expected = {
        # tushare A 股行情类
        "daily_matrix", "daily_basic", "daily_basic_hist",
        "hs300_daily", "market_benchmark", "ashare_index_brief", "chinext_daily", "star50_daily",
        "sse50_index_daily", "csi500_index_daily", "csi1000_index_daily", "csi_all_a_daily",
        "csi_all_a_total_return", "csi_cb_idx_hist",
        "stock_moneyflow_daily", "north_money", "limit_list_d", "ashare_limit_list", "lhb_daily",
        # agent 脚本：ETF、申万行业日线、GVRM 行情类
        "etf_daily", "etf_data_collection", "etf_flows_a",
        "sw_daily", "sw_first_level_amount", "sw_first_level_close", "sw_pe_history", "sw_pb_history",
        "gvrm_adjusted_prices", "gvrm_north_activity",
        # fmdata 内置抓取函数
        "sw_tech_screen", "gvrm_a500_index",
    }
    assert m.A_SHARE_SESSION_RECIPES == expected
