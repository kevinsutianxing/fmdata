import datetime as dt
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo


def test_etf_retry(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("GVRM_RETRY_MISSING", "1")
    store = tmp_path / "fmdata/store/market"
    store.mkdir(parents=True)
    (tmp_path / "fmdata/.env").write_text("TUSHARE_TOKEN=test")
    today = dt.datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
    (store / "a_trade_calendar.csv").write_text(f"exchange,cal_date,is_open\nSSE,{today},1\nSSE,20200103,1\n")
    path = store / "etf_flows_a.csv"
    path.write_text("ts_code,date,fd_share,unit_nav\n510050.SH,20200102,3,1\n510050.SH,20200103,4,1\n")
    calls = []
    def share(ts_code, start_date):
        calls.append(ts_code)
        return SimpleNamespace(to_dict=lambda _: [{"trade_date":start_date,"fd_share":4}])
    def nav(ts_code, start_date):
        return SimpleNamespace(to_dict=lambda _: [{"nav_date":start_date,"unit_nav":None if ts_code=="588000.SH" else 1}])
    fake = SimpleNamespace(fund_share=share, fund_nav=nav)
    monkeypatch.setitem(sys.modules,"tushare",SimpleNamespace(pro_api=lambda _:fake))
    monkeypatch.setattr("time.sleep",lambda _:None)
    import pytest
    with pytest.raises(SystemExit) as err:
        runpy.run_path(str(Path(__file__).resolve().parents[1]/"store/scripts/fetch_etf_flows.py"))
    assert err.value.code == 1
    assert len(calls)==3 and "510050.SH" not in calls
    assert "20200102" in path.read_text() and "588000.SH" not in path.read_text()
    assert len(path.read_text().splitlines()) == 5
