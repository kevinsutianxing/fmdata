import json
import gzip
import runpy
from datetime import datetime, date
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from fmdata import connect_history as ch
from store.scripts import fetch_actual_financials as af
from store.scripts import withdrawal_review as wr

CN = ZoneInfo("Asia/Shanghai")


def frame(days):
    return pd.DataFrame([[d, 5., 3., 7., 4., 11., 8.] for d in days], columns=ch.COLS)


def test_refresh_gaps_revisions_and_safe_failure(monkeypatch, tmp_path):
    dates = list(pd.date_range("20250102", periods=470).strftime("%Y%m%d"))
    monkeypatch.setattr(ch, "sessions", lambda *_: dates)
    path = tmp_path / "north.csv"
    calls = []

    def call(func, key, start_date, end_date):
        group = [d for d in dates if start_date <= d <= end_date]
        calls.append(len(group))
        return frame(group)

    api = SimpleNamespace(_call=call)
    def run(force=False):
        return ch.refresh(path, api, "moneyflow_hsgt", "20250101", force)

    frame(dates[169:-1]).to_csv(path, index=False)
    assert run()["rows"] == 470 and calls == [169, 6]
    assert run()["status"] == "unchanged" and calls == [169, 6]
    assert run(True)["rows"] == 470 and calls[-1] == 6
    assert list(pd.read_csv(path, dtype=str).trade_date) == dates[::-1]
    old = path.read_bytes()
    api._call = lambda *a, **kw: frame(dates[-4:])
    with pytest.raises(ValueError):
        run(True)
    assert path.read_bytes() == old
    api._call = call
    path.unlink()
    assert run()["rows"] == 470 and calls[-3:] == [180, 180, 110]


@pytest.mark.parametrize("bad", ["null", "duplicate", "sum", "negative", "invalid"])
def test_reject_bad_turnover(bad):
    data = frame(["20261224", "20261228"])
    if bad == "null":
        data.loc[0, "sgt"] = None
    elif bad == "duplicate":
        data.loc[1, "trade_date"] = "20261224"
    elif bad == "sum":
        data.loc[0, "north_money"] = 0
    elif bad == "negative":
        data.loc[0, ["hgt", "north_money"]] = [-1, 3]
    else:
        data.loc[0, "trade_date"] = "20260230"
    with pytest.raises(ValueError):
        ch.validate(data)


def test_read_north_trade_date(monkeypatch):
    from fmdata import market
    monkeypatch.setattr(market, "_load_csv", lambda *a: frame([20261228]))
    data = market.north_money()
    assert data.trade_date.iloc[0].year == 2026
    assert data.attrs["basis"] == "northbound_total_turnover"


@pytest.mark.parametrize("bad", ["", "companyName", "companyCd", "publishDate", "disclosureTitle", "destFilePath"])
def test_notice_strict(monkeypatch, bad):
    row = dict(companyName="测试", companyCd="830001", publishDate="2026-12-28", infoId=0,
               disclosureTitle="关于测试股份有限公司股票终止挂牌的公告",
               destFilePath="/disclosure/2026/2026-12-28/abcdef.pdf")
    if bad:
        row[bad] = "2025-12-28" if bad == "publishDate" else "wrong"
    data = json.dumps([dict(status=0, listInfo=dict(content=[row]))])
    monkeypatch.setattr(wr.requests, "post", lambda *a, **k:
                        SimpleNamespace(status_code=200, content=("null("+data+")").encode()))
    assert bool(wr.evidence("830001", "测试", date(2026, 12, 29))) == (not bad)


def test_auto_review_and_return(monkeypatch, tmp_path):
    path = tmp_path / "fundamentals/data.csv"
    ledger = tmp_path / "ledger"
    monkeypatch.setattr(af, "OUT", str(path))
    monkeypatch.setattr(af, "review_root", lambda out: ledger)
    now = datetime(2026, 12, 29, 3)
    row = dict(SECURITY_CODE="000001", SECURITY_NAME_ABBR="A", UPDATE_DATE="2026-10-22 00:00:00",
               BASIC_EPS=1., WEIGHTAVG_ROE=None, SJLTZ=0., YSTZ=1., BPS=1.)
    withdrawn = dict(row, SECURITY_CODE="830001", SECURITY_NAME_ABBR="B")
    class Vendor:
        remove = False
        def whole_period(self, period):
            if not self.remove and period in ("20251231","20260630"):
                return [row, withdrawn]
            return [row]
    monkeypatch.setattr(af, "Fetcher", Vendor)
    monkeypatch.setattr(wr, "active", lambda out: {"000001": "A"})
    def run():
        af.main(path, now)
    run()
    old = path.read_bytes()
    Vendor.remove = True
    monkeypatch.setattr(wr, "evidence", lambda *a: None)
    with pytest.raises(af.FetchFailed):
        run()
    assert old == path.read_bytes()
    monkeypatch.setattr(wr, "evidence", lambda *a: {"document": "proof"})
    run()
    assert gzip.decompress(next((ledger/"history").glob("*.gz")).read_bytes()) == old
    assert len(list((ledger/"decisions").glob("*.json"))) == 1
    assert (pd.read_csv(path).UPSTREAM_STATUS == "retained_history").sum() == 2
    monkeypatch.setattr(wr, "evidence", lambda *a: None)
    run()
    Vendor.remove = False
    run()
    assert pd.read_csv(path).UPSTREAM_STATUS.eq("reported").all()
    Vendor.remove = True
    with pytest.raises(af.FetchFailed):
        run()


def test_forbid_bulk_active_or_one_pass(monkeypatch):
    monkeypatch.setattr(wr, "active", lambda out: {"830001": "active"})
    for codes, repeat in [(["830001"], True), (["830002"], False),
                          (["870001","870002","870003","870004"], True), (["600001"], True)]:
        problem = dict(duplicates=0, invalid=False, removed=codes, period="period")
        assert wr.evaluate(None, [problem], {"period": set(codes)} if repeat else {},
                           {}, datetime.now(), "digest") is None


@pytest.mark.parametrize("name,col", [("cboe_iv_surface", "snapshot_date"),
                          ("moomoo_iv_history","time"), ("us_equity_kline_em","trade_date")])
def test_holiday_and_missed_publication(tmp_path, monkeypatch, name, col):
    gov = runpy.run_path(str(Path(__file__).parents[1] / "scripts/fmdata-governance.py"))
    audit = gov["session_audit"]
    cal = gov["trade_calendar"]
    monkeypatch.setattr(cal, "available", lambda: True)
    monkeypatch.setattr(cal, "coverage", lambda m: ("2025-01-01", "2027-01-01"))
    monkeypatch.setattr(cal, "is_trading_day", lambda m, d: d in ["2026-12-24", "2026-12-28"])
    monkeypatch.setattr(cal, "last_closed_session", lambda m, dt:
                        "2026-12-28" if dt.hour >= 5 else "2026-12-24")
    path = tmp_path / "sample.csv"
    path.write_text(col+"\n20261224\n")
    at = lambda hour: datetime(2026,12,29,hour,tzinfo=CN).timestamp()
    assert audit(name, path, at(3))[0] and audit(name, path, at(6))[0]
    assert not audit(name, path, at(9))[0]
    path.write_text(col+"\n2026-12-28\n")
    assert audit(name, path, at(9))[0]
    path.write_text(col+"\n2026-12-29\n")
    assert not audit(name, path, at(9))[0]
