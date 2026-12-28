from datetime import datetime
import os

import pandas as pd
import pytest

from fmdata import refresh_gate as g, market_increment as m
from scripts import htsc_delivery as h


@pytest.fixture(autouse=True)
def sandbox(tmp_path, monkeypatch):
    monkeypatch.setenv("FMDATA_USAGE_DB", str(tmp_path / "calls.db"))
    monkeypatch.setattr(g, "closed", lambda now=None: "20261228")


def never(*args):
    pytest.fail("unexpected provider request")


def bars(codes, day):
    return pd.DataFrame(dict(ts_code=codes, trade_date=day, open=2., high=3., low=1.,
                             close=2., vol=10., amount=20.))


def test_grouping_needs_success_and_output_specific_counts():
    batch = g.Batch()
    batch.run(g.FUNDS[0], lambda: dict(status="error"))
    batch.run(g.FUNDS[0], lambda: dict(status="ok", rows=7))
    result = dict(status="ok", rows=7, delivered=dict(zip(g.FUNDS, (7, 8))))
    assert batch.run(g.FUNDS[0], lambda: result) == result
    assert batch.run(g.FUNDS[1], never)["rows"] == 8
    assert batch.stats == dict(requests=3, shared=1)
    batch.reject(g.INDUSTRIES[2])
    assert batch.run(g.INDUSTRIES[1], never)["blocked"]
    assert g.Batch().run(g.FUNDS[1], lambda: dict(rows=5)) == dict(rows=5)


def test_zero_requests_and_interior_gap():
    codes = dict(A="A", B="B")
    days = ["20261223", "20261224", "20261225"]
    ok = pd.concat([bars(list(codes), d) for d in days], ignore_index=True)
    assert m.extend(ok, codes, False, days, never)[1] == 0
    calls = []
    def fetch(tool, day):
        calls.append((tool, day))
        return bars(["A", "B", "C"], day)
    out, added = m.extend(ok.drop(2), codes, False, days, fetch)
    assert calls == [("sw_daily", days[1])] and added == 1
    pd.testing.assert_frame_equal(ok, out.reset_index(drop=True))


@pytest.mark.parametrize("fault", ["empty", "wrong_day", "duplicate", "partial", "changed", "bad_price"])
def test_partial_pro_cannot_erase_or_overwrite_old_rows(fault):
    days = ["20261224", "20261225"]
    baseline = pd.concat([bars(["A","B"], days[0]), bars(["A"], days[1])], ignore_index=True)
    original = baseline.copy()
    response = bars(["A","B"], days[1])
    if fault == "empty":
        response = response.iloc[:0]
    elif fault == "wrong_day":
        response["trade_date"] = days[0]
    elif fault == "duplicate":
        response = pd.concat([response, response])
    elif fault == "partial":
        response = response.iloc[:1]
    elif fault == "changed":
        response.loc[0, "close"] = 2.1
    else:
        response.loc[1, "low"] = 4
    with pytest.raises(ValueError):
        m.extend(baseline, {"A":"A", "B":"B"}, False, days, lambda *_: response)
    pd.testing.assert_frame_equal(baseline, original)


def test_etf_batch_by_symbol_preserves_history():
    a = bars(["A","B"], "2026-12-24").rename(columns={"ts_code":"code"})
    a["turnover"] = 0.3
    a["amplitude"] = 100
    out, added = m.extend(a, dict(A="A.SH", B="B.SZ"), True, ["20261224","20261225"],
                          lambda *args: bars(["A.SH","B.SZ","C.SH"], "20261225"))
    assert added == 2 and len(out) == 4
    assert out.trade_date.max() == "2026-12-25"
    assert out.loc[out.trade_date == "2026-12-24", "turnover"].eq(0.3).all()


def test_atomic_failure_rolls_back(tmp_path, monkeypatch):
    left, right = tmp_path/"left", tmp_path/"right"
    for p in (left, right):
        p.write_text("old")
    real = os.replace
    def fail(src, dst):
        if dst == right:
            raise OSError()
        real(src, dst)
    monkeypatch.setattr(g.os, "replace", fail)
    with pytest.raises(OSError):
        g.publish({p: bars(["X"], "20261228") for p in (left,right)})
    assert left.read_text() == right.read_text() == "old"


def test_one_basic_fetch_two_views_and_force(tmp_path):
    market = tmp_path/"market"
    market.mkdir()
    codes = [f"{i:06}.SZ" for i in range(5010)]
    calls = []
    def fetch(method, day):
        calls.append((method,day))
        return bars(codes, day)
    old = bars(codes, "20261225")
    old.to_csv(market/"daily_basic_hist.csv", index=False)
    result = g.refresh_snapshot(tmp_path, "daily_basic_hist", fetch)
    assert result["rows"] == 10020
    assert result["delivered"]["daily_basic"] == 5010
    assert g.refresh_snapshot(tmp_path, "daily_basic", never)["status"] == "unchanged"
    assert calls == [("daily_basic","20261228")]
    g.refresh_snapshot(tmp_path,"daily_basic",fetch,force=True)
    assert len(calls) == 2
    before = (market/"daily_basic_hist.csv").read_bytes()
    with pytest.raises(ValueError):
        g.refresh_snapshot(tmp_path,"daily_basic",lambda *_: bars(codes[:-1],"20261228"),force=True)
    assert before == (market/"daily_basic_hist.csv").read_bytes()


def test_wrong_session_or_cap_rejected():
    d = bars([f"{i:06}.SZ" for i in range(6000)], "20261228")
    assert not g.valid_slice("daily_matrix", d, "20261228")
    assert not g.valid_slice("daily_matrix", d.iloc[:5500], "20261225")
    assert not g.valid_slice("daily_matrix", d.iloc[:2000], "20261228")


def test_revision_does_not_mutate_frozen_values():
    rows = {("", "2026-12-24", ""): {"value":"5"}}
    win = h.Window()
    win.frames[""] = (None, pd.DataFrame([["2026-12-24","7"]]))
    assert h.revisions("emotion", rows, win) == 1
    assert rows[("", "2026-12-24", "")]["value"] == "5"


def test_receipt_expiry_and_modified_input(tmp_path):
    import json
    name = "htsc_market_emotion"
    path = tmp_path / (name+".csv")
    path.write_text("sample")
    today = datetime(2026,12,28,9,tzinfo=g.CN)
    row = dict(checked_day="2026-12-28", status="ok", at=today.timestamp(),
               sha256=h.digest(path), latest="2026-12-25")
    (tmp_path/".daily-check.json").write_text(json.dumps(dict(sources={name:row})))
    assert h.recent(tmp_path,name,today.date(),today.timestamp()+1) == row
    assert h.recent(tmp_path,name,today.date(),today.timestamp()+1800) is None
    path.write_text("changed")
    assert h.recent(tmp_path,name,today.date(),today.timestamp()+2) is None
