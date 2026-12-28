import datetime as dt
from types import SimpleNamespace

import pytest

from scripts import htsc_delivery as h

NAME = "htsc_market_emotion"
DAY = dt.date(2026,12,28)


@pytest.fixture
def target(tmp_path, monkeypatch):
    p = tmp_path / (NAME + ".csv")
    p.write_text("date,value,unit\n2026-12-01,1,%\n2026-12-03,3,%\n")
    m = SimpleNamespace(STORE=tmp_path, log=lambda *a: None)
    monkeypatch.setattr(h, "SOURCES", {NAME:"emotion"})
    monkeypatch.setattr(h.time, "time", lambda: dt.datetime(2026,12,28,9,tzinfo=h.CST).timestamp())
    monkeypatch.setattr(h.time, "sleep", lambda _: None)
    return p, m


def test_no_write_until_new_date(target, monkeypatch):
    p, m = target
    baseline = p.stat().st_mtime_ns
    monkeypatch.setattr(h, "probe", lambda *_: {"":{"2026-12-03"}})
    assert h.daily(m,None,DAY) == 0
    assert p.stat().st_mtime_ns == baseline
    assert h.evidence(p, NAME, h.time.time())[0] == "ok"
    assert h.evidence(p, NAME, h.time.time()+31*3600)[0] == "stale"
    assert h.evidence(p, NAME, h.time.time()-10)[0] == "stale"
    p.write_text(p.read_text().replace(",3,", ",9,"))
    assert h.evidence(p, NAME, h.time.time())[0] == "stale"


def test_missing_middle_date_retry_and_freeze(target,monkeypatch):
    p, m = target
    original = p.read_bytes()
    monkeypatch.setattr(h, "probe", lambda *_: {"":{"2026-12-02","2026-12-03"}})
    calls = []
    def fill(api):
        calls.append(1)
        q = m.STORE / p.name
        if len(calls)==1:
            q.write_text("invalid")
            raise OSError()
        assert q.read_bytes() == original
        q.write_bytes(original+b"2026-12-02,2,%\n")
        return 1
    m.fetch_emotion = fill
    assert h.daily(m,None,DAY) == 0 and len(calls)==2
    assert p.read_bytes().startswith(original) and m.STORE == p.parent
    assert h.daily(m,None,DAY) == 0 and len(calls)==2


@pytest.mark.parametrize("mode", ["duplicate","overwrite","missing","empty","bad_number"])
def test_block_corrupt_repairs(target, monkeypatch, mode):
    p, m = target
    before = p.read_bytes()
    monkeypatch.setattr(h,"probe",lambda *_: {"":{"2026-12-04"}})
    def bad(api):
        q = m.STORE / p.name
        candidate = before+b"2026-12-04,4,%\n"
        if mode=="duplicate": candidate+=b"2026-12-04,5,%\n"
        if mode=="overwrite": candidate=candidate.replace(b",1,", b",9,")
        if mode=="missing": candidate=before
        if mode=="empty": candidate=b""
        if mode=="bad_number": candidate=candidate.replace(b",4,", b",NaN,")
        q.write_bytes(candidate)
        return 1
    m.fetch_emotion=bad
    assert h.daily(m,None,DAY)==1
    assert h.evidence(p,NAME,h.time.time())[0]=="stale"
    assert p.read_bytes()==before


def test_tuesday_incremental_explicit_full_still_supported(target,monkeypatch):
    p,m=target
    calls=[]
    monkeypatch.setattr(h,"probe",lambda *_: {"":{"2026-12-03"}})
    m.fetch_emotion=lambda _:calls.append(True) or 0
    assert h.daily(m,None,DAY+dt.timedelta(days=1))==0 and calls==[]
    assert h.daily(m,None,DAY,full=True)==0 and calls==[True]


def test_failed_probe_no_false_recovery(target):
    p,m=target
    assert h.daily(m,None,DAY)==1
    assert h.evidence(p,NAME,h.time.time())[0]=="stale"
    (p.parent/".daily-check.json").write_text("invalid")
    assert h.evidence(p,NAME,h.time.time())[0]=="stale"
