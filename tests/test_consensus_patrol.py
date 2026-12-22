import json
import subprocess
from datetime import datetime, timedelta

import pytest

from scripts import consensus_patrol as audit
from scripts import consensus_patrol_run as runner

NOW = datetime(2026, 12, 22, 23, 25, tzinfo=runner.TZ)
DAY = NOW.date()


def stats(**kwargs):
    return dict(
        {
            "day": str(DAY),
            "coverage": 2792,
            "reference": 2796,
            "checked": 33474,
            "missing": 0,
            "different": 0,
            "invalid": 0,
            "year": 2026,
            "em_date": "2026-12-20",
            "overlap": 2184,
            "rate": 0.15,
            "gaps": 327,
            "opposite": 2,
            "api_fields": 462,
        },
        **kwargs,
    )


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, None),
        ({"coverage": 2400}, "coverage"),
        ({"coverage": 0}, "coverage"),
        ({"checked": 0}, "raw"),
        ({"missing": 1}, "raw"),
        ({"different": 1}, "raw"),
        ({"invalid": 1}, "raw"),
        ({"overlap": 1500}, "overlap"),
        ({"rate": 0.20}, "spread"),
        ({"rate": 0.199}, None),
        ({"opposite": 5}, "sign"),
        ({"em_date": "2026-12-01"}, "stale"),
    ],
)
def test_thresholds(change, expected):
    issues = audit.assess(stats(**change), [stats(day="2026-12-21")])
    assert set(issues) == ({expected} if expected else set())


def test_schedule():
    for delta, key, offset in [
        (0, "consensus-patrol", 0),
        (-1, "consensus-morning", -1),
        (494, "consensus-patrol", 0),
        (495, "consensus-morning", 0),
    ]:
        _, label, day = runner.schedule(NOW + timedelta(minutes=delta))
        assert label == key and day == DAY + timedelta(days=offset)


@pytest.mark.parametrize("value", [None, 4.2, float("nan"), "wrong_source", 3.2])
def test_api_missing_and_inconsistent(monkeypatch, value):
    row = {
        "ticker_id": "X",
        "sample_day": DAY,
        "source_updated_at": DAY,
        "rolling_type_tag": "FTTM",
        "eps_value": 3.2,
        "net_profit_value": None,
        "revenue_value": None,
    }
    obs = {"source": audit.c.ROLL, "eps": value, "as_of": str(DAY)}
    if value == "wrong_source":
        obs.update(source="other", eps=3.2)
    item = {
        "code": "300750.SZ",
        "status": "ok",
        "fttm": obs,
        "annual": [],
        "source_errors": {},
    }
    monkeypatch.setattr(
        audit,
        "get",
        lambda *_a, **_kw: {
            "results": [item],
            "as_of": str(DAY),
            "resolved_codes": ["300750.SZ"],
        },
    )
    s = {}
    issue = audit.probe({"300750.SZ": [row]}, DAY, s)
    assert bool(issue) == (value != 3.2)


def test_dedup_and_recovery():
    sent = []

    def notify(msg):
        sent.append(msg)
        return True

    state = {}
    for step, issues in enumerate(
        [
            {},
            {"raw": "漏值"},
            {"raw": "漏值"},
            {"checker": "超时"},
            {"raw": "漏值"},
            {},
            {},
        ]
    ):
        runner.transition(
            state,
            {"stats": stats(), "issues": issues},
            NOW + timedelta(minutes=step * 15),
            notify,
        )
    assert len(sent) == 4
    assert all("需处理" in msg for msg in sent[:-1])
    assert "已恢复" in sent[-1]
    assert len(state["history"]) == 1


def test_failure_then_retry_and_24h():
    state = {}
    result = {"stats": stats(), "issues": {"raw": "漏值"}}
    sent = []
    runner.transition(state, result, NOW, lambda *_: False)
    assert state["delivery_failed"] and "delivered" not in state

    def notify(msg):
        sent.append(msg)
        return True

    for mins in [15, 30, 1440, 1455]:
        runner.transition(state, result, NOW + timedelta(minutes=mins), notify)
    assert (
        len(sent) == 2 and not state.get("delivery_failed") and "history" not in state
    )


def test_sender_stub(monkeypatch, tmp_path):
    stub = tmp_path / "sender"
    stub.write_text(
        '#!/bin/sh\ntest "$1" = "fmdata 一致预期巡检" && test "$3" = warning\n'
    )
    stub.chmod(0o700)
    monkeypatch.setattr(runner, "SENDER", stub)
    assert runner.send("test")
    stub.write_text("#!/bin/sh\nexit 1\n")
    assert not runner.send("test")


def test_timeout(monkeypatch):
    def slow(*a, **kw):
        raise subprocess.TimeoutExpired("check", 200)

    monkeypatch.setattr(subprocess, "run", slow)
    assert "checker" in runner.collect(DAY, [])["issues"]


def test_silent_and_idempotent(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "STATE", tmp_path)
    monkeypatch.setattr(runner, "LOG", tmp_path)
    calls = []

    def collect(*args):
        calls.append(1)
        return {"stats": stats(), "issues": {}}

    monkeypatch.setattr(runner, "collect", collect)
    monkeypatch.setattr(
        runner, "send", lambda *_: pytest.fail("unexpected notification")
    )
    assert runner.run(NOW) == 0 and not (tmp_path / "status.json").exists()
    assert runner.run(NOW, True) == runner.run(NOW + timedelta(minutes=15), True) == 0
    assert len(calls) == 2
    assert (
        json.loads((tmp_path / "status.json").read_text())["stats"]["coverage"] == 2792
    )
