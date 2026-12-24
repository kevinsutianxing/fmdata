import json
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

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
    from types import SimpleNamespace
    # Exercise scheduling without building a reference from production reports.
    monkeypatch.setattr(runner.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout="fixture"))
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


def gap(**change):
    """The audit's answer on a day whose rolling data has not arrived."""
    found = stats(coverage=0, checked=0, overlap=0, api_fields=0, prev_coverage=2795, next_coverage=0)
    found.update(change)
    return {
        "stats": found,
        "issues": {
            "coverage": "广发滚动EPS覆盖 0 只，基准 2795 只",
            "raw": "汇总层缺失 0，不一致 0，无效数 0",
            "overlap": "广发与东财同年EPS共同覆盖仅 0 只，近期基准 2249",
            "2027.overlap": "2027E 广发与东财同年EPS共同覆盖仅 0 只，近期基准 0",
        },
    }


OK = {"stats": stats(), "issues": {}}


def wire(monkeypatch, tmp_path, results, answers, sync_code=0, window=0):
    """Drive live runs with canned audit answers and sync states."""
    monkeypatch.setattr(runner, "STATE", tmp_path)
    monkeypatch.setattr(runner, "LOG", tmp_path)
    monkeypatch.setattr(runner, "partition_identity", lambda day: None)
    monkeypatch.setattr(runner, "SYNC", tmp_path / "scripts")
    monkeypatch.setattr(runner, "WINDOW", tmp_path / "window")
    (tmp_path / "logs").mkdir()
    runs, states = iter(results), iter(answers)
    monkeypatch.setattr(runner, "collect", lambda *a: next(runs))
    monkeypatch.setattr(runner, "sync_state", lambda: next(states, {"status": "synced"}))
    sent, syncs = [], []
    monkeypatch.setattr(runner, "send", lambda body: sent.append(body) or True)

    def run(cmd, *a, **kw):
        name = Path(cmd[-1]).name
        if cmd[0] == "bash" and Path(cmd[1]).name == "window":
            return subprocess.CompletedProcess(cmd, window, "", "")
        if name == "daily_sync.sh":
            syncs.append(cmd)
            return subprocess.CompletedProcess(cmd, sync_code, None, None)
        return subprocess.CompletedProcess(cmd, 0, "fixture", "")

    monkeypatch.setattr(runner.subprocess, "run", run)
    return sent, syncs


def test_only_a_missing_day_waits():
    assert runner.missing(gap())
    assert not runner.missing(OK)
    assert not runner.missing(
        {"stats": {"day": str(DAY)}, "issues": {"checker": "对账进程失败 TimeoutExpired"}}
    )
    other = gap()
    other["issues"]["cross"] = "东财对照失败 ValueError"
    assert not runner.missing(other)
    thin = {"stats": stats(coverage=2400), "issues": {"coverage": "广发滚动EPS覆盖 2400 只"}}
    assert not runner.missing(thin)


@pytest.mark.parametrize(
    ("sync", "change", "attempts", "unknown", "expected"),
    [
        ({"status": "behind", "remote": "r"}, {}, [], 0, "chase"),
        ({"status": "behind", "remote": "r"}, {}, [NOW], 0, "chase"),
        ({"status": "behind", "remote": "r"}, {}, [NOW, NOW], 0, "alert"),
        ({"status": "synced"}, {}, [], 0, "wait"),
        ({"status": "synced"}, {"next_coverage": 2790}, [], 0, "alert"),
        ({"status": "synced"}, {"prev_coverage": 0}, [], 0, "alert"),
        ({"status": "unknown"}, {}, [], 1, "wait"),
        ({"status": "unknown"}, {}, [], 2, "alert"),
    ],
)
def test_plan_for_a_missing_day(sync, change, attempts, unknown, expected):
    assert runner.plan(gap(**change)["stats"], sync, attempts, unknown) == expected


def test_sync_state_reads_the_sync_answer(monkeypatch):
    def answer(text, code=0):
        monkeypatch.setattr(
            runner.subprocess,
            "run",
            lambda *a, **kw: subprocess.CompletedProcess([], code, text, ""),
        )
        return runner.sync_state()

    out = "Local release: a\nRemote release: release_new\n"
    assert answer(out + "Freshness: up to date\n") == {"status": "synced"}
    assert answer(out + "Freshness: not up to date\n") == {
        "status": "behind",
        "remote": "release_new",
    }
    assert answer(out + "Freshness: not up to date\n", 1) == {"status": "unknown"}
    assert answer("Traceback") == {"status": "unknown"}


def test_late_release_is_watched_and_never_reported(monkeypatch, tmp_path):
    sent, syncs = wire(monkeypatch, tmp_path, [gap(), gap(), OK], [{"status": "synced"}])
    log = tmp_path / "consensus-patrol-20261222-232500.log"
    assert runner.run(NOW, True) == 0
    assert sent == [] and syncs == []
    assert log.read_text().startswith("观测 2026-12-22，覆盖 0 只") and "上游还没出" in log.read_text()
    state = json.loads((tmp_path / "status.json").read_text())
    assert state["waiting"]["since"] == NOW.isoformat()
    assert runner.run(NOW + timedelta(minutes=15), True) == 0
    assert runner.run(NOW + timedelta(minutes=30), True) == 0
    assert sent == [] and log.read_text().startswith("通过")
    assert "waiting" not in json.loads((tmp_path / "status.json").read_text())


def test_new_release_is_fetched_before_reporting(monkeypatch, tmp_path):
    sent, syncs = wire(
        monkeypatch, tmp_path, [gap(), OK], [{"status": "behind", "remote": "release_new"}]
    )
    assert runner.run(NOW, True) == 0
    assert len(syncs) == 1 and sent == []
    assert (tmp_path / "logs" / "cron.log").exists()
    log = tmp_path / "consensus-patrol-20261222-232500.log"
    assert log.read_text().startswith("通过")


def test_two_failed_fetches_are_reported(monkeypatch, tmp_path):
    behind = [{"status": "behind", "remote": "release_new"}] * 9
    sent, syncs = wire(monkeypatch, tmp_path, [gap()] * 6, behind, sync_code=1)
    assert runner.run(NOW, True) == 0 and len(syncs) == 1 and sent == []
    assert runner.run(NOW + timedelta(minutes=15), True) == 0 and len(syncs) == 1
    assert runner.run(NOW + timedelta(minutes=30), True) == 1 and len(syncs) == 2
    assert len(sent) == 1 and sent[0].startswith("【需处理】")
    assert "补拉同步 2 次" in sent[0]


def test_no_fetch_inside_a_change_window(monkeypatch, tmp_path):
    sent, syncs = wire(
        monkeypatch, tmp_path, [gap()], [{"status": "behind", "remote": "r"}], window=1
    )
    assert runner.run(NOW, True) == 0
    assert syncs == [] and sent == []
    log = tmp_path / "consensus-patrol-20261222-232500.log"
    assert "等下一刻钟补拉" in log.read_text()


def test_morning_wait_is_noticed_once(monkeypatch, tmp_path):
    am = NOW + timedelta(hours=8, minutes=15)
    sent, syncs = wire(monkeypatch, tmp_path, [gap(), gap()], [{"status": "synced"}])
    log = tmp_path / "consensus-morning-20261223-074000.log"
    assert runner.run(am, True) == 0
    assert len(sent) == 1 and sent[0].startswith("【通知】2026-12-22")
    assert log.read_text().startswith("关注 2026-12-22")
    assert runner.run(am + timedelta(minutes=15), True) == 0
    assert len(sent) == 1 and syncs == []


def test_skipped_day_is_reported_then_recovers(monkeypatch, tmp_path):
    sent, syncs = wire(monkeypatch, tmp_path, [gap(next_coverage=2790), OK], [{"status": "synced"}])
    assert runner.run(NOW, True) == 1
    assert len(sent) == 1 and "上游缺了 2026-12-22 这一期" in sent[0]
    assert runner.run(NOW + timedelta(minutes=15), True) == 0
    assert len(sent) == 2 and sent[1].startswith("【已恢复】2026-12-22")


def test_unknown_upstream_waits_one_tick(monkeypatch, tmp_path):
    sent, syncs = wire(monkeypatch, tmp_path, [gap(), gap()], [{"status": "unknown"}] * 2)
    assert runner.run(NOW, True) == 0 and sent == []
    assert runner.run(NOW + timedelta(minutes=15), True) == 1
    assert "查不到上游状态" in sent[0]


def test_check_separates_late_from_skipped(monkeypatch):
    rows = {"300750.SZ": [{"rolling_type_tag": "FTTM", "eps_value": 3.2}]}
    days = {DAY - timedelta(days=1): rows, DAY + timedelta(days=1): rows}
    monkeypatch.setattr(audit, "source", lambda day: days.get(day, {}))
    monkeypatch.setattr(audit.c, "annual", lambda rows, day: {})
    monkeypatch.setattr(audit, "compare", lambda *a, **kw: None)
    monkeypatch.setattr(audit, "cross_source", lambda *a, **kw: ({}, set()))
    monkeypatch.setattr(audit, "forward_checks", lambda *a, **kw: None)
    monkeypatch.setattr(audit, "probe", lambda *a, **kw: None)
    result = audit.check(DAY, [])
    assert (result["stats"]["prev_coverage"], result["stats"]["next_coverage"]) == (1, 1)
    days.pop(DAY + timedelta(days=1))
    assert audit.check(DAY, [])["stats"]["next_coverage"] == 0


def test_a_successful_fetch_does_not_count_as_failed(monkeypatch, tmp_path):
    sent, syncs = wire(
        monkeypatch, tmp_path, [gap(), gap()], [{"status": "behind", "remote": "r"}, {"status": "synced"}]
    )
    assert runner.run(NOW, True) == 0 and len(syncs) == 1 and sent == []
    state = json.loads((tmp_path / "status.json").read_text())
    assert "chase" not in state and state["waiting"]["unknown"] == 0
    assert "上游还没出这一期" in (tmp_path / "consensus-patrol-20261222-232500.log").read_text()


def test_wait_can_reuse_only_an_unchanged_partition(monkeypatch, tmp_path):
    sent, _ = wire(monkeypatch, tmp_path, [gap(), OK], [{"status":"synced"}])
    key = ["same"]
    monkeypatch.setattr(runner, "partition_identity", lambda day: list(key))
    assert runner.run(NOW, True) == 0
    assert runner.run(NOW + timedelta(minutes=15), True) == 0
    assert "waiting" in json.loads((tmp_path/"status.json").read_text())
    key[0] = "changed"
    assert runner.run(NOW + timedelta(minutes=30), True) == 0
    assert "waiting" not in json.loads((tmp_path/"status.json").read_text())
    assert not sent


def test_never_hide_distinct_failures_during_release_wait():
    for tag in ("api","2027.ambiguous","2027.spread"):
        result = gap()
        result["issues"][tag] = "other failure"
        assert not runner.missing(result)


def test_overdue_release_needs_attention(monkeypatch, tmp_path):
    sent, _ = wire(monkeypatch, tmp_path, [gap()], [{"status":"synced"}])
    assert runner.run(NOW+timedelta(hours=13), True) == 1
    assert len(sent)==1 and "需处理" in sent[0]


def test_a_day_that_never_arrives_is_said_once(monkeypatch, tmp_path):
    # 12-22 is still awaited at 07:40 on 12-23; by 23:25 the slot has moved on to 12-23.
    am, night = NOW + timedelta(hours=8, minutes=15), NOW + timedelta(days=1)
    later = {"stats": stats(day="2026-12-23"), "issues": {}}
    sent, syncs = wire(monkeypatch, tmp_path, [gap(), later, gap(), later], [{"status": "synced"}])
    (tmp_path / "status.json").write_text(json.dumps({"delivered": gap()["issues"]}))
    assert runner.run(am, True) == 0 and len(sent) == 1
    assert runner.run(night, True) == 0
    assert len(sent) == 3
    assert sent[1].startswith("【通知】2026-12-22") and "到最后也没出" in sent[1]
    assert sent[2].startswith("【已恢复】2026-12-23")
    state = json.loads((tmp_path / "status.json").read_text())
    assert "waiting" not in state and state["unresolved"] == ["2026-12-22"]
    log = (tmp_path / "consensus-patrol-20261223-232500.log").read_text()
    assert log.startswith("通过 2026-12-23") and "2026-12-22 那一期到最后也没出" in log
    assert runner.run(night + timedelta(minutes=15), True) == 0 and len(sent) == 3


def test_no_last_look_when_the_previous_day_arrived(monkeypatch, tmp_path):
    am, night = NOW + timedelta(hours=8, minutes=15), NOW + timedelta(days=1)
    later = {"stats": stats(day="2026-12-23"), "issues": {}}
    # Three answers only: a fourth audit would be the look back at 12-22.
    sent, syncs = wire(monkeypatch, tmp_path, [gap(), OK, later], [{"status": "synced"}])
    assert runner.run(am, True) == 0
    assert runner.run(am + timedelta(minutes=15), True) == 0
    assert "waiting" not in json.loads((tmp_path / "status.json").read_text())
    assert runner.run(night, True) == 0
    assert "到最后也没出" not in "".join(sent)
    assert "unresolved" not in json.loads((tmp_path / "status.json").read_text())


def test_two_missing_days_are_reported_when_the_slot_moves_on(monkeypatch, tmp_path):
    am, night = NOW + timedelta(hours=8, minutes=15), NOW + timedelta(days=1)
    both = gap(day="2026-12-23", prev_coverage=0)
    sent, syncs = wire(monkeypatch, tmp_path, [gap(), both, gap(), both], [{"status": "synced"}])
    assert runner.run(am, True) == 0 and len(sent) == 1
    assert runner.run(night, True) == 1
    assert len(sent) == 3 and sent[1].startswith("【通知】2026-12-22")
    assert sent[2].startswith("【需处理】2026-12-23") and "连续两天没有滚动数据" in sent[2]


def test_noon_alert_does_not_cancel_final_cross_day_check(monkeypatch, tmp_path):
    noon, night = NOW + timedelta(hours=13), NOW + timedelta(days=1)
    later = {"stats": stats(day=str(night.date())), "issues": {}}
    sent, _ = wire(monkeypatch, tmp_path, [gap(), later, gap()], [{"status": "synced"}])
    assert runner.run(noon, True) == 1
    assert runner.run(night, True) == 0
    assert json.loads((tmp_path / "status.json").read_text())["unresolved"] == [str(DAY)]
    assert sum("到最后也没出" in msg for msg in sent) == 1
