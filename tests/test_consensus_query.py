from datetime import date, timedelta

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from fmdata import consensus as c
from fmdata import consensus_query as q
from fmdata.research_server import app
from fmdata.revisions import rolling_changes, series

D = date(2026, 12, 21)
N = {
    "宁德时代": {"300750.SZ"},
    "300750": {"300750.SZ"},
    "比亚迪": {"002594.SZ"},
    "002594": {"002594.SZ"},
    "重名": {"123456.SZ", "654321.SH"},
}


@pytest.fixture(autouse=True)
def demo(monkeypatch):
    monkeypatch.setattr(q, "master", lambda: N)
    monkeypatch.setattr(q, "today", lambda: D + timedelta(days=1))


def sample(when, tag, value, delay=0, base="2025-12-31"):
    return {
        "sample_day": when,
        "rolling_type_tag": tag,
        "eps_value": value,
        "source_updated_at": when + timedelta(days=delay),
        "benchmark_horizon_day": base,
    }


def test_codes():
    assert q.parse("请从fmdata查宁德时代、002594.SZ和宁德时代昨天的一致预期") == (
        ["300750.SZ", "002594.SZ"],
        str(D),
        None,
        "research",
    )
    assert q.parse("回测宁德时代截至2026年11月30日的滚动一致预期")[1:] == (
        "2026-11-30",
        "2026-11-01",
        "pit",
    )
    assert q.parse("SZ300750近一个月EPS")[2] == "2026-11-23"
    assert q.parse("300750从2026-11-21到2026-12-21的FTTM")[1:3] == (
        str(D),
        "2026-11-21",
    )
    assert q.parse("宁德时代12月21日盈利预测")[1] == str(D)


@pytest.mark.parametrize(
    "s",
    [
        "",
        "宁德时代天气",
        "股票一致预期",
        "300750.SH一致预期",
        "重名盈利预测",
        "宁德时代2026-02-30滚动预期",
        "比亚迪近600天EPS",
        "比亚迪与未知公司、宁德时代的EPS",
    ],
)
def test_reject(s):
    with pytest.raises(HTTPException):
        q.parse(s)


def test_pit_series():
    late = sample(D, "FTTM", 1, 1)
    assert series([late], D, D, False) == []
    assert series([late], D, D + timedelta(days=1), True) == []
    assert series([late], D, D + timedelta(days=1), False)[0]["late_update"]


def test_roll_vs_revisions():
    rows = []
    for delta in (0, 7, 30, 60, 90):
        t = D - timedelta(days=delta)
        rows.extend(
            [
                sample(t, "FTTM", 20 - delta / 100),
                sample(t, "FY1", 10),
                sample(t, "FY2", 20),
            ]
        )
    vals = rolling_changes(rows, c.annual(rows, D)["FTTM"], D)
    assert [v["window_days"] for v in vals] == [7, 30, 60, 90]
    assert all(v["raw_pct"] > 0 and v["adjusted_pct"] == 0 for v in vals)
    rows[4]["source_updated_at"] = D
    assert (
        rolling_changes(rows, c.annual(rows, D)["FTTM"], D)[0]["adjusted_pct"] is None
    )


def test_year_rollover():
    end = date(2027, 1, 4)
    old = end - timedelta(days=7)
    rows = [
        sample(old, "FY2", 10),
        sample(old, "FY3", 12),
        sample(old, "FTTM", 9),
        sample(end, "FY1", 10, base="2026-12-31"),
        sample(end, "FY2", 12, base="2026-12-31"),
        sample(end, "FTTM", 10, base="2026-12-31"),
    ]
    v = rolling_changes(rows, c.annual(rows, end)["FTTM"], end)
    assert v[0]["adjusted_pct"] == 0 and v[0]["raw_pct"] > 0
    assert v[1]["adjusted_pct"] is None and v[1]["gap"]


def test_routes(monkeypatch):
    client = TestClient(app)
    assert "一致预期查询" in client.get("/ask").text
    assert (
        client.get(
            "/ask", params={"q": "回测宁德时代的EPS", "mode": "research"}
        ).status_code
        == 422
    )
    assert client.get("/research/consensus/300750?as_of=2099-12-31").status_code == 422
    assert (
        client.get("/research/consensus/batch?codes=300750,300750.SH").status_code
        == 422
    )
    assert (
        client.get(
            "/research/consensus/300750/series?start=2026-12-01&end=2026-11-01"
        ).status_code
        == 422
    )
    assert client.get("/research/consensus/300750?mode=other").status_code == 422
    seen = []

    def fake(table, codes, low, end, frozen):
        seen.append((table, frozen))
        if table != c.ROLL or frozen:
            return []
        return [
            dict(sample(D, tag, 5 + i), ticker_id=code)
            for i, code in enumerate(codes)
            for tag in ("FTTM", "FY1")
        ]

    monkeypatch.setattr(c, "load", fake)
    monkeypatch.setattr(q.sr, "_today_shanghai_ymd", lambda: "20261222")
    monkeypatch.setattr(
        q.sr, "_lookup_stock_master", lambda code: ({"ts_code": code}, None)
    )
    monkeypatch.setattr(q.sr, "_resolve_name_as_of", lambda *args: ("sample", [], None))
    d = client.get("/ask", params={"q": "昨天宁德时代和比亚迪滚动一致预期"}).json()
    assert d["count"] == 2 and [x["fttm"]["eps"] for x in d["results"]] == [5, 6]
    assert len(seen) == 3 and not any(f for _, f in seen)
    d = client.get("/research/consensus/宁德时代?as_of=2026-12-21&mode=pit").json()
    assert d["fttm"] is None and d["frozen_only"] and all(f for _, f in seen[-3:])


@pytest.mark.parametrize(
    ("text", "start", "end"),
    [
        ("2026年11月", "2026-11-01", "2026-11-30"),
        ("2026-11", "2026-11-01", "2026-11-30"),
        ("12月", "2026-12-01", "2026-12-22"),
        ("2026年11月21日到12月21日", "2026-11-21", "2026-12-21"),
        ("2025年12月21日到1月2日", "2025-12-21", "2026-01-02"),
        ("上周", "2026-12-14", "2026-12-20"),
        ("2024年2月", "2024-02-01", "2024-02-29"),
        ("20261221", "2026-11-22", "2026-12-21"),
    ],
)
def test_calendar(text, start, end):
    assert q.parse("查宁德时代" + text + "的滚动一致预期")[1:3] == (end, start)


def test_extra_clause():
    assert len(q.parse("查询宁德时代和比亚迪的一致预期，看看有没有上调")[0]) == 2
    with pytest.raises(HTTPException):
        q.parse("查询宁德时代2026年13月一致预期")


def test_empty_row_is_not_a_data_point():
    prior = D - timedelta(days=1)
    rows = [sample(prior, "FTTM", 1.3), sample(D, "FTTM", None)]
    assert c.annual(rows, D)["FTTM"]["as_of"] == str(prior)
    assert len(series(rows, prior, D, False)) == 1
    assert not c.annual(rows, prior + timedelta(days=8))
    assert c.annual([sample(D, "FTTM", 0)], D)["FTTM"]["eps"] == 0
    same_day = [sample(D, "FTTM", 1.3), sample(D, "FTTM", None, 1)]
    assert not c.annual(same_day, D, known_by=D + timedelta(days=1))


def test_late_revision_is_separate():
    t = D - timedelta(days=90)
    rows = [sample(t, "FTTM", 10, 1), sample(D, "FTTM", 11)]
    latest = c.annual(rows, D)["FTTM"]
    pit = rolling_changes(rows, latest, D)[-1]
    research = rolling_changes(rows, latest, D, show_restated=True)[-1]
    assert "restated" not in pit
    assert research["raw_pct"] is None and research["restated"]["raw_pct"] == 10
    assert not research["restated"]["eligible_for_backtest"]


def test_missing_partition_keeps_remaining_observations(monkeypatch, tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    monkeypatch.setattr(c.gf, "GFCLAW_ROOT", tmp_path)
    month = tmp_path / c.ROLL / "period=2025-12"
    month.mkdir(parents=True)
    day = date(2025, 12, 21)
    item = dict(
        sample(day, "FTTM", 3, base="2024-12-31"),
        ticker_id="300750.SZ",
        net_profit_value=100,
        revenue_value=200,
    )
    pq.write_table(pa.Table.from_pylist([item]), month / "test.parquet")
    rows = c.load(c.ROLL, ["300750.SZ"], date(2025, 11, 1), day, False)
    assert rows.missing == ["2025-11"] and len(rows) == 1
    assert c.annual(rows, day)["FTTM"]["eps"] == 3
