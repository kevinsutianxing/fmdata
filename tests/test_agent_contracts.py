"""Offline contract tests with no production store or upstream writes."""
import json
import os
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import pytest

from fmdata import config, recipe_fetcher as rf, registry, server, stock_research as sr
from fmdata.safe_io import save_csv


@pytest.fixture
def isolated(tmp_path, monkeypatch):
    for mod in (config, registry, rf):
        monkeypatch.setattr(mod, "STORE_DIR", tmp_path)
    monkeypatch.setattr(registry, "REGISTRY_FILE", tmp_path / "registry.json")
    monkeypatch.setattr(registry, "RECIPES_DIR", tmp_path)
    return tmp_path


@pytest.mark.parametrize("pq", [False, True])
def test_slice(pq, client, isolated):
    data = pd.DataFrame({"symbol": ["B", "A", "B", "A"], "date": [20261101, 20261102, 20261103, 20261104]})
    data.to_csv(isolated / "x.csv", index=False)
    if pq:
        data.to_parquet(isolated / "x.parquet")
    registry.register_dataset("x", {"file": "x.csv"})
    assert client.get("/data/x?symbol=A&start=2026-11-02&tail=1&columns=date").json()["data"] == [{"date": 20261104}]
    assert client.get("/data/x?symbol=A&limit=1").json()["data"][0]["date"] == 20261102
    for q in ("symbo=A", "limit=0", "columns=unknown", "start=20260231", "tail=1&limit=1", "symbol=A&symbol=B"):
        assert client.get("/data/x?" + q).status_code == 422


def test_no_future_price(monkeypatch):
    db = pd.DataFrame({"ts_code": ["000001.SZ"] * 2, "trade_date": [20261031, 20261214], "pb": [1., 2.]})
    monkeypatch.setattr(sr, "_read_small", lambda *a: db)
    assert sr._sec_valuation("000001.SZ", "000001", "2026-11-02")["latest"]["pb"] == 1.
    assert sr._sec_valuation("000001.SZ", "000001", "2025-11-02")["status"] == "empty"


def test_no_ticker_bypass(tmp_path, monkeypatch):
    from fmdata import gfclaw_store as g
    monkeypatch.setattr(g, "GFCLAW_ROOT", tmp_path)
    folder = tmp_path / "eq" / "snapshot"
    folder.mkdir(parents=True)
    pd.DataFrame({"local_id": [1, 2]}).to_parquet(folder / "a.parquet")
    with pytest.raises(ValueError, match="ticker_id"):
        g.query("eq", ticker_id=123)


def test_history_concurrent(tmp_path):
    path = tmp_path / "x.csv"
    def write(i):
        save_csv(path, pd.DataFrame({"ts_code": ["A"], "trade_date": [20261201 + i]}), True)
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(write, list(range(10)) * 2))
    assert list(pd.read_csv(path).trade_date) == list(range(20261201, 20261211))
    with pytest.raises(ValueError):
        save_csv(path, pd.DataFrame({"wrong": [1]}), True)
    assert len(pd.read_csv(path)) == 10


def test_factor_isolation(client, admin_headers, isolated, monkeypatch):
    script = Path(__file__).resolve().parents[1] / "store/scripts/factor_query.py"
    monkeypatch.setitem(rf.AGENT_SCRIPT_ALLOWLIST, "factor_query", str(script))
    monkeypatch.setenv("FMDATA_STORE_DIR", str(isolated))
    monkeypatch.setenv("FMDATA_QUERY_LOCK", str(isolated / "query.lock"))
    (isolated / "factor_query.yaml").write_text(json.dumps({
        "name": "factor_query", "source": "agent", "file": "factors/factor_query.csv",
        "fetch": {"command": "python3 " + str(script)}}))
    folder = isolated / "csi1800_data"
    folder.mkdir()
    pd.DataFrame({"ym": ["202611"] * 2, "ts_code": ["A", "B"], "x": [2., 3.]}).to_parquet(folder / "cons7_monthly_test.parquet")
    def query(code, date="202611", fid="cons.x"):
        return client.post("/fetch/factor_query", json={"params": {
            "factor_id": fid, "trade_date": date, "ts_code": code}}, headers=admin_headers)
    with ThreadPoolExecutor(2) as pool:
        replies = list(pool.map(query, ["A", "B"]))
    for code, reply in zip(["A", "B"], replies):
        assert reply.status_code == 200, reply.text
        url = reply.json()["result_url"]
        assert client.get(url).status_code == 403
        assert "," + code + "," in client.get(url, headers=admin_headers).text
    assert query("A", "20261102").status_code == 422
    assert query("A", "20261102", "sw2.BP").status_code == 422
    assert not any(".queries" in str(p) for p in registry.csv_search_order())


def test_calendar(tmp_path):
    from scripts.fetch_ashare_market_brief import recent_sessions
    from types import SimpleNamespace
    path = tmp_path / "cal.csv"
    path.write_text("cal_date,is_open\n20261211,1\n20261212,0\n20261214,1\n20261216,1\n")
    assert recent_sessions(SimpleNamespace(trade_cal=lambda **k: pd.DataFrame()), "20261215", path) == ["20261211", "20261214"]


def test_reload(isolated, monkeypatch):
    from fmdata import reference
    monkeypatch.setattr(reference, "REFERENCE_DIR", isolated)
    path = isolated / "trade_calendar.csv"
    for i in [1, 2]:
        path.write_text("cal_date\n" + str(i) + "\n")
        os.utime(path, (i, i))
        assert reference.trade_calendar().cal_date.iat[0] == i
        registry.register_dataset("x", {"rows": i})
        registry.get_dataset("x")["rows"] = 0
        assert registry.get_dataset("x")["rows"] == i


def test_cache(monkeypatch):
    from fmdata.fetcher import AkshareFetcher
    a, b = AkshareFetcher(), AkshareFetcher()
    assert a._limiter is b._limiter
    a._cache.set("test", pd.DataFrame({"x": [1]}))
    copy = b._cache.get("test")
    copy.iloc[0, 0] = 2
    assert copy.iloc[0, 0] == 2
    assert a._cache.get("test").iloc[0, 0] == 1


def test_worker_isolation(monkeypatch):
    monkeypatch.setenv("HTTP_PROXY", "sentinel")
    monkeypatch.setattr(rf, "_set_requests_proxy", lambda p: pytest.fail("parent proxy mutation"))
    def run(argv, **kw):
        assert argv[-1] == "fmdata.proxy_worker"
        return rf.subprocess.CompletedProcess(argv, 0, '{"status":"ok"}')
    monkeypatch.setattr(rf.subprocess, "run", run)
    assert rf.RecipeFetcher().fetch({"source": "akshare"})["status"] == "ok"
    assert os.environ["HTTP_PROXY"] == "sentinel"


def test_invalid_recipe(client, isolated):
    (isolated / "bad.yaml").write_text("key: [")
    assert client.get("/recipes/bad").status_code == 422


@pytest.mark.parametrize("message,status", [("script not in allowlist", 403), ("RETIRED: old", 410),
                                          ("upstream timeout", 504), ("provider failed", 502)])
def test_error_status(client, isolated, monkeypatch, message, status):
    (isolated / "x.yaml").write_text("name: x\nsource: tushare\n")
    monkeypatch.setattr(rf, "fetch_dataset", lambda *a, **k: {"status": "error", "message": message})
    assert client.post("/fetch/x").status_code == status


def test_discovery(client, isolated):
    (isolated / "factor_catalog.yaml").write_text("name: factor_catalog\nfile: catalog.csv\n")
    (isolated / "catalog.csv").write_text("source,name\nsw2,A\ncons,B\n")
    registry.register_dataset("factor_catalog", {"file": "catalog.csv", "rows": 0})
    assert client.get("/search?q=factor_catalog").json()["results"][0]["rows"] == 2
    assert client.get("/data/factor_catalog?source=sw2").json()["rows"] == 1


@pytest.mark.parametrize("days", [["20261101","20261201"], [20261101,20261201], ["2026-11-01","2026-12-01"]])
def test_group_bounds(tmp_path, days):
    from fmdata.data_slice import _groups
    from pyarrow.parquet import ParquetFile
    path = tmp_path / "bounds.parquet"
    pd.DataFrame({"date": days}).to_parquet(path, row_group_size=1)
    pq = ParquetFile(path)
    assert _groups(pq, "date", "20261201", None) == [1]
    assert _groups(pq, "date", None, "20261031") == []
    assert _groups(pq, "date", "20261101", "20261201") == [0, 1]


def test_slice_ts_code_against_6digit_and_suffixed(client, isolated):
    pd.DataFrame({"SECURITY_CODE": ["000001", "600519"], "val": [1, 2]}).to_csv(isolated / "c6.csv", index=False)
    pd.DataFrame({"ts_code": ["000001.SZ", "000001.SH"], "val": [10, 20]}).to_csv(isolated / "ts.csv", index=False)
    registry.register_dataset("c6", {"file": "c6.csv"})
    registry.register_dataset("ts", {"file": "ts.csv"})
    assert client.get("/data/c6?code=000001.SZ").json()["data"] == [{"SECURITY_CODE": "000001", "val": 1}]
    assert client.get("/data/ts?code=000001.SZ").json()["data"] == [{"ts_code": "000001.SZ", "val": 10}]
    assert client.get("/data/ts?code=000001.SH").json()["data"] == [{"ts_code": "000001.SH", "val": 20}]


def test_data_validate_first(client, isolated, monkeypatch):
    from fmdata import reference
    pd.DataFrame({"ts_code": ["000001.SZ"], "val": [1]}).to_csv(isolated / "v.csv", index=False)
    registry.register_dataset("v", {"file": "v.csv"})
    monkeypatch.setattr(reference, "stock_list", lambda: pd.DataFrame({"ts_code": ["000001.SZ"], "name": ["平安银行"]}))
    assert client.get("/data/v?validate_first=true").status_code == 200
    assert client.get("/data/v?code=000001&validate_first=true").status_code == 200
    bad = client.get("/data/v?code=999999&validate_first=true")
    assert bad.status_code == 422 and bad.json()["error"] == "invalid_code"


def test_proxy_worker_preserves_masked_stderr(monkeypatch):
    def fail(argv, **kw):
        return rf.subprocess.CompletedProcess(argv, 1, "", "ProxyError via http://secretuser:secretpwd@1.2.3.4:8080")
    monkeypatch.setattr(rf.subprocess, "run", fail)
    res = rf.RecipeFetcher().fetch({"name": "demo", "source": "akshare"})
    assert res["status"] == "error" and "exit 1" in res["message"]
    assert "secretpwd" not in res["stderr"] and "//***@1.2.3.4:8080" in res["stderr"]


def test_locked_reentrant_and_save_registry(isolated):
    from fmdata.safe_io import locked
    target = isolated / "registry.json"
    with locked(target):
        with locked(target):
            registry.save_registry({"version": 2, "datasets": {"a": {"rows": 1}}})
    assert registry.get_dataset("a")["rows"] == 1
