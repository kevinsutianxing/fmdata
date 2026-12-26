"""Regression tests for 2026-12-26 fmdata blind-test API & performance fixes."""
from __future__ import annotations

import os
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from fmdata import (
    config,
    data_slice,
    gfclaw_store,
    market,
    recipe_fetcher as rf,
    registry,
    research_server,
    server,
    stock_research as sr,
)


@pytest.fixture
def research_client():
    return TestClient(research_server.app)


@pytest.fixture
def isolated_store(tmp_path, monkeypatch):
    for mod in (config, registry, rf):
        monkeypatch.setattr(mod, "STORE_DIR", tmp_path)
    monkeypatch.setattr(registry, "REGISTRY_FILE", tmp_path / "registry.json")
    monkeypatch.setattr(registry, "RECIPES_DIR", tmp_path)
    return tmp_path


class TestValidateNormalization:
    def test_lowercase_suffix_normalized(self, client):
        resp = client.get("/validate?codes=002594.sz")
        assert resp.status_code == 200
        data = resp.json()
        assert data["valid"] is True
        assert data["results"] == [{"code": "002594.SZ", "name": "比亚迪", "status": "ok"}]

    def test_nondigit_ticker_rejected_without_bogus_sh_suffix(self, client):
        resp = client.get("/validate?codes=NVDA")
        assert resp.status_code == 422
        data = resp.json()
        assert data["valid"] is False
        assert data["results"] == [
            {"code": "NVDA", "name": None, "status": "fail", "error": "无效A股代码格式: NVDA"}
        ]

    def test_non_six_digit_numeric_rejected(self, client):
        resp = client.get("/validate?codes=12345")
        assert resp.status_code == 422
        data = resp.json()
        assert data["valid"] is False
        assert data["results"][0]["code"] == "12345"
        assert data["results"][0]["error"] == "无效A股代码格式: 12345"


class TestMarketFundamentalsFilter:
    @pytest.fixture
    def mock_fina(self, monkeypatch):
        df = pd.DataFrame([
            {"ts_code": "002594.SZ", "end_date": 20260930, "roe": 18.5},
            {"ts_code": "300750.SZ", "end_date": 20260930, "roe": 22.1},
            {"ts_code": "600519.SH", "end_date": 20260930, "roe": 30.0},
        ])
        monkeypatch.setattr(market, "stock_fina", lambda period=None: df.copy())
        return df

    @pytest.mark.parametrize(
        "query",
        [
            "code=002594",
            "code=002594.SZ",
            "code=002594.sz",
            "ts_code=002594",
            "ts_code=002594.sz",
        ],
    )
    def test_fundamentals_code_filtering(self, client, mock_fina, query):
        resp = client.get(f"/market/fundamentals?{query}")
        assert resp.status_code == 200
        body = resp.json()
        assert body["rows"] == 1
        assert body["data"][0]["ts_code"] == "002594.SZ"

    def test_fundamentals_without_code_preserves_all_rows(self, client, mock_fina):
        resp = client.get("/market/fundamentals")
        assert resp.status_code == 200
        assert resp.json()["rows"] == 3

    @pytest.mark.parametrize(
        "query",
        [
            "foo=bar",
            "code=002594&ts_code=002594.SZ",
            "code=",
            "code=002594&code=300750",
        ],
    )
    def test_fundamentals_rejects_bad_params(self, client, mock_fina, query):
        resp = client.get(f"/market/fundamentals?{query}")
        assert resp.status_code == 422


class TestLifecycleHeadersAndExtraMeta:
    def test_deprecated_dataset_headers_json_and_csv(self, client, isolated_store):
        (isolated_store / "macro_exports.csv").write_text("日期,今值\n2025-08-07,7.2\n")
        (isolated_store / "macro_exports.yaml").write_text(
            "name: macro_exports\nsource: akshare\nfile: macro_exports.csv\n"
            "lifecycle: deprecated\nreplaced_by: macro_trade_customs\n"
            "deprecated_reason: 金十源停更\n"
        )
        registry.register_dataset("macro_exports", {"file": "macro_exports.csv", "rows": 1})

        j = client.get("/data/macro_exports")
        assert j.status_code == 200
        assert j.headers.get("deprecation") == "true"
        assert j.headers.get("x-dataset-lifecycle") == "deprecated"
        assert j.headers.get("x-dataset-replaced-by") == "macro_trade_customs"
        assert j.json()["dataset_meta"]["lifecycle"] == "deprecated"

        c = client.get("/data/macro_exports?format=csv")
        assert c.status_code == 200
        assert c.headers.get("deprecation") == "true"
        assert c.headers.get("x-dataset-lifecycle") == "deprecated"
        assert c.headers.get("x-dataset-replaced-by") == "macro_trade_customs"
        assert "2025-08-07,7.2" in c.text

    def test_archived_and_frozen_headers_and_extra_meta_merge(self, client, isolated_store):
        (isolated_store / "daily_20260824.csv").write_text("ts_code,close\n000001.SZ,10\n")
        registry.register_dataset("daily_20260824", {"file": "daily_20260824.csv", "rows": 1})

        for fmt in ("json", "csv"):
            r = client.get(f"/data/daily_20260824?format={fmt}")
            assert r.status_code == 200
            assert r.headers.get("x-dataset-lifecycle") == "archived"
            assert "deprecation" not in r.headers

        # Merge extra_meta rather than overwriting index_weight metadata
        (isolated_store / "iw.csv").write_text("con_code,weight,trade_date\n000001.SZ,1.0,20260630\n")
        (isolated_store / "index_weight_000300_full.yaml").write_text(
            "name: index_weight_000300_full\nsource: tushare\nfile: iw.csv\nlifecycle: frozen\n"
        )
        registry.register_dataset("index_weight_000300_full", {"file": "iw.csv", "rows": 1})
        r = client.get("/data/index_weight_000300_full?limit=1")
        assert r.status_code == 200
        assert r.headers.get("x-dataset-lifecycle") == "frozen"
        body = r.json()
        assert body["selection"] == "file_head"
        assert body["latest_endpoint"] == "/market/index-weights?index=000300"
        assert body["dataset_meta"]["lifecycle"] == "frozen"


class TestResearchServerSectionsAndOpenAPI:
    def test_invalid_sections_returns_422_with_allowed_list(self, research_client):
        r = research_client.get("/research/stock/002594.SZ?sections=identity,bogus_one,bad_two")
        assert r.status_code == 422
        detail = r.json()["detail"]
        assert detail["error"] == "invalid_sections"
        assert detail["unknown"] == ["bogus_one", "bad_two"]
        assert detail["allowed"] == list(sr.SECTION_ORDER)

    def test_empty_sections_returns_422_with_allowed_list(self, research_client):
        r = research_client.get("/research/stock/002594.SZ?sections=,,,")
        assert r.status_code == 422
        detail = r.json()["detail"]
        assert detail["error"] == "invalid_sections"
        assert detail["unknown"] == []
        assert detail["allowed"] == list(sr.SECTION_ORDER)

    def test_openapi_merges_research_and_legacy_routes(self, research_client):
        research_server.app.openapi_schema = None
        r = research_client.get("/openapi.json")
        assert r.status_code == 200
        spec = r.json()
        paths = spec["paths"]
        # Research server routes
        assert "/research/stock/{code}" in paths
        assert "/research/actuals/{code}" in paths
        assert "/ask" in paths
        assert "/gfclaw/query" in paths
        # Legacy mounted server routes
        assert "/validate" in paths
        assert "/data/{name}" in paths
        assert "/market/fundamentals" in paths
        assert "/market/stock-daily" in paths
        assert "/health/data" in paths
        # Schemas from research_server preserved
        schemas = spec.get("components", {}).get("schemas", {})
        assert "SnapshotRequest" in schemas
        assert "EntityResolveRequest" in schemas
        # Legacy mount still serves live requests
        v = research_client.get("/validate?codes=002594.sz")
        assert v.status_code == 200 and v.json()["valid"] is True


class TestDataSliceDataDate:
    def test_data_date_auto_detected_without_date_col(self, tmp_path):
        csv_path = tmp_path / "soochow_etf_flow_agg.csv"
        csv_path.write_text(
            "data_date,跟踪指数代码,基金规模(亿元)\n"
            "2026-12-20,000300,100.0\n"
            "2026-12-23,000300,105.0\n"
            "2026-12-25,000300,110.0\n"
        )
        df = data_slice.scan(
            csv_path,
            limit=None, full=False, tail=None, columns=None,
            code=None, symbol=None, start="2026-12-22", end="2026-12-24",
            date_col=None,
        )
        assert list(df["data_date"]) == ["2026-12-23"]


class TestGfclawDictCache:
    def test_dict_df_mtime_cache_and_invalidation(self, tmp_path, monkeypatch):
        pq_path = tmp_path / "dict.parquet"
        pd.DataFrame([{"table_name": "t1", "incremental_col": "trade_day"}]).to_parquet(pq_path, index=False)
        monkeypatch.setattr(gfclaw_store, "DICT_SNAPSHOT", pq_path)
        monkeypatch.setattr(gfclaw_store, "_DICT_CACHE", None)

        calls = []
        orig_read = pd.read_parquet

        def counting_read(p, *a, **kw):
            calls.append(p)
            return orig_read(p, *a, **kw)

        monkeypatch.setattr(gfclaw_store.pd, "read_parquet", counting_read)

        d1 = gfclaw_store._dict_df()
        d2 = gfclaw_store._dict_df()
        assert len(calls) == 1
        assert d1 is d2

        # Modify file (size & mtime change) -> invalidates cache
        pd.DataFrame([
            {"table_name": "t1", "incremental_col": "trade_day"},
            {"table_name": "t2", "incremental_col": "post_day"},
        ]).to_parquet(pq_path, index=False)
        st = pq_path.stat()
        os.utime(pq_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

        d3 = gfclaw_store._dict_df()
        assert len(calls) == 2
        assert len(d3) == 2


class TestStockResearchParquetAndSharedIrmQa:
    def test_default_scan_big_and_chunk_size(self):
        assert sr._DEFAULT_SCAN_BIG is sr._scan_big
        assert sr._CHUNK_SIZE == 50_000

    def test_scan_big_parquet_pushdown_and_iter_batches_and_mtime_fallback(self, tmp_path, monkeypatch):
        sr._CACHE.clear()
        csv_path = tmp_path / "demo.csv"
        pq_path = tmp_path / "demo.parquet"
        csv_df = pd.DataFrame([
            {"ts_code": "002594.SZ", "val": 1, "tag": "from_csv"},
            {"ts_code": "300750.SZ", "val": 2, "tag": "from_csv"},
        ])
        pq_df = pd.DataFrame([
            {"ts_code": "002594.SZ", "val": 10, "tag": "from_pq"},
            {"ts_code": "300750.SZ", "val": 20, "tag": "from_pq"},
        ])
        csv_df.to_csv(csv_path, index=False)
        pq_df.to_parquet(pq_path, index=False)
        # Ensure parquet mtime >= csv mtime
        now_ns = time.time_ns()
        os.utime(csv_path, ns=(now_ns - 5_000_000_000, now_ns - 5_000_000_000))
        os.utime(pq_path, ns=(now_ns, now_ns))

        monkeypatch.setattr(sr, "_store_path", lambda name: csv_path)

        # 1) Pushdown code_filter reads fresh parquet
        out_push = sr._scan_big(
            "demo",
            lambda ch: sr._code_mask(ch["ts_code"], "002594", "002594.SZ"),
            usecols=["ts_code", "val", "tag"],
            cache_id="push:002594",
            code_filter=("ts_code", "002594", "002594.SZ"),
        )
        assert len(out_push) == 1
        assert out_push.iloc[0]["tag"] == "from_pq"
        assert out_push.iloc[0]["val"] == 10

        # 2) Arbitrary mask_fn without pushdown uses ParquetFile.iter_batches fallback
        out_iter = sr._scan_big(
            "demo",
            lambda ch: ch["val"] >= 20,
            usecols=["ts_code", "val", "tag"],
            cache_id="iter:ge20",
        )
        assert len(out_iter) == 1
        assert out_iter.iloc[0]["ts_code"] == "300750.SZ"
        assert out_iter.iloc[0]["tag"] == "from_pq"

        # 3) Stale parquet (CSV newer than parquet) falls back to CSV
        os.utime(csv_path, ns=(now_ns + 5_000_000_000, now_ns + 5_000_000_000))
        out_csv = sr._scan_big(
            "demo",
            lambda ch: sr._code_mask(ch["ts_code"], "002594", "002594.SZ"),
            usecols=["ts_code", "val", "tag"],
            cache_id="push:002594",
            code_filter=("ts_code", "002594", "002594.SZ"),
        )
        assert len(out_csv) == 1
        assert out_csv.iloc[0]["tag"] == "from_csv"
        assert out_csv.iloc[0]["val"] == 1

    def test_scan_big_int_code_pushdown_cb_daily_style(self, tmp_path, monkeypatch):
        sr._CACHE.clear()
        csv_path = tmp_path / "cb.csv"
        pq_path = tmp_path / "cb.parquet"
        df = pd.DataFrame([
            {"stock_code": 300750, "cb_close": 120.5},
            {"stock_code": 600519, "cb_close": 130.0},
        ])
        df.to_csv(csv_path, index=False)
        pq.write_table(pa.Table.from_pandas(df), pq_path)
        now_ns = time.time_ns()
        os.utime(csv_path, ns=(now_ns - 2_000_000_000, now_ns - 2_000_000_000))
        os.utime(pq_path, ns=(now_ns, now_ns))

        monkeypatch.setattr(sr, "_store_path", lambda name: csv_path)
        out = sr._scan_big(
            "cb_daily",
            lambda ch: sr._code_mask(ch["stock_code"].astype(str), "300750", "300750.SZ"),
            usecols=["stock_code", "cb_close"],
            cache_id="300750.SZ",
            code_filter=("stock_code", "300750", "300750.SZ"),
        )
        assert len(out) == 1
        assert float(out.iloc[0]["cb_close"]) == 120.5

    def test_irm_qa_scanned_once_across_announcements_and_hot_topics(self, tmp_path, monkeypatch):
        sr._CACHE.clear()
        csv_path = tmp_path / "irm_qa.csv"
        pq_path = tmp_path / "irm_qa.parquet"
        qa_df = pd.DataFrame([
            {
                "SECURITY_NAME": "比亚迪",
                "QUESTION": "请问固态电池进度？",
                "QUESTION_DATE": "2026-12-20 10:00:00",
                "ANSWER_CONTENT": "按计划推进。",
                "ANSWERER": "董秘",
            },
            {
                "SECURITY_NAME": "其他公司",
                "QUESTION": "无关问题",
                "QUESTION_DATE": "2026-12-20 11:00:00",
                "ANSWER_CONTENT": "回复",
                "ANSWERER": "董秘",
            },
        ])
        qa_df.to_csv(csv_path, index=False)
        qa_df.to_parquet(pq_path, index=False)
        now_ns = time.time_ns()
        os.utime(csv_path, ns=(now_ns - 2_000_000_000, now_ns - 2_000_000_000))
        os.utime(pq_path, ns=(now_ns, now_ns))

        monkeypatch.setattr(sr, "_store_path", lambda name: csv_path if name == "irm_qa" else None)
        monkeypatch.setattr(sr, "_read_small", lambda name, usecols=None: pd.DataFrame())

        disk_scans = []
        orig_pq_scan = sr._scan_big_parquet

        def counting_pq_scan(*a, **kw):
            disk_scans.append(a[0])
            return orig_pq_scan(*a, **kw)

        monkeypatch.setattr(sr, "_scan_big_parquet", counting_pq_scan)

        ann = sr._sec_announcements("002594.SZ", "002594", "2026-12-26", name="比亚迪")
        hot = sr._sec_hot_topics("002594.SZ", "002594", "2026-12-26", name="比亚迪")

        assert len(disk_scans) == 1, f"expected irm_qa to be scanned once, got {len(disk_scans)}"
        assert len(ann["互动易"]) == 1
        assert ann["互动易"][0]["QUESTION"] == "请问固态电池进度？"
        assert hot["互动易热度"]["last30d_count"] == 1
        assert len(hot["最新互动问题"]) == 1

    def test_scan_big_corrupt_parquet_falls_back_to_csv(self, tmp_path, monkeypatch):
        sr._CACHE.clear()
        csv_path = tmp_path / "broken.csv"
        pq_path = tmp_path / "broken.parquet"
        pd.DataFrame([
            {"ts_code": "002594.SZ", "val": 99},
            {"ts_code": "300750.SZ", "val": 88},
        ]).to_csv(csv_path, index=False)
        pq_path.write_bytes(b"NOT_A_PARQUET_FILE")
        now_ns = time.time_ns()
        os.utime(csv_path, ns=(now_ns - 2_000_000_000, now_ns - 2_000_000_000))
        os.utime(pq_path, ns=(now_ns, now_ns))

        monkeypatch.setattr(sr, "_store_path", lambda name: csv_path)
        out = sr._scan_big(
            "broken",
            lambda ch: sr._code_mask(ch["ts_code"], "002594", "002594.SZ"),
            usecols=["ts_code", "val"],
            cache_id="broken:002594",
            code_filter=("ts_code", "002594", "002594.SZ"),
        )
        assert len(out) == 1
        assert int(out.iloc[0]["val"]) == 99

    def test_scan_big_multi_row_group_pushdown_skips_nonmatching_groups(self, tmp_path, monkeypatch):
        sr._CACHE.clear()
        csv_path = tmp_path / "multi_rg.csv"
        pq_path = tmp_path / "multi_rg.parquet"
        df = pd.DataFrame([
            {"ts_code": "600519.SH", "payload": "rg0_a"},
            {"ts_code": "600519.SH", "payload": "rg0_b"},
            {"ts_code": "002594.SZ", "payload": "rg1_hit"},
            {"ts_code": "300750.SZ", "payload": "rg1_other"},
        ])
        df.to_csv(csv_path, index=False)
        pq.write_table(pa.Table.from_pandas(df), pq_path, row_group_size=2)
        now_ns = time.time_ns()
        os.utime(csv_path, ns=(now_ns - 2_000_000_000, now_ns - 2_000_000_000))
        os.utime(pq_path, ns=(now_ns, now_ns))

        monkeypatch.setattr(sr, "_store_path", lambda name: csv_path)
        out = sr._scan_big(
            "multi_rg",
            lambda ch: sr._code_mask(ch["ts_code"], "002594", "002594.SZ"),
            usecols=["ts_code", "payload"],
            cache_id="rg:002594",
            code_filter=("ts_code", "002594", "002594.SZ"),
        )
        assert list(out["payload"]) == ["rg1_hit"]
