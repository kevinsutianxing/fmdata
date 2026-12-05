"""POST /recipes 不做全量 registry 重建（SZ3-068 / SZ3-087，2026-12-05）。

重建要把整个 store 扫一遍，在服务进程里实测占住 5 分多钟。这组测试不碰真实 store：
配方目录换成临时目录，全量重建和首拉都打桩。

    cd /data/fmdata && python3 -m pytest -q tests/test_create_recipe_no_rebuild.py

红绿：改前的 server.py 上 2 failed（桩里抛「不该重建」），改后 2 passed。"""
import os

import pytest

import fmdata.registry as reg
from fmdata.config import REGISTRY_FILE

NAME = "zz_probe_no_rebuild"


@pytest.fixture
def hermetic(client, monkeypatch, tmp_path):
    calls = {"rebuild": 0, "fetch": []}
    monkeypatch.setattr(reg, "RECIPES_DIR", tmp_path)

    def _rebuild(*a, **k):
        calls["rebuild"] += 1
        raise AssertionError("POST /recipes 不该做全量 registry 重建")

    monkeypatch.setattr(reg, "init_registry_from_store", _rebuild)
    monkeypatch.setattr("fmdata.recipe_fetcher.fetch_dataset",
                        lambda name: calls["fetch"].append(name) or {"status": "ok", "rows": 3})
    return calls, tmp_path


def test_create_fetches_without_full_rebuild(client, hermetic):
    calls, d = hermetic
    before = os.stat(REGISTRY_FILE).st_mtime_ns
    resp = client.post("/recipes", json={"name": NAME, "source": "tushare",
                                         "fetch": {"func": "daily", "params": {"trade_date": "20261204"}}})
    assert resp.status_code == 200 and resp.json()["status"] == "created"
    assert calls["rebuild"] == 0 and calls["fetch"] == [NAME]
    assert (d / (NAME + ".yaml")).exists()
    assert os.stat(REGISTRY_FILE).st_mtime_ns == before  # 真实 registry.json 没被碰


def test_create_without_autofetch_waits_for_first_fetch(client, hermetic):
    calls, d = hermetic
    resp = client.post("/recipes", json={"name": NAME, "source": "tushare",
                                         "fetch": {"func": "daily", "params": {}}, "_auto_fetch": False})
    assert resp.status_code == 200 and resp.json()["fetch_result"] is None
    assert calls["rebuild"] == 0 and calls["fetch"] == [] and (d / (NAME + ".yaml")).exists()
