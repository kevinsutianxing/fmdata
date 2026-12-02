"""scripts/fetch_index_global_monitor.py 东财 kline 的 https→http 回退（2026-12-03）的离线测试。

不联网、不抽代理：requests.Session.get 换成假的，按地址给回包；代理池三个函数换成假的，只记次数。"""
import importlib.util
import os

import pytest
import requests

import fmdata.recipe_fetcher as rf

SCRIPT = os.environ.get("IGM_SCRIPT", "/home/ubuntu/fmdata/scripts/fetch_index_global_monitor.py")
if "def em_kline_json(" not in open(SCRIPT, encoding="utf-8").read():
    pytest.skip("脚本里没有 em_kline_json，是没加回退的旧版。部署之前请用 IGM_SCRIPT 指向新脚本。",
                allow_module_level=True)
spec = importlib.util.spec_from_file_location("fetch_index_global_monitor", SCRIPT)
igm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(igm)

HTTPS, HTTP = igm.KLINE_URL, igm.KLINE_URL_HTTP
OK_HTTPS = {"data": {"name": "费城半导体指数", "klines": ["2026-12-02,9694.20,9626.80"]}}
OK_HTTP = {"data": {"name": "费城半导体指数", "klines": ["2026-12-01,9659.24,9883.19"]}}
REFUSED = requests.exceptions.ProxyError("Unable to connect to proxy")


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class FakePool:
    """假的代理池：抽 IP、设代理、标记失效各记一次数。"""

    def __init__(self):
        self.pulls, self.invalidated, self.proxies = 0, 0, []

    def get(self, force_new=False):
        self.pulls += 1
        return "http://user:pw@10.0.0.%d:8000" % self.pulls

    def set_proxy(self, url):
        self.proxies.append(url)

    def failed(self):
        self.invalidated += 1


def offline(monkeypatch, behavior):
    """behavior(地址, 当前是第几个 IP) 返回 dict = 这个地址正常回包，返回异常 = 这个地址连不上。"""
    pool, calls = FakePool(), []

    def fake_get(self, url, params=None, timeout=None):
        calls.append(url)
        result = behavior(url, pool.pulls)
        if isinstance(result, Exception):
            raise result
        return FakeResponse(result)

    monkeypatch.setattr(rf, "_get_qg_proxy", pool.get)
    monkeypatch.setattr(rf, "_set_requests_proxy", pool.set_proxy)
    monkeypatch.setattr(rf, "_qg_ip_failed", pool.failed)
    monkeypatch.setattr(requests.Session, "get", fake_get)
    monkeypatch.setattr("time.sleep", lambda s: None)
    return pool, calls


def test_http_url_is_port_80_of_kline_url():
    assert HTTP == HTTPS.replace("https://", "http://")
    assert HTTP == "http://push2his.eastmoney.com/api/qt/stock/kline/get"


def test_https_ok_never_uses_http(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: OK_HTTPS)
    assert igm.em_kline_json({"secid": "251.SOX"}) is OK_HTTPS
    assert calls == [HTTPS]
    assert (pool.pulls, pool.invalidated) == (1, 0)


def test_https_refused_uses_http_on_same_ip(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED if url == HTTPS else OK_HTTP)
    assert igm.em_kline_json({"secid": "251.SOX"}) is OK_HTTP
    assert calls == [HTTPS, HTTP]
    assert (pool.pulls, pool.invalidated) == (1, 0)


def test_both_fail_drops_ip_and_moves_on(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED if n == 1 else OK_HTTPS)
    assert igm.em_kline_json({"secid": "251.SOX"}) is OK_HTTPS
    assert calls == [HTTPS, HTTP, HTTPS]
    assert (pool.pulls, pool.invalidated) == (2, 1)


def test_all_fail_gives_up_after_max_tries(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED)
    assert igm.em_kline_json({"secid": "251.SOX"}, max_tries=3) is None
    assert calls == [HTTPS, HTTP] * 3
    assert (pool.pulls, pool.invalidated) == (3, 3)


def test_empty_pool_returns_none_without_request(monkeypatch):
    monkeypatch.setattr(rf, "_get_qg_proxy", lambda force_new=False: None)
    calls = []
    monkeypatch.setattr(requests.Session, "get",
                        lambda self, url, params=None, timeout=None: calls.append(url))
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert igm.em_kline_json({"secid": "251.SOX"}, max_tries=2) is None
    assert calls == []
