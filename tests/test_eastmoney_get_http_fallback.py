"""fmdata.recipe_fetcher.eastmoney_get：同一个出口 IP 上 443 取不到就走 80（2026-12-03，台账 SZ3-069）的离线测试。

不联网、不抽代理：requests.Session.get 换成假的，按地址给回包；代理池几个函数换成假的，只记次数。
只有东财行情主机才降成 http，别的地址一律不降（下面有专门的用例）。"""
import requests

from fmdata import recipe_fetcher as rf

KLINE = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
KLINE_80 = "http://push2his.eastmoney.com/api/qt/stock/kline/get"
DATACENTER = "https://datacenter-web.eastmoney.com/api/data/v1/get"
OK = {"rc": 0, "data": {"klines": ["2026-12-02,9694.20,9626.80"]}}
OK_80 = {"rc": 0, "data": {"klines": ["2026-12-01,9659.24,9883.19"]}}
REFUSED = requests.exceptions.ProxyError("Unable to connect to proxy")
NOT_JSON = ValueError("Expecting value: line 1 column 1 (char 0)")


def test_http_twin_only_for_quote_hosts():
    assert rf._em_http_twin(KLINE) == KLINE_80
    assert rf._em_http_twin("https://17.push2.eastmoney.com/api/qt/clist/get") == \
        "http://17.push2.eastmoney.com/api/qt/clist/get"
    assert rf._em_http_twin("https://push2.eastmoney.com/api/qt/stock/get") == \
        "http://push2.eastmoney.com/api/qt/stock/get"
    assert rf._em_http_twin(DATACENTER) is None  # 数据中心接口不走明文
    assert rf._em_http_twin(KLINE_80) is None  # 已经是 http
    assert rf._em_http_twin("https://xpush2.eastmoney.com/api/qt/stock/get") is None
    assert rf._em_http_twin("https://push2.eastmoney.com.example.net/x") is None


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class FakePool:
    """假的代理池：抽 IP、标记失效各记次数，用量日志只记事件名。"""

    def __init__(self):
        self.pulls, self.invalidated, self.events = 0, 0, []

    def get(self, force_new=False):
        self.pulls += 1
        return "http://user:pw@10.0.0.%d:8000" % self.pulls

    def failed(self):
        self.invalidated += 1

    def log(self, event, pool, extra=""):
        self.events.append(event)


def offline(monkeypatch, behavior):
    """behavior(地址, 当前是第几个 IP) 返回 dict = 这个地址正常回包，返回异常 = 这个地址取不到。"""
    pool, calls = FakePool(), []

    def fake_get(self, url, params=None, timeout=None):
        calls.append(url)
        result = behavior(url, pool.pulls)
        if isinstance(result, Exception):
            raise result
        return FakeResponse(result)

    monkeypatch.setattr(rf, "_get_qg_proxy", pool.get)
    monkeypatch.setattr(rf, "_set_requests_proxy", lambda url: None)
    monkeypatch.setattr(rf, "_qg_ip_failed", pool.failed)
    monkeypatch.setattr(rf, "_qg_usage_log", pool.log)
    monkeypatch.setattr(requests.Session, "get", fake_get)
    monkeypatch.setattr("time.sleep", lambda s: None)
    return pool, calls


def test_https_ok_never_uses_http(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: OK)
    assert rf.eastmoney_get(KLINE, {"secid": "251.SOX"}) is OK
    assert calls == [KLINE]
    assert (pool.pulls, pool.invalidated, pool.events) == (1, 0, [])


def test_https_refused_uses_http_on_same_ip(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED if url == KLINE else OK_80)
    assert rf.eastmoney_get(KLINE, {"secid": "251.SOX"}) is OK_80
    assert calls == [KLINE, KLINE_80]
    assert (pool.pulls, pool.invalidated, pool.events) == (1, 0, ["http_fallback"])


def test_https_non_json_also_tries_http(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: NOT_JSON if url == KLINE else OK_80)
    assert rf.eastmoney_get(KLINE, {"secid": "251.SOX"}) is OK_80
    assert calls == [KLINE, KLINE_80]
    assert (pool.pulls, pool.invalidated, pool.events) == (1, 0, ["http_fallback"])


def test_both_fail_drops_ip_and_moves_on(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED if n == 1 else OK)
    assert rf.eastmoney_get(KLINE, {"secid": "251.SOX"}) is OK
    assert calls == [KLINE, KLINE_80, KLINE]
    assert (pool.pulls, pool.invalidated, pool.events) == (2, 1, [])


def test_all_fail_gives_up_after_max_tries(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED)
    assert rf.eastmoney_get(KLINE, {"secid": "251.SOX"}, max_tries=3) is None
    assert calls == [KLINE, KLINE_80] * 3
    assert (pool.pulls, pool.invalidated, pool.events) == (3, 3, [])


def test_other_host_never_downgraded(monkeypatch):
    pool, calls = offline(monkeypatch, lambda url, n: REFUSED if n == 1 else OK)
    assert rf.eastmoney_get(DATACENTER, {"reportName": "X"}) is OK
    assert calls == [DATACENTER, DATACENTER]  # 第一个 IP 被拒后直接换 IP，没有试 http
    assert (pool.pulls, pool.invalidated, pool.events) == (2, 1, [])


def test_empty_pool_returns_none_without_request(monkeypatch):
    calls = []
    monkeypatch.setattr(rf, "_get_qg_proxy", lambda force_new=False: None)
    monkeypatch.setattr(requests.Session, "get",
                        lambda self, url, params=None, timeout=None: calls.append(url))
    monkeypatch.setattr("time.sleep", lambda s: None)
    assert rf.eastmoney_get(KLINE, {"secid": "251.SOX"}, max_tries=2) is None
    assert calls == []
