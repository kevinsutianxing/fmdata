"""fmdata-governance.py 的离线测试（2026-12-01，台账 SZ3-006 追记 / SZ3-066）。

不连 fmdata、不读真的 store 和抓取日志：模块按文件路径导入，配方、数据文件、日志都指到 tmp_path，
fmdata 的 HTTP 调用换成进程内桩，时钟固定在 NOW。生产布局（/data/fmdata）和隔离副本布局同形。
"""
import importlib.util
import os
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOW = datetime(2026, 12, 1, 10, 0).timestamp()


@pytest.fixture
def gov():
    spec = importlib.util.spec_from_file_location(
        "gov_audit_under_test", ROOT / "scripts" / "fmdata-governance.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["gov_audit_under_test"] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------- 刷新循环：static 表与带 retired 的配方不再直刷 ----------

@pytest.mark.parametrize("info, expected", [
    ({"source": "static"}, True),
    ({"source": "sw_mcp"}, False),
    ({"source": "agent", "_auto_fetch": False}, False),   # agent 配方照刷，_auto_fetch 不是这里的开关
    ({}, False),
])
def test_unfetchable_recipe(gov, info, expected):
    assert gov._unfetchable_recipe(info) is expected


def test_recipe_retired_reads_top_level_field(gov, tmp_path, monkeypatch):
    rec = tmp_path / "fmdata" / "store" / "recipes"
    rec.mkdir(parents=True)
    (rec / "a.yaml").write_text(
        'name: a\ndescription: |\n  retired: 出现在描述里不算\n', encoding="utf-8")
    (rec / "b.yaml").write_text(
        '_auto_fetch: false\nretired: "2026-11-17 退役"\nname: b\n', encoding="utf-8")
    monkeypatch.setattr(gov, "HOME", str(tmp_path))
    assert gov._recipe_retired("a") is False
    assert gov._recipe_retired("b") is True
    assert gov._recipe_retired("missing") is False


# ---------- 新鲜度审计：htsc_global_macro_factors 看抓取日志 ----------

GLOBAL = "[{} 08:27:05] global: 服务端619行(2015-01-02..{}), 新增冻结 0 行\n"
HK = "[{} 08:27:27] htsc_hk_short_selling.csv: 服务端304行(2021-02-07..{}), 新增冻结 {} 行\n"
EMO = "[{} 08:27:21] htsc_market_emotion.csv: 服务端1499行(2020-09-22..{}), 新增冻结 {} 行\n"


def _verdict_files(tmp_path, monkeypatch, gov, log_text, local_max):
    log = tmp_path / "fetch_htsc_mcp.log"
    if log_text is not None:
        log.write_text(log_text, encoding="utf-8")
    monkeypatch.setattr(gov, "HTSC_GLOBAL_LOG", str(log))
    csv_path = tmp_path / "htsc_global_macro_factors.csv"
    csv_path.write_text("date,增长\n" + f"{local_max},1.0\n", encoding="utf-8")
    return csv_path


def test_ok_and_upstream_stalled(tmp_path, monkeypatch, gov):
    p = _verdict_files(tmp_path, monkeypatch, gov,
                       GLOBAL.format("2026-11-24", "2026-11-06")
                       + GLOBAL.format("2026-12-01", "2026-11-06"), "2026-11-06")
    verdict, note = gov._htsc_log_verdict("htsc_global_macro_factors", p, NOW)
    assert verdict == "ok" and "上游停更" in note and "2026-11-06" in note


def test_ok_and_fresh(tmp_path, monkeypatch, gov):
    p = _verdict_files(tmp_path, monkeypatch, gov,
                       GLOBAL.format("2026-11-27", "2026-11-20"), "2026-11-20")
    verdict, note = gov._htsc_log_verdict("htsc_global_macro_factors", p, NOW)
    assert verdict == "ok" and "上游停更" not in note


def test_stale_when_fetch_too_old(tmp_path, monkeypatch, gov):
    p = _verdict_files(tmp_path, monkeypatch, gov,
                       GLOBAL.format("2026-11-22", "2026-11-20"), "2026-11-20")
    verdict, note = gov._htsc_log_verdict("htsc_global_macro_factors", p, NOW)
    assert verdict == "stale" and "超过 9 天" in note and "2026-11-22" in note


def test_fetch_just_inside_window_is_ok(tmp_path, monkeypatch, gov):
    p = _verdict_files(tmp_path, monkeypatch, gov,
                       GLOBAL.format("2026-11-23", "2026-11-20"), "2026-11-20")
    assert gov._htsc_log_verdict("htsc_global_macro_factors", p, NOW)[0] == "ok"


def test_stale_when_local_behind_server(tmp_path, monkeypatch, gov):
    p = _verdict_files(tmp_path, monkeypatch, gov,
                       GLOBAL.format("2026-12-01", "2026-11-27"), "2026-11-20")
    verdict, note = gov._htsc_log_verdict("htsc_global_macro_factors", p, NOW)
    assert verdict == "stale" and "本地最新 2026-11-20" in note and "2026-11-27" in note


@pytest.mark.parametrize("log_text", [
    None,                                                     # 日志不存在
    "[2026-12-01 08:27:05] quadrant: 某表 158行x2指标, 新增长表 0 行\n",   # 没有 global 行
    "[2026-12-01 08:27:05] global: 无数据\n",                  # global 行解析不了
])
def test_unjudgeable_log_returns_none(tmp_path, monkeypatch, gov, log_text):
    p = _verdict_files(tmp_path, monkeypatch, gov, log_text, "2026-11-06")
    assert gov._htsc_log_verdict("htsc_global_macro_factors", p, NOW)[0] is None


def _audit_env(tmp_path, monkeypatch, gov, log_text):
    """搭一棵小 store（配方 1 个 + 数据 2 个）和一份抓取日志，时钟与 fmdata 调用都换成桩。"""
    fm = tmp_path / "fmdata"
    (fm / "store" / "recipes").mkdir(parents=True)
    (fm / "store" / "recipes" / "htsc_global_macro_factors.yaml").write_text(
        "file: data/htsc/htsc_global_macro_factors.csv\n", encoding="utf-8")
    csv_path = fm / "store" / "data" / "htsc" / "htsc_global_macro_factors.csv"
    csv_path.parent.mkdir(parents=True)
    csv_path.write_text("date,增长\n2026-11-06,1.0\n", encoding="utf-8")
    os.utime(csv_path, (NOW - 20 * 86400, NOW - 20 * 86400))      # mtime 停在 20 天前
    plain = fm / "store" / "market" / "plain.csv"
    plain.parent.mkdir(parents=True)
    plain.write_text("date,x\n2026-12-01,1\n", encoding="utf-8")
    (fm / "logs").mkdir()
    log = fm / "logs" / "fetch_htsc_mcp.log"
    log.write_text(log_text, encoding="utf-8")

    monkeypatch.setattr(gov, "HOME", str(tmp_path))
    monkeypatch.setattr(gov, "HTSC_GLOBAL_LOG", str(log))
    monkeypatch.setattr(gov, "time", SimpleNamespace(time=lambda: NOW))
    monkeypatch.setattr(gov, "_freshness_floor_epoch", lambda: NOW - 48 * 3600)
    monkeypatch.setattr(gov, "SCRIPT_FED_HEARTBEATS", {})
    monkeypatch.setattr(gov, "get_fmdata_recipes", lambda: {
        "htsc_global_macro_factors": {"update_freq": "weekly", "source": "agent"},
        "plain_daily": {"update_freq": "daily", "source": "agent"}})
    monkeypatch.setattr(gov, "curl_json", lambda url, method="GET", data=None, timeout=30: {
        "htsc_global_macro_factors": {"file": "data/htsc/htsc_global_macro_factors.csv"},
        "plain_daily": {"file": "market/plain.csv"}})


FRESH = "[2026-12-01 08:27:05] global: 服务端619行(2015-01-02..2026-11-06), 新增冻结 0 行\n"


def test_audit_not_stale_when_local_in_sync_with_stalled_upstream(
        tmp_path, monkeypatch, gov, capsys):
    _audit_env(tmp_path, monkeypatch, gov, FRESH)
    assert gov.audit_daily_freshness(send_alert=False) == []
    out = capsys.readouterr().out
    assert "⏭ htsc_global_macro_factors" in out and "上游停更" in out


def test_audit_stale_when_fetch_too_old(tmp_path, monkeypatch, gov):
    _audit_env(tmp_path, monkeypatch, gov,
               "[2026-11-20 08:27:05] global: 服务端619行(2015-01-02..2026-11-06), 新增冻结 0 行\n")
    stale = gov.audit_daily_freshness(send_alert=False)
    assert len(stale) == 1 and "超过 9 天" in stale[0][0]


def test_audit_falls_back_to_mtime_when_log_unjudgeable(tmp_path, monkeypatch, gov):
    _audit_env(tmp_path, monkeypatch, gov, "nothing here\n")
    stale = gov.audit_daily_freshness(send_alert=False)
    assert [s[0] for s in stale] == ["htsc_global_macro_factors(weekly)"]
    assert abs(stale[0][1] - 20 * 24) < 1


# ---------- SZ3-110（2026-12-11）：另两个追加式周度源也按抓取日志判 ----------

def _series_files(tmp_path, monkeypatch, gov, log_text, local_rows):
    log = tmp_path / "fetch_htsc_mcp.log"
    log.write_text(log_text, encoding="utf-8")
    monkeypatch.setattr(gov, "HTSC_GLOBAL_LOG", str(log))
    csv_path = tmp_path / "series.csv"
    csv_path.write_text("date,value,unit\n" + "".join(f"{d},1.0,%\n" for d in local_rows),
                        encoding="utf-8")
    return csv_path


def test_hkshort_ok_when_upstream_skipped_a_week(tmp_path, monkeypatch, gov):
    """上游隔周才出：最近一次抓取成功但新增 0 行、mtime 没动——不算 stale。"""
    p = _series_files(tmp_path, monkeypatch, gov,
                      HK.format("2026-11-24", "2026-11-21", 2) + HK.format("2026-11-30", "2026-11-21", 0),
                      ["2026-11-15", "2026-11-21"])
    verdict, note = gov._htsc_log_verdict("htsc_hk_short_selling", p, NOW)
    assert verdict == "ok" and "最近抓取 2026-11-30" in note and "服务端最新 2026-11-21" in note
    assert "上游停更" not in note and "本地比服务端还新" not in note


def test_hkshort_stale_when_local_behind_server(tmp_path, monkeypatch, gov):
    p = _series_files(tmp_path, monkeypatch, gov,
                      HK.format("2026-11-30", "2026-11-28", 0), ["2026-11-22"])
    verdict, note = gov._htsc_log_verdict("htsc_hk_short_selling", p, NOW)
    assert verdict == "stale" and "本地最新 2026-11-22" in note and "2026-11-28" in note


def test_emotion_line_is_matched_by_its_own_pattern(tmp_path, monkeypatch, gov):
    p = _series_files(tmp_path, monkeypatch, gov,
                      EMO.format("2026-11-25", "2026-11-23", 3), ["2026-11-23"])
    assert gov._htsc_log_verdict("htsc_market_emotion", p, NOW)[0] == "ok"


def test_one_sources_line_does_not_judge_another(tmp_path, monkeypatch, gov):
    """日志里只有 hkshort 的行时，emotion 判不了（None），不能拿别的源的行来判。"""
    p = _series_files(tmp_path, monkeypatch, gov,
                      HK.format("2026-11-30", "2026-11-28", 0), ["2026-11-28"])
    assert gov._htsc_log_verdict("htsc_market_emotion", p, NOW) == (
        None, "抓取日志里没有 htsc_market_emotion 的行")


def test_local_ahead_of_server_is_ok(tmp_path, monkeypatch, gov):
    """首写冻结：上游撤回了最新一期，本地比服务端还新，不是本地没抓到。"""
    p = _series_files(tmp_path, monkeypatch, gov,
                      HK.format("2026-11-30", "2026-11-22", 0), ["2026-11-22", "2026-11-28"])
    verdict, note = gov._htsc_log_verdict("htsc_hk_short_selling", p, NOW)
    assert verdict == "ok" and "本地比服务端还新" in note


def test_latest_matching_line_wins(tmp_path, monkeypatch, gov):
    """一次失败（「hkshort 失败」行不匹配）不会顶掉上一次成功的行。"""
    p = _series_files(tmp_path, monkeypatch, gov,
                      HK.format("2026-11-30", "2026-11-28", 0)
                      + "[2026-12-08 08:27:27] hkshort 失败: 超时\n", ["2026-11-28"])
    verdict, note = gov._htsc_log_verdict("htsc_hk_short_selling", p, NOW)
    assert verdict == "ok" and "最近抓取 2026-11-30" in note


def _audit_env_hk(tmp_path, monkeypatch, gov, log_text):
    """在 _audit_env 的小 store 里再加一个 hk_short_selling（weekly，mtime 停在 10 天前）。"""
    _audit_env(tmp_path, monkeypatch, gov, log_text)
    store = tmp_path / "fmdata" / "store"
    (store / "recipes" / "htsc_hk_short_selling.yaml").write_text(
        "file: data/htsc/htsc_hk_short_selling.csv\n", encoding="utf-8")
    csv_path = store / "data" / "htsc" / "htsc_hk_short_selling.csv"
    csv_path.write_text("date,value,unit\n2026-11-28,20.26,%\n", encoding="utf-8")
    os.utime(csv_path, (NOW - 10 * 86400, NOW - 10 * 86400))
    monkeypatch.setattr(gov, "get_fmdata_recipes", lambda: {
        "htsc_global_macro_factors": {"update_freq": "weekly", "source": "agent"},
        "htsc_hk_short_selling": {"update_freq": "weekly", "source": "agent"},
        "plain_daily": {"update_freq": "daily", "source": "agent"}})
    monkeypatch.setattr(gov, "curl_json", lambda url, method="GET", data=None, timeout=30: {
        "htsc_global_macro_factors": {"file": "data/htsc/htsc_global_macro_factors.csv"},
        "htsc_hk_short_selling": {"file": "data/htsc/htsc_hk_short_selling.csv"},
        "plain_daily": {"file": "market/plain.csv"}})


def test_audit_hkshort_not_stale_when_upstream_skipped_a_week(tmp_path, monkeypatch, gov, capsys):
    """SZ3-110 的实况：抓取成功但上游没有新的一周 → 新增 0 行、mtime 过了 9 天线 → 不该报 stale。"""
    _audit_env_hk(tmp_path, monkeypatch, gov, FRESH + HK.format("2026-11-30", "2026-11-28", 0))
    assert gov.audit_daily_freshness(send_alert=False) == []
    out = capsys.readouterr().out
    assert "⏭ htsc_hk_short_selling" in out and "最近抓取 2026-11-30" in out


def test_audit_hkshort_uses_16d_line_when_log_unjudgeable(tmp_path, monkeypatch, gov):
    """日志里没有它的行时退回 mtime：按 WEEKLY_RELAXED_SOURCES 的 16 天线，不再是 9 天。"""
    _audit_env_hk(tmp_path, monkeypatch, gov, "nothing here\n")
    stale = gov.audit_daily_freshness(send_alert=False)
    assert [s[0] for s in stale] == ["htsc_global_macro_factors(weekly)"]   # 只有 global（mtime 20 天）


# ---------- 收尾判定 / 互斥锁 / 退出码（SZ3-006，2026-12-01） ----------

@pytest.mark.parametrize("failed, code, fragment", [
    (None, 2, "没拿到 recipe 列表"),
    ([], 0, ""),
    (["demo_a"], 0, "刷新失败 1 个（不满 3 个不告警，下一班会再刷）: demo_a"),
    (["demo_a", "demo_b", "demo_c"], 2, "刷新失败 3 个: demo_a, demo_b, demo_c"),
])
def test_refresh_verdict(gov, failed, code, fragment):
    got_code, line = gov.refresh_verdict(failed)
    assert got_code == code
    assert fragment in line


def test_refresh_recipes_returns_failed_names(gov, monkeypatch):
    """刷新失败的配方名要带出来（退出码和告警都靠它）；拿不到 recipe 列表回 None。"""
    fetched = []

    def fake_curl(url, method="GET", data=None, timeout=30):
        name = url.rsplit("/", 1)[1]
        fetched.append(name)
        return {"error": "HTTP Error 502: Bad Gateway"} if name == "demo_b" else {"rows": 10}

    monkeypatch.setattr(gov, "get_fmdata_recipes", lambda: {
        "demo_a": {"update_freq": "daily", "source": "tushare"},
        "demo_b": {"update_freq": "daily", "source": "akshare"},
    })
    monkeypatch.setattr(gov, "audit_agent_recipe_registration", lambda recipes=None: None)
    monkeypatch.setattr(gov, "_recipe_retired", lambda name: False)
    monkeypatch.setattr(gov, "_a_share_no_new_session", lambda now=None: False)
    monkeypatch.setattr(gov.time, "sleep", lambda s: None)
    monkeypatch.setattr(gov, "curl_json", fake_curl)
    assert gov.refresh_recipes() == ["demo_b"]
    assert fetched == ["demo_a", "demo_b", "demo_b"]   # 失败后隔 5 秒重试一次再定生死
    monkeypatch.setattr(gov, "get_fmdata_recipes", lambda: {"error": "fmdata 不可用"})
    assert gov.refresh_recipes() is None


def test_lock_is_exclusive_and_goes_with_the_fd(gov, tmp_path):
    path = str(tmp_path / "gov.lock")
    assert gov.acquire_lock(path) is True
    assert gov.acquire_lock(path) is False   # 另一班治理占着
    os.close(gov._HELD_LOCK_FD)              # 进程退出 = 描述码关掉 = 锁放开
    assert gov.acquire_lock(path) is True
    os.close(gov._HELD_LOCK_FD)


def _release(gov):
    if gov._HELD_LOCK_FD is not None:
        os.close(gov._HELD_LOCK_FD)
        gov._HELD_LOCK_FD = None


def _stub_main(gov, monkeypatch, tmp_path, failed):
    """把 main() 里除「刷新」以外的阶段都换成空操作，刷新回 failed。"""
    monkeypatch.setattr(gov.sys, "argv", ["fmdata-governance.py", "--merge"])
    monkeypatch.setattr(gov, "LOCK_PATH", str(tmp_path / "gov.lock"))
    monkeypatch.setattr(gov, "get_fmdata_status", lambda: {"demo": {}})
    monkeypatch.setattr(gov, "scan_stray_data", lambda host="sz81": {})
    monkeypatch.setattr(gov, "archive_stray_data", lambda scan_results, dry_run=False: (0, 0))
    monkeypatch.setattr(gov, "merge_stray_to_fmdata", lambda scan_results, dry_run=False: 0)
    monkeypatch.setattr(gov, "refresh_recipes", lambda force=False: failed)
    for name in ("generate_report", "audit_daily_freshness", "audit_factor_library"):
        monkeypatch.setattr(gov, name, lambda *a, **k: None)


@pytest.mark.parametrize("failed, code", [
    ([], 0), (["demo_a"], 0), (["demo_a", "demo_b"], 0),
    (["demo_a", "demo_b", "demo_c"], 2), (None, 2),
])
def test_main_exit_code_follows_refresh_verdict(gov, monkeypatch, tmp_path, capsys, failed, code):
    _stub_main(gov, monkeypatch, tmp_path, failed)
    last = gov.refresh_verdict(failed)[1]
    try:
        if code:
            with pytest.raises(SystemExit) as e:
                gov.main()
            assert e.value.code == code
            assert capsys.readouterr().out.rstrip().endswith(last)   # 名单在日志最后一行
        else:
            gov.main()   # 正常返回，不退出
            out = capsys.readouterr().out
            assert (last in out) if failed else ("刷新失败" not in out)
    finally:
        _release(gov)   # 同一进程里连着跑几遍：不放锁，下一遍会以为自己在被占


def test_main_exits_3_when_another_run_holds_the_lock(gov, monkeypatch, tmp_path):
    _stub_main(gov, monkeypatch, tmp_path, [])
    assert gov.acquire_lock(str(tmp_path / "gov.lock")) is True
    try:
        with pytest.raises(SystemExit) as e:
            gov.main()
        assert e.value.code == 3
    finally:
        _release(gov)


def test_audit_only_does_not_take_the_lock(gov, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("只审计不该占锁")

    monkeypatch.setattr(gov, "acquire_lock", boom)
    monkeypatch.setattr(gov.sys, "argv", ["fmdata-governance.py", "--audit-only"])
    monkeypatch.setattr(gov, "get_fmdata_status", lambda: {"demo": {}})
    for name in ("audit_daily_freshness", "audit_factor_library", "audit_agent_recipe_registration"):
        monkeypatch.setattr(gov, name, lambda *a, **k: None)
    gov.main()


def test_critical_and_receipts(gov,tmp_path):
    from scripts.refresh_receipt import save
    assert gov.refresh_verdict(["daily_matrix"])[0] == 2
    root = tmp_path/".local/state/fmdata-overseas"
    early = datetime(2026,12,22,3,15)
    assert not gov.morning_owned(tmp_path,early)
    save(root,"early",["sp500","news_market"],datetime(2026,12,21,6))
    assert gov.morning_owned(tmp_path,early) == {"sp500"}
    save(root,"risk",["fred_risk_series"],datetime(2026,12,21,6,20))
    assert gov.morning_owned(tmp_path,early)=={"sp500","fred_risk_series"}
    assert not gov.morning_owned(tmp_path,early.replace(hour=19))
    assert not gov.morning_owned(tmp_path,early.replace(day=23))


def test_preopen_actual_close_only(gov, monkeypatch, tmp_path):
    monkeypatch.setattr(gov, "HOME", str(tmp_path))
    monkeypatch.setattr(gov, "trade_calendar", SimpleNamespace(
        available=lambda: True, last_closed_session=lambda m, t: "2026-12-24"))
    root = tmp_path / "fmdata/store"
    (root / "market").mkdir(parents=True)
    (root / "recipes").mkdir()
    now = datetime(2026, 12, 25, 3, 15)
    empty = {"status": "empty"}
    assert len(gov.PREOPEN_LATEST) == 6
    for ds in gov.PREOPEN_LATEST:
        yaml = root / "recipes" / (ds + ".yaml")
        yaml.write_text("source: tushare\nfetch:\n  params:\n    trade_date: latest\n")
        path = root / "market" / (ds + ".csv")
        for bad in ("", "20261223", "20261225", "oops"):
            path.write_text("trade_date\n" + bad + "\n")
            assert not gov.preopen_current(ds, empty, now=now)
        path.write_text("trade_date\n20261224\n" + ("20261223\n" if ds == "daily_basic_hist" else ""))
        assert gov.preopen_current(ds, empty, now=now) == "2026-12-24"
        assert not gov.preopen_current(ds, empty, True, now)
        assert not gov.preopen_current(ds, empty, now=now.replace(hour=19))
        assert not gov.preopen_current(ds, dict(empty, error="timeout"), now=now)
        yaml.write_text("source: tushare\nfetch: {}\n")
        assert not gov.preopen_current(ds, empty, now=now)
    assert not gov.preopen_current("actual_financials", empty, now=now)


def test_empty_governance_verdict(gov, monkeypatch):
    monkeypatch.setattr(gov, "get_fmdata_recipes", lambda: {
        name: {"source": "tushare", "update_freq": "daily"} for name in gov.PREOPEN_LATEST})
    monkeypatch.setattr(gov, "audit_agent_recipe_registration", lambda *_: None)
    monkeypatch.setattr(gov, "_a_share_no_new_session", lambda: False)
    monkeypatch.setattr(gov, "_recipe_retired", lambda name: False)
    monkeypatch.setattr(gov, "_recipe_external_or_manual", lambda name: False)
    monkeypatch.setattr(gov.time, "sleep", lambda _: None)
    monkeypatch.setattr(gov, "curl_json", lambda *a, **kw: {"status": "empty"})
    monkeypatch.setattr(gov, "preopen_current", lambda *a: "2026-12-24")
    assert gov.refresh_recipes() == []
    monkeypatch.setattr(gov, "preopen_current", lambda *a: None)
    assert set(gov.refresh_recipes()) == gov.PREOPEN_LATEST
