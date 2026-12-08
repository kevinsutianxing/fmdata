"""fetch_cb_stock_fundamentals_pit（stage5 改增量稿）离线单元测试。

覆盖：read_base（缺文件 / 空表 / 列不对 / 坏日期 → None；好表读回 datetime64）、
      decide（已最新 → 只取最近 3 个自然日；落后 → 从最大公告日次日到 end ∪ 最近 3 天，并集去重升序；
      新正股进 new_codes；周日 / --force-full / base 不可用 / 表尾晚于 end / 落后超 45 天 → rebuild，45 天整是边界）、
      fetch_by_days（fina_indicator_vip 一次一天、只留名单内、逐组复用 _normalise；
      上游异常 / 单日 ≥ 5000 行 → VipUnavailable）、
      fetch_new_codes（逐只 fina_indicator、出错直接向上抛）、
      build_incremental（从截掉最近公告日的底表出发，结果与整表重建 to_csv 逐字节相同）、
      main（vip 不可用 → 打 [fallback] 退整表重建；没新数 → 逐字节重写、vip 只调最近 3 天、不调 fina_indicator；
      新正股取数出错 → 退出非 0、旧文件逐字节不变、无 .tmp 残留；周日整表重建；--out 不登记不碰默认落点）。
全离线：TushareFetcher 换成假 fetcher，不发任何网络请求。

🔴 这个文件碰不到生产数据，靠下面两道闸（同 tests/test_fetch_cboe_historical.py / test_compute_tech_signals.py）：
  1. 脚本一加载完，就把 STORE_DIR / OUT_PATH 换成临时目录——后面的用例不管先写什么，写的都是临时目录；
  2. 每个用例期间，往 /data/fmdata/store 下写文件的调用（open / os.open / rename / replace）一律报错。

跑法：
  cd /data/fmdata && \
  FUNDAMENTALS_PIT_SCRIPT=/tmp/gov-align-20261208/stage5/fetch_cb_stock_fundamentals_pit.py \
    python3 -m pytest /tmp/gov-align-20261208/stage5/test_fetch_cb_stock_fundamentals_pit.py -q -p no:cacheprovider
"""
import builtins
import datetime as dt
import importlib.util
import io
import os
import sys
import tempfile
from pathlib import Path

import pandas as pd
import pytest

SCRIPT = Path(os.environ.get("FUNDAMENTALS_PIT_SCRIPT") or "/data/fmdata/scripts/fetch_cb_stock_fundamentals_pit.py")
PROD_STORE = "/data/fmdata/store/"          # ~/fmdata 是它的符号链接，路径先 resolve 再比

_spec = importlib.util.spec_from_file_location("fetch_cb_stock_fundamentals_pit_stage5", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)  # 顶层只有常量与函数定义，__main__ 保护，无副作用

_SANDBOX = tempfile.TemporaryDirectory(prefix="fundamentals-pit-test-")
SANDBOX_STORE = Path(_SANDBOX.name) / "store"
mod.STORE_DIR = SANDBOX_STORE                                              # 闸 1：从这一行起只能写临时目录
mod.OUT_PATH = str(SANDBOX_STORE / "market" / "stock_fundamentals_pit.csv")  # main 运行时读 mod.OUT_PATH，默认落点进沙箱


def _in_prod_store(path) -> bool:
    try:
        return os.path.realpath(os.fsdecode(path)).startswith(PROD_STORE)
    except TypeError:                                        # 文件描述符之类：不是路径
        return False


@pytest.fixture(autouse=True)
def _no_writes_into_production_store(monkeypatch):
    """闸 2：用例期间往生产 store 里写（含改名 / 覆盖进去）一律报错。"""
    real_open, real_os_open = builtins.open, os.open
    real_rename, real_replace = os.rename, os.replace

    def guarded_open(file, mode="r", *args, **kwargs):
        if any(ch in mode for ch in "wax+") and _in_prod_store(file):
            raise RuntimeError(f"测试里不许写生产 store：{file}")
        return real_open(file, mode, *args, **kwargs)

    def guarded_os_open(path, flags, *args, **kwargs):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND) and _in_prod_store(path):
            raise RuntimeError(f"测试里不许写生产 store：{path}")
        return real_os_open(path, flags, *args, **kwargs)

    def guarded_rename(src, dst, *args, **kwargs):
        if _in_prod_store(src) or _in_prod_store(dst):
            raise RuntimeError(f"测试里不许改名生产 store 里的文件：{src} → {dst}")
        return real_rename(src, dst, *args, **kwargs)

    def guarded_replace(src, dst, *args, **kwargs):
        if _in_prod_store(src) or _in_prod_store(dst):
            raise RuntimeError(f"测试里不许覆盖生产 store 里的文件：{src} → {dst}")
        return real_replace(src, dst, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", guarded_open)
    monkeypatch.setattr(io, "open", guarded_open)
    monkeypatch.setattr(os, "open", guarded_os_open)
    monkeypatch.setattr(os, "rename", guarded_rename)
    monkeypatch.setattr(os, "replace", guarded_replace)


@pytest.fixture(autouse=True)
def stub_registry(monkeypatch):
    """register_dataset / scan_csv 换成空操作并计数（--out 写副本时一个都不该调）。"""
    seen = {"scan_csv": [], "register_dataset": []}

    def fake_scan(path, date_col=None):
        seen["scan_csv"].append((os.fspath(path), date_col))
        return {}

    def fake_register(name, meta):
        seen["register_dataset"].append(name)

    monkeypatch.setattr(mod, "scan_csv", fake_scan)
    monkeypatch.setattr(mod, "register_dataset", fake_register)
    return seen


@pytest.fixture(autouse=True)
def fast_sleep(monkeypatch):
    """time.sleep 换成计数空操作（build / fetch_new_codes 每只睡 0.10 秒）。"""
    sleeps = []
    monkeypatch.setattr(mod.time, "sleep", lambda *a, **k: sleeps.append(a))
    return sleeps


# ---------- 假上游数据 ----------

START, END = "2021-01-01", "2026-12-08"
DAY_A, DAY_B = "20261117", "20261208"          # 公告日（YYYYMMDD）
NOW_TUE = "2026-12-08T04:00:00+00:00"          # 周二午间（北京时间 12-08 12:00）
NOW_SUNDAY = "2026-12-13T02:00:00+00:00"       # 北京时间 12-13（周日）10:00
CODES = ["000001.SZ", "600000.SH"]


def raw_row(ts_code, ann, end, roe):
    return {"ts_code": ts_code, "ann_date": ann, "end_date": end, "roe": roe,
            "roe_dt": roe - 1.0, "roic": roe - 2.0, "debt_to_assets": 40.0,
            "gross_margin": 30.0, "netprofit_yoy": 5.0, "tr_yoy": 12.0}


ROWS = {
    "000001.SZ": [raw_row("000001.SZ", DAY_A, "20260930", 11.5),
                  raw_row("000001.SZ", DAY_B, "20260930", 11.8)],   # 同一期修订，12-08 再公告一次
    "600000.SH": [raw_row("600000.SH", DAY_A, "20260930", 12.3),
                  raw_row("600000.SH", DAY_B, "20260930", 12.9)],
}
VIP_BY_DAY = {
    DAY_A: [ROWS["000001.SZ"][0], ROWS["600000.SH"][0]],
    DAY_B: [ROWS["000001.SZ"][1], ROWS["600000.SH"][1]],
}


class FakeFetcher:
    """按 api 返回构造的数据并计数；vip_error / stock_error 里的日子（代码）直接抛异常。"""

    def __init__(self, vip_by_day=None, per_stock=None, cb_basic=None, vip_error=(), stock_error=()):
        self.vip_by_day = vip_by_day or {}
        self.per_stock = per_stock or {}
        self.cb_basic = cb_basic if cb_basic is not None else pd.DataFrame({"stk_code": list(CODES)})
        self.vip_error = set(vip_error)
        self.stock_error = set(stock_error)
        self.calls = []

    def _call(self, api, cache_key=None, **kw):
        self.calls.append((api, dict(kw)))
        if api == "cb_basic":
            return self.cb_basic.copy()
        if api == "fina_indicator_vip":
            day = kw["ann_date"]
            if day in self.vip_error:
                raise RuntimeError(f"vip boom {day}")
            return pd.DataFrame(self.vip_by_day.get(day, []))
        if api == "fina_indicator":
            code = kw["ts_code"]
            if code in self.stock_error:
                raise RuntimeError(f"fina_indicator boom {code}")
            return pd.DataFrame(self.per_stock.get(code, []))
        raise AssertionError(f"unexpected api {api}")


def cb_basic_with(codes):
    return pd.DataFrame({"stk_code": list(codes)})


def full_frame() -> pd.DataFrame:
    """与 build() 相同的收尾口径，从同一份假上游拼出全量（4 行）。"""
    parts = [mod._normalise(pd.DataFrame(ROWS[code]), code, START, END) for code in sorted(ROWS)]
    return (pd.concat(parts, ignore_index=True)
            .sort_values(["stock_code", "effective_date", "report_period"])
            .drop_duplicates(["stock_code", "effective_date", "report_period"], keep="last")
            .reset_index(drop=True))


def base_with(last_iso, codes=("000001", "600000")) -> pd.DataFrame:
    """decide 用的合成底表：每个代码一行，公告日 = last_iso。"""
    n = len(codes)
    return pd.DataFrame({
        "stock_code": list(codes),
        "report_period": pd.to_datetime(["2026-09-30"] * n),
        "effective_date": pd.to_datetime([last_iso] * n),
        "available_date": pd.to_datetime([last_iso] * n),
        "roe_pct": [10.0] * n, "roe_dt_pct": [9.0] * n, "roic_pct": [8.0] * n,
        "debt_to_assets_pct": [40.0] * n, "gross_margin_pct": [30.0] * n,
        "netprofit_yoy_pct": [5.0] * n, "revenue_yoy_pct": [12.0] * n,
        "source": ["tushare_fina_indicator"] * n,
        "source_is_pit": [True] * n, "revision_safe": [False] * n,
    })


def write_base(path, frame):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(path, index=False)
    return path


def run_main(monkeypatch, *argv):
    monkeypatch.setattr(sys, "argv", ["fetch_cb_stock_fundamentals_pit.py", *argv])
    return mod.main()


# ---------- 1. 两道闸 ----------

def test_guard_store_is_sandboxed_and_writes_into_production_are_blocked():
    assert os.path.realpath(str(mod.STORE_DIR)).startswith(os.path.realpath(_SANDBOX.name))
    assert os.path.realpath(mod.OUT_PATH).startswith(os.path.realpath(_SANDBOX.name))
    with pytest.raises(RuntimeError):
        open(os.path.join(PROD_STORE, "market", "probe-should-fail.csv"), "w")
    with pytest.raises(RuntimeError):
        os.replace(os.path.join(_SANDBOX.name, "a.csv"),
                   os.path.join(PROD_STORE, "market", "probe-should-fail.csv"))
    allowed = SANDBOX_STORE / "market" / "allowed.csv"
    allowed.parent.mkdir(parents=True, exist_ok=True)
    allowed.write_text("ok", encoding="utf-8")
    assert allowed.read_text(encoding="utf-8") == "ok"


# ---------- 2. read_base ----------

def test_read_base_rejects_unusable_tables(tmp_path):
    good = full_frame()
    assert mod.read_base(tmp_path / "missing.csv") is None
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    assert mod.read_base(empty) is None
    headless = tmp_path / "headless.csv"
    headless.write_text("1,2,3\n4,5,6\n", encoding="utf-8")
    assert mod.read_base(headless) is None
    missing_col = tmp_path / "missing_col.csv"
    good.drop(columns=["roe_pct"]).to_csv(missing_col, index=False)
    assert mod.read_base(missing_col) is None
    extra_col = tmp_path / "extra_col.csv"
    extra = good.copy()
    extra["junk"] = 1
    extra.to_csv(extra_col, index=False)
    assert mod.read_base(extra_col) is None
    bad_date = tmp_path / "bad_date.csv"
    bad = good.copy()
    bad["effective_date"] = bad["effective_date"].astype(str)
    bad.loc[0, "effective_date"] = "not-a-date"
    bad.to_csv(bad_date, index=False)
    assert mod.read_base(bad_date) is None
    good_path = write_base(tmp_path / "good.csv", good)
    back = mod.read_base(good_path)
    assert back is not None
    assert str(back["effective_date"].dtype).startswith("datetime64")
    assert str(back["report_period"].dtype).startswith("datetime64")
    assert back["stock_code"].tolist() == ["000001", "000001", "600000", "600000"]


# ---------- 3-6. decide ----------

def test_decide_up_to_date_base_refreshes_last_3_days():
    mode, days, new_codes = mod.decide(base_with(END), END, CODES)
    assert mode == "incremental"
    assert days == ["2026-12-06", "2026-12-07", "2026-12-08"]
    assert new_codes == []


def test_decide_lagging_base_fetches_from_last_date_plus_tail():
    mode, days, new_codes = mod.decide(base_with("2026-11-17"), END, CODES)
    assert mode == "incremental"
    assert new_codes == []
    assert days[0] == "2026-11-18"
    assert days[-1] == END
    assert len(days) == 21                      # 11-18..12-08（21 天）∪ 最近 3 天（已含在区间里）
    assert days == sorted(set(days))            # 并集去重升序
    assert days == [d.strftime("%Y-%m-%d") for d in pd.date_range("2026-11-18", END, freq="D")]


def test_decide_detects_new_codes():
    mode, days, new_codes = mod.decide(base_with(END), END, ["000001.SZ", "300750.SZ", "600000.SH"])
    assert mode == "incremental"
    assert new_codes == ["300750.SZ"]


def test_decide_rebuild_cases():
    assert mod.decide(base_with(END), END, CODES, sunday=True) == ("rebuild", [], [])
    assert mod.decide(base_with(END), END, CODES, force_full=True) == ("rebuild", [], [])
    assert mod.decide(None, END, CODES) == ("rebuild", [], [])
    future = base_with("2026-12-11")            # 表最大公告日晚于 end
    assert mod.decide(future, END, CODES) == ("rebuild", [], [])
    assert mod.decide(base_with("2026-10-23"), END, CODES) == ("rebuild", [], [])   # 落后 46 天 > 45
    mode, days, _ = mod.decide(base_with("2026-10-24"), END, CODES)                 # 落后 45 天 = 边界，仍增量
    assert mode == "incremental"
    assert days[0] == "2026-10-25"


# ---------- 7-9. 按日取 / 新代码取 ----------

def test_fetch_by_days_filters_universe_and_reuses_normalise():
    stray = raw_row("600519.SH", DAY_A, "20260930", 30.0)   # 名单外：必须被丢掉
    fake = FakeFetcher(vip_by_day={DAY_A: [ROWS["000001.SZ"][0], ROWS["600000.SH"][0], stray]})
    out = mod.fetch_by_days(fake, ["2026-11-17"], CODES, START, END)
    assert fake.calls == [("fina_indicator_vip", {"ann_date": DAY_A})]
    assert (out["stock_code"] == "600519").sum() == 0
    expected = pd.concat([
        mod._normalise(pd.DataFrame([ROWS["000001.SZ"][0]]), "000001.SZ", START, END),
        mod._normalise(pd.DataFrame([ROWS["600000.SH"][0]]), "600000.SH", START, END),
    ], ignore_index=True)
    pd.testing.assert_frame_equal(out, expected)
    assert mod.fetch_by_days(FakeFetcher(), [], CODES, START, END).empty


def test_fetch_by_days_raises_vip_unavailable_on_error_or_cap():
    fake = FakeFetcher(vip_by_day={DAY_A: VIP_BY_DAY[DAY_A]}, vip_error={"20261118"})
    with pytest.raises(mod.VipUnavailable) as err:
        mod.fetch_by_days(fake, ["2026-11-17", "2026-11-18"], CODES, START, END)
    assert "ann_date=2026-11-18" in str(err.value)
    assert err.value.__cause__ is not None
    assert len(fake.calls) == 2
    cap_rows = [dict(raw_row("000001.SZ", DAY_B, "20260930", 11.8), seq=i) for i in range(mod.VIP_ROW_CAP_GUARD)]
    capped = FakeFetcher(vip_by_day={DAY_B: cap_rows})
    with pytest.raises(mod.VipUnavailable) as err2:
        mod.fetch_by_days(capped, ["2026-12-08"], CODES, START, END)
    assert "5000" in str(err2.value)


def test_fetch_new_codes_uses_per_stock_fina_indicator_and_raises_on_error(fast_sleep):
    new_rows = [raw_row("300750.SZ", DAY_A, "20260930", 20.0)]
    fake = FakeFetcher(per_stock={"300750.SZ": new_rows})
    out = mod.fetch_new_codes(fake, ["300750.SZ"], START, END)
    assert out["stock_code"].tolist() == ["300750"]
    assert fake.calls == [("fina_indicator", {"ts_code": "300750.SZ", "start_date": "20210101", "end_date": "20261208"})]
    assert len(fast_sleep) == 1
    broken = FakeFetcher(stock_error={"300750.SZ"})
    with pytest.raises(RuntimeError):
        mod.fetch_new_codes(broken, ["300750.SZ"], START, END)


# ---------- 10. 增量结果 == 整表重建 ----------

def test_incremental_result_equals_full_rebuild_result(monkeypatch):
    fake = FakeFetcher(vip_by_day=VIP_BY_DAY, per_stock=ROWS)
    monkeypatch.setattr(mod, "TushareFetcher", lambda: fake)
    full = mod.build(START, END, None)
    assert len(full) == 4
    base = full[full["effective_date"] < pd.Timestamp("2026-12-08")].reset_index(drop=True)   # 截掉最近公告日
    mode, days, new_codes = mod.decide(base, END, sorted(ROWS))
    assert mode == "incremental"
    incremental = mod.build_incremental(base, days, new_codes, START, END)
    assert incremental.to_csv(index=False) == full.to_csv(index=False)


# ---------- 11-14. main ----------

def test_main_falls_back_to_rebuild_when_vip_unavailable(monkeypatch, capsys, tmp_path):
    out_path = write_base(tmp_path / "base.csv",
                          full_frame()[full_frame()["effective_date"] < pd.Timestamp("2026-12-08")])
    fake = FakeFetcher(vip_by_day=VIP_BY_DAY, per_stock=ROWS, vip_error={"20261118"})   # 增量第一天就炸
    monkeypatch.setattr(mod, "TushareFetcher", lambda: fake)
    rc = run_main(monkeypatch, "--out", str(out_path), "--now", NOW_TUE)
    assert rc == 0
    captured = capsys.readouterr().out
    assert "[fallback]" in captured and "整表重建" in captured
    assert captured.strip().splitlines()[-1].endswith("mode=rebuild")
    counts = {}
    for api, _kw in fake.calls:
        counts[api] = counts.get(api, 0) + 1
    assert counts == {"cb_basic": 2, "fina_indicator_vip": 1, "fina_indicator": 2}   # 整表重建口径
    assert out_path.exists()


def test_main_no_new_data_rewrites_identical_bytes(monkeypatch, tmp_path):
    out_path = write_base(mod.OUT_PATH, full_frame())
    old_mtime = os.path.getmtime(out_path)
    os.utime(out_path, (old_mtime - 10000.0, old_mtime - 10000.0))
    before = out_path.read_bytes()
    fake = FakeFetcher(vip_by_day=VIP_BY_DAY, per_stock=ROWS)
    monkeypatch.setattr(mod, "TushareFetcher", lambda: fake)
    rc = run_main(monkeypatch, "--now", NOW_TUE)     # 默认 --out = mod.OUT_PATH（沙箱）
    assert rc == 0
    assert out_path.read_bytes() == before           # 内容逐字节不变
    assert os.path.getmtime(out_path) > old_mtime - 10000.0   # mtime 更新（表确实重写了）
    vip_days = [kw["ann_date"] for api, kw in fake.calls if api == "fina_indicator_vip"]
    assert vip_days == ["20261206", "20261207", "20261208"]   # 只调最近 3 个自然日
    assert [api for api, _kw in fake.calls if api == "fina_indicator"] == []  # 没新正股就不逐只取


def test_main_upstream_error_leaves_file_untouched(monkeypatch, tmp_path):
    out_path = write_base(tmp_path / "base.csv",
                          full_frame()[full_frame()["effective_date"] < pd.Timestamp("2026-12-08")])
    before = out_path.read_bytes()
    fake = FakeFetcher(vip_by_day=VIP_BY_DAY, per_stock=ROWS,
                       cb_basic=cb_basic_with(CODES + ["300750.SZ"]),   # 300750 是新正股
                       stock_error={"300750.SZ"})
    monkeypatch.setattr(mod, "TushareFetcher", lambda: fake)
    with pytest.raises(RuntimeError):
        run_main(monkeypatch, "--out", str(out_path), "--now", NOW_TUE)
    assert out_path.read_bytes() == before             # 旧文件逐字节不变
    assert not out_path.with_suffix(".csv.tmp").exists()   # 无 .tmp 残留


def test_main_sunday_rebuilds_and_out_flag_leaves_store_untouched(monkeypatch, capsys, tmp_path, stub_registry):
    out_path = write_base(tmp_path / "base.csv", full_frame())
    default_target = Path(mod.OUT_PATH)
    default_target.unlink(missing_ok=True)             # 前面用例可能写过沙箱默认落点，先清掉再断言
    alt_out = Path(_SANDBOX.name) / "alt" / "out.csv"
    fake = FakeFetcher(vip_by_day=VIP_BY_DAY, per_stock=ROWS)
    monkeypatch.setattr(mod, "TushareFetcher", lambda: fake)
    rc = run_main(monkeypatch, "--out", str(alt_out), "--now", NOW_SUNDAY)
    assert rc == 0
    assert alt_out.exists()
    assert not default_target.exists()                 # 默认落点（沙箱 store）没被碰
    assert [api for api, _kw in fake.calls if api == "fina_indicator_vip"] == []   # 周日不按公告日取
    assert stub_registry["scan_csv"] == [] and stub_registry["register_dataset"] == []  # --out 副本不登记
    captured = capsys.readouterr().out
    assert captured.strip().splitlines()[-1].endswith("mode=rebuild")
