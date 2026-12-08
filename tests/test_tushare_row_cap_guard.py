"""SZ3-107 对齐测试：tushare 按交易日取全市场的 6,000 行上限触顶防护。

覆盖（全离线，不发任何网络请求，不裸连 tushare）：
  1. 五个取全市场日线/估值口径的脚本共用 TUSHARE_ROW_CAP == 6000；
  2. build_cb_panel.fetch_stock_panel：触顶 RuntimeError 向上抛（在 try/except 外，绝不被吞），
     5,999 行照常过滤返回；
  3. fetch_cb_stock_daily.fetch_days：触顶 RuntimeError，10 行照常；
  4/5. update_matrix.update_matrix：daily / daily_basic 触顶 → 返回 False，不写盘、不改名备份；
  6/7. update_latest_optimized.main：daily / daily_basic 触顶 → 非零退出，不写 LATEST_CSV；
  8. 三个全市场配方（daily_matrix / daily_basic / daily_basic_hist）fetch.params.trade_date == "latest"。

被测路径全部可用环境变量覆盖（默认指向生产，验收时指向 stage2 暂存稿）：
  BUILD_CB_PANEL_SCRIPT / CB_STOCK_DAILY_SCRIPT / TECH_SIGNALS_SCRIPT /
  UPDATE_MATRIX_SCRIPT / UPDATE_LATEST_SCRIPT / RECIPES_DIR

🔴 本文件碰不到生产数据，靠下面两道闸（样板 tests/test_fetch_cboe_historical.py，SZ3-105）：
  1. 脚本一加载完，立即把它们的写盘路径（STORE_DIR / MARKET_DIR / DAILY_PATH 等）换成本地临时目录；
  2. 每个用例期间，往生产 store（/data/fmdata/store）和 ashare-tech-daily 数据目录
     （~/.openclaw/shared/a-share-tech-stocks）写文件或改名/覆盖进去的调用一律报错。
"""
import ast
import builtins
import datetime as dt
import importlib.util
import io
import os
import sys
import tempfile
import unittest.mock as mock
from pathlib import Path

import pandas as pd
import pytest
import yaml

BUILD_CB_PANEL_SCRIPT = Path(os.environ.get("BUILD_CB_PANEL_SCRIPT") or "/data/fmdata/scripts/build_cb_panel.py")
CB_STOCK_DAILY_SCRIPT = Path(os.environ.get("CB_STOCK_DAILY_SCRIPT") or "/data/fmdata/scripts/fetch_cb_stock_daily.py")
TECH_SIGNALS_SCRIPT = Path(os.environ.get("TECH_SIGNALS_SCRIPT") or "/data/fmdata/scripts/compute_tech_signals.py")
UPDATE_MATRIX_SCRIPT = Path(os.environ.get("UPDATE_MATRIX_SCRIPT") or "/home/ubuntu/.openclaw/skills/ashare-tech-daily/scripts/update_matrix.py")
UPDATE_LATEST_SCRIPT = Path(os.environ.get("UPDATE_LATEST_SCRIPT") or "/home/ubuntu/.openclaw/skills/ashare-tech-daily/scripts/update_latest_optimized.py")
RECIPES_DIR = Path(os.environ.get("RECIPES_DIR") or "/data/fmdata/store/recipes")

PROD_WRITE_PREFIXES = (
    "/data/fmdata/store/",                                # 生产 store（~/fmdata 是它的符号链接，realpath 后比对）
    "/home/ubuntu/.openclaw/shared/a-share-tech-stocks/",  # ashare-tech-daily 的矩阵与 latest 表
)


def _load_module(name: str, path: Path, patch_tushare_pro: bool = False):
    spec = importlib.util.spec_from_file_location(name, str(path))
    module = importlib.util.module_from_spec(spec)
    if patch_tushare_pro:
        # update_matrix 在模块顶层就 ts.pro_api(token)：给个假 token 并把 pro_api 换成桩，避免真实初始化
        os.environ["TUSHARE_TOKEN"] = "dummy-test-token"
        import tushare as _ts
        with mock.patch("tushare.pro_api", return_value=mock.MagicMock(name="pro_api_stub")):
            spec.loader.exec_module(module)
    else:
        spec.loader.exec_module(module)
    return module


bcp = _load_module("build_cb_panel_row_cap_guard", BUILD_CB_PANEL_SCRIPT)
cbs = _load_module("fetch_cb_stock_daily_row_cap_guard", CB_STOCK_DAILY_SCRIPT)
um = _load_module("update_matrix_row_cap_guard", UPDATE_MATRIX_SCRIPT, patch_tushare_pro=True)
ul = _load_module("update_latest_optimized_row_cap_guard", UPDATE_LATEST_SCRIPT)

# 闸 1：加载即隔离——从这一行起，几个脚本的写盘目标全在临时目录里
_LOAD_TMP = Path(tempfile.mkdtemp(prefix="tushare-row-cap-guard-load-"))
bcp.MARKET_DIR = _LOAD_TMP
cbs.STORE_DIR = Path(_LOAD_TMP)
um.DAILY_PATH = str(_LOAD_TMP / "daily_matrix.csv")
um.TURNOVER_PATH = str(_LOAD_TMP / "turnover_matrix.csv")
ul.DAILY_MATRIX = str(_LOAD_TMP / "daily_matrix.csv")
ul.TURNOVER_MATRIX = str(_LOAD_TMP / "turnover_matrix.csv")
ul.STATIC_CSV = str(_LOAD_TMP / "static.csv")
ul.LATEST_CSV = str(_LOAD_TMP / "tech_stock_daily_latest.csv")


def _in_prod(path) -> bool:
    try:
        real = os.path.realpath(os.fsdecode(path))
    except TypeError:  # 文件描述符之类：不是路径
        return False
    return any(real.startswith(prefix) for prefix in PROD_WRITE_PREFIXES)


@pytest.fixture(autouse=True)
def _no_writes_into_production(monkeypatch):
    """闸 2：用例期间往生产 store / ashare-tech-daily 目录里写（含改名进去）一律报错。"""
    real_open, real_os_open = builtins.open, os.open
    real_rename, real_replace = os.rename, os.replace

    def guarded_open(file, mode="r", *args, **kwargs):
        if any(ch in mode for ch in "wax+") and _in_prod(file):
            raise RuntimeError(f"测试里不许写生产目录：{file}")
        return real_open(file, mode, *args, **kwargs)

    def guarded_os_open(path, flags, *args, **kwargs):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND) and _in_prod(path):
            raise RuntimeError(f"测试里不许写生产目录：{path}")
        return real_os_open(path, flags, *args, **kwargs)

    def guarded_rename(src, dst, *args, **kwargs):
        if _in_prod(src) or _in_prod(dst):
            raise RuntimeError(f"测试里不许改名生产目录里的文件：{src} → {dst}")
        return real_rename(src, dst, *args, **kwargs)

    def guarded_replace(src, dst, *args, **kwargs):
        if _in_prod(src) or _in_prod(dst):
            raise RuntimeError(f"测试里不许覆盖生产目录里的文件：{src} → {dst}")
        return real_replace(src, dst, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", guarded_open)
    monkeypatch.setattr(io, "open", guarded_open)
    monkeypatch.setattr(os, "open", guarded_os_open)
    monkeypatch.setattr(os, "rename", guarded_rename)
    monkeypatch.setattr(os, "replace", guarded_replace)


def _top_level_row_cap(path: Path):
    """从源码顶层取 TUSHARE_ROW_CAP 的字面值（不 import，compute_tech_signals 只查常量用这个）。"""
    tree = ast.parse(Path(path).read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "TUSHARE_ROW_CAP":
                    return ast.literal_eval(node.value)
    return None


class FakeFetcher:
    """build_cb_panel / fetch_cb_stock_daily 都经 fetcher._call(api, fields, **kwargs) 取数。"""

    def __init__(self, frame):
        self.frame = frame

    def _call(self, api, fields, **kwargs):
        return self.frame


class FakePro:
    """update_matrix 的模块级 pro 与 update_latest 里 ts.pro_api() 的替身。"""

    def __init__(self, daily=None, daily_basic=None):
        self._daily = daily
        self._basic = daily_basic
        self.daily_calls = []
        self.basic_calls = []

    def daily(self, **kwargs):
        self.daily_calls.append(kwargs)
        return self._daily

    def daily_basic(self, **kwargs):
        self.basic_calls.append(kwargs)
        return self._basic


def _frame(n: int) -> pd.DataFrame:
    """n 行的假全市场快照：列取超集，生产路径万一往下走也能拿到要用的列。"""
    codes = ["000001.SZ"] + [f"{600000 + i:06d}.SS" for i in range(max(0, n - 1))]
    frame = pd.DataFrame({"ts_code": codes[:n]})
    for col in ("trade_date", "close", "pct_chg", "amount", "turnover_rate", "total_mv", "circ_mv"):
        frame[col] = [20260104 if col == "trade_date" else 1.0 + i * 0.01 for i in range(n)]
    return frame


def _today() -> str:
    return dt.datetime.now().strftime("%Y%m%d")


# --- 1. 五个脚本共用同一个上限常量 -------------------------------------------------

def test_all_five_scripts_share_same_row_cap_constant():
    assert bcp.TUSHARE_ROW_CAP == 6000
    assert cbs.TUSHARE_ROW_CAP == 6000
    assert um.TUSHARE_ROW_CAP == 6000
    assert ul.TUSHARE_ROW_CAP == 6000
    assert _top_level_row_cap(TECH_SIGNALS_SCRIPT) == 6000


# --- 2. build_cb_panel.fetch_stock_panel --------------------------------------------

def test_build_cb_panel_fetch_stock_panel_raises_on_row_cap():
    fetcher = FakeFetcher(_frame(6000))
    with pytest.raises(RuntimeError, match="6000"):
        bcp.fetch_stock_panel(fetcher, {"000001"}, ["20260104"])

    # 5,999 行：不触顶，照常按名单过滤返回
    fetcher = FakeFetcher(_frame(5999))
    panel = bcp.fetch_stock_panel(fetcher, {"000001"}, ["20260104"])
    assert len(panel) == 1
    row = panel.iloc[0]
    assert row["stock_code"] == "000001"
    assert row["date"] == pd.Timestamp("2026-01-04")
    assert panel.columns.tolist() == ["stock_code", "date", "stock_close", "stock_pct_chg"]


# --- 3. fetch_cb_stock_daily.fetch_days ----------------------------------------------

def test_fetch_cb_stock_daily_fetch_days_raises_on_row_cap():
    fetcher = FakeFetcher(_frame(6000))
    with pytest.raises(RuntimeError, match="6000"):
        cbs.fetch_days(fetcher, {"000001"}, ["20260104"])

    fetcher = FakeFetcher(_frame(10))
    out = cbs.fetch_days(fetcher, {"000001"}, ["20260104"])
    assert len(out) == 1
    assert out.columns.tolist() == cbs.COLUMNS
    assert out.iloc[0]["stock_code"] == "000001"


# --- 4/5. update_matrix 触顶 → 返回 False，不写盘、不备份 -----------------------------

def _setup_matrix_inputs(tmp_path, monkeypatch):
    """给 update_matrix 两个现成的输入表（列名不带今天，逼它真的去调上游）。"""
    daily = tmp_path / "daily_matrix.csv"
    turnover = tmp_path / "turnover_matrix.csv"
    codes = ["000001.SZ", "600000.SH"]
    pd.DataFrame({"ts_code": codes, "20260101": [10.0, 20.0]}).to_csv(daily, index=False)
    pd.DataFrame({"ts_code": codes, "20260101": [1.0, 2.0]}).to_csv(turnover, index=False)
    assert _today() not in ("20260101",)
    monkeypatch.setattr(um, "DAILY_PATH", str(daily))
    monkeypatch.setattr(um, "TURNOVER_PATH", str(turnover))
    return daily, turnover


def test_update_matrix_fails_without_writing_when_daily_hits_cap(tmp_path, monkeypatch):
    daily, turnover = _setup_matrix_inputs(tmp_path, monkeypatch)
    before = (daily.read_bytes(), turnover.read_bytes())
    monkeypatch.setattr(um, "pro", FakePro(daily=_frame(6000), daily_basic=_frame(2)))

    assert um.update_matrix() is False
    assert daily.read_bytes() == before[0]
    assert turnover.read_bytes() == before[1]
    assert not list(tmp_path.glob("*.bak.*"))


def test_update_matrix_fails_without_writing_when_daily_basic_hits_cap(tmp_path, monkeypatch):
    daily, turnover = _setup_matrix_inputs(tmp_path, monkeypatch)
    before = (daily.read_bytes(), turnover.read_bytes())
    monkeypatch.setattr(um, "pro", FakePro(daily=_frame(2), daily_basic=_frame(6000)))

    assert um.update_matrix() is False
    assert daily.read_bytes() == before[0]
    assert turnover.read_bytes() == before[1]
    assert not list(tmp_path.glob("*.bak.*"))


# --- 6/7. update_latest_optimized 触顶 → 非零退出，不写 latest ------------------------

def _setup_latest_inputs(tmp_path, monkeypatch):
    """矩阵里要有今天的列（否则在取数之前就因缺列退出，测不到触顶）。"""
    today = _today()
    codes = ["000001.SZ", "600000.SH"]
    daily_matrix = tmp_path / "daily_matrix.csv"
    turnover_matrix = tmp_path / "turnover_matrix.csv"
    static_csv = tmp_path / "static.csv"
    latest_csv = tmp_path / "tech_stock_daily_latest.csv"
    pd.DataFrame({"ts_code": codes, today: [10.0, 20.0]}).to_csv(daily_matrix, index=False)
    pd.DataFrame({"ts_code": codes, today: [1.0, 2.0]}).to_csv(turnover_matrix, index=False)
    pd.DataFrame({"ts_code": codes, "name": ["pingan", "pufa"]}).to_csv(static_csv, index=False)
    monkeypatch.setattr(ul, "DAILY_MATRIX", str(daily_matrix))
    monkeypatch.setattr(ul, "TURNOVER_MATRIX", str(turnover_matrix))
    monkeypatch.setattr(ul, "STATIC_CSV", str(static_csv))
    monkeypatch.setattr(ul, "LATEST_CSV", str(latest_csv))
    return latest_csv


def _run_update_latest(tmp_path, monkeypatch, daily, daily_basic):
    latest_csv = _setup_latest_inputs(tmp_path, monkeypatch)
    fake = FakePro(daily=daily, daily_basic=daily_basic)
    import tushare as _ts
    monkeypatch.setattr(_ts, "pro_api", lambda *args, **kwargs: fake)
    monkeypatch.setenv("TUSHARE_TOKEN", "dummy-test-token")
    monkeypatch.setattr(sys, "argv", ["update_latest_optimized.py"])
    with pytest.raises(SystemExit) as excinfo:
        ul.main()
    assert excinfo.value.code not in (None, 0)
    assert not latest_csv.exists()


def test_update_latest_exits_nonzero_when_daily_hits_cap(tmp_path, monkeypatch):
    _run_update_latest(tmp_path, monkeypatch, daily=_frame(6000), daily_basic=_frame(2))


def test_update_latest_exits_nonzero_when_daily_basic_hits_cap(tmp_path, monkeypatch):
    _run_update_latest(tmp_path, monkeypatch, daily=_frame(2), daily_basic=_frame(6000))


# --- 8. 三个全市场配方声明 trade_date: latest ----------------------------------------

def test_three_all_market_recipes_specify_latest_trade_date():
    for name in ("daily_matrix", "daily_basic", "daily_basic_hist"):
        doc = yaml.safe_load((RECIPES_DIR / f"{name}.yaml").read_text(encoding="utf-8"))
        fetch = doc["fetch"]
        assert fetch["params"]["trade_date"] == "latest", f"{name}.yaml 缺 params.trade_date=latest"
