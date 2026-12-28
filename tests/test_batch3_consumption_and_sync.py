#!/usr/bin/env python3
"""Batch 3 离线单元测试 —— 因子库读取层加固 + 目录补全 + 研究预检重写 + HK43 镜像修复。

硬性保证:
  - 全部在 tmp_path 离线运行, 零生产目录读/写(不碰 /data/fmdata、~/fmdata、~/claude-workspace);
  - 所有 sys.modules / sys.path 替换经 monkeypatch 自动恢复, 零残留污染;
  - 被测 factor_store.py 以隔离副本方式加载(复制进 tmp_path 再 importlib 加载,
    环境变量把模块级默认目录也指到 tmp), 实例一律显式传 root= 指向 tmp;
  - 兼容暂存布局(work/{fmdata_pkg,store_scripts,ws_scripts,hk43})与生产布局
    (fmdata/fmdata/、fmdata/store/scripts/、claude-workspace/scripts/);
    暂存布局存在时绝不探测生产候选路径。
"""
import importlib.util
import io
import inspect
import json
import os
import re
import subprocess
import sys
import types
import datetime as dt
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

HERE = Path(__file__).resolve().parent
WORK = HERE.parent   # 暂存布局根: .../work/{tests,fmdata_pkg,store_scripts,ws_scripts,hk43}

STAGED_LAYOUT = (WORK / "fmdata_pkg" / "factor_store.py").exists()


def _find(*candidates):
    """按序取第一个存在的路径。暂存布局存在时跳过一切生产候选(杜绝生产触碰)。"""
    for c in candidates:
        p = Path(c)
        if STAGED_LAYOUT and not p.is_relative_to(WORK):
            continue
        if p.exists():
            return p
    return None


FACTOR_STORE_SRC = _find(
    WORK / "fmdata_pkg/factor_store.py",
    WORK / "fmdata/factor_store.py",
    "/home/ubuntu/fmdata/fmdata/factor_store.py",
)
RECIPE_FETCHER_SRC = _find(
    WORK / "fmdata_pkg/recipe_fetcher.py",
    WORK / "fmdata/recipe_fetcher.py",
    "/home/ubuntu/fmdata/fmdata/recipe_fetcher.py",
)
CATALOG_SRC = _find(
    WORK / "store_scripts/build_factor_catalog.py",
    WORK / "store/scripts/build_factor_catalog.py",
    "/home/ubuntu/fmdata/store/scripts/build_factor_catalog.py",
)
FACTOR_QUERY_SRC = _find(
    WORK / "store_scripts/factor_query.py",
    WORK / "store/scripts/factor_query.py",
    "/home/ubuntu/fmdata/store/scripts/factor_query.py",
)
SCREENER_SRC = _find(
    WORK / "ws_scripts/factor_screener.py",
    "/home/ubuntu/claude-workspace/scripts/factor_screener.py",
)
PREFLIGHT_SRC = _find(
    WORK / "ws_scripts/research_data_preflight.py",
    "/home/ubuntu/claude-workspace/scripts/research_data_preflight.py",
)
BACKUP_SH = _find(
    WORK / "hk43/hk43-gdrive-backup.sh",
    "/home/ubuntu/claude-workspace/scripts/hk43-gdrive-backup.sh",
)

_REQUIRED = {
    "factor_store.py": FACTOR_STORE_SRC,
    "recipe_fetcher.py": RECIPE_FETCHER_SRC,
    "build_factor_catalog.py": CATALOG_SRC,
    "factor_query.py": FACTOR_QUERY_SRC,
    "factor_screener.py": SCREENER_SRC,
    "research_data_preflight.py": PREFLIGHT_SRC,
    "hk43-gdrive-backup.sh": BACKUP_SH,
}
_MISSING = sorted(k for k, v in _REQUIRED.items() if v is None)
if _MISSING:
    pytest.skip(f"被测文件在暂存与生产布局下都找不到: {', '.join(_MISSING)}",
                allow_module_level=True)


# ---------- 通用工具 ----------

def _load_module(path, name):
    """按路径加载为独立模块(不注册进 sys.modules, 零残留)。"""
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _wpq(path, df):
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)


TS_CODES = ("000001.SZ", "600519.SH", "000858.SZ")
NEUTRAL_COLS = ("估值_中性", "低波_中性", "低流动性_中性", "分析师_中性", "动量_中性",
                "反转_中性", "市值_中性", "成长_中性", "盈利_中性", "红利_中性")
MONTH_ENDS = ("2026-10-30", "2026-11-30")


def build_fixture_store(base):
    """最小隔离因子 store(全 tmp): SW 三件套 + cons7 + cjpy70 + pit/pit_v8/sw_ml_vit + 目录样例。"""
    base = Path(base)
    fdir = base / "factors"

    # SW 月末宽表三件套(键=date; 值随月份 j 放大, 便于断言命中正确月份)
    rows = []
    for j, d in enumerate(MONTH_ENDS):
        for i, code in enumerate(TS_CODES):
            rows.append({"date": d, "ts_code": code, "EP": 100 * j + i,
                         "BP": 1000 * j + i, "估值": 100 * j + 10 + i,
                         "GBM量价": 100 * j + 20 + i / 10.0})
    _wpq(fdir / "sw_raw_monthend_v2.parquet", pd.DataFrame(rows))
    rows = [{"date": d, "ts_code": c, "CN_ASHARE_CHIP__COST": 100 * j + i}
            for j, d in enumerate(MONTH_ENDS) for i, c in enumerate(TS_CODES)]
    _wpq(fdir / "sw_chip_monthend_v2.parquet", pd.DataFrame(rows))
    rows = []
    for j, d in enumerate(MONTH_ENDS):
        for i, code in enumerate(TS_CODES):
            row = {"date": d, "ts_code": code}
            for k, col in enumerate(NEUTRAL_COLS):
                row[col] = float(100 * j + 10 * i + k)
            rows.append(row)
    _wpq(fdir / "sw_neutral_monthend.parquet", pd.DataFrame(rows))

    # sw v1 活 CSV(catalog 只读表头; 数据已退役)
    fdir.mkdir(parents=True, exist_ok=True)
    (fdir / "sw_factor_value.csv").write_text("date,ts_code,估值\n", encoding="utf-8")

    # ts 付费清单
    pd.DataFrame([
        {"factor_name": "alpha101_44", "factor_type": "Alpha101", "factor_desc": "test alpha"},
        {"factor_name": "size", "factor_type": "Size", "factor_desc": "test size"},
    ]).to_csv(base / "ts_factor_list_paid_20261105.csv", index=False)

    # cons7 月度面板 parquet
    rows = []
    for j, ym in enumerate(("202609", "202610", "202611")):
        for i, code in enumerate(TS_CODES):
            rows.append({"ym": ym, "ts_code": code, "eps_fg_1y": float(100 * j + i),
                         "eps_fg_cagr2": 0.3, "pe_fwd_1y": 12.0 + i,
                         "rating_buy_ratio": 0.6, "rating_cover": 5.0,
                         "eps_rev_3m": 0.01, "rating_rev_1m": 0.0})
    _wpq(base / "csi1800_data/cons7_monthly_201801_202612.parquet", pd.DataFrame(rows))

    # cjpy70 manifest + coverage(catalog 必读)
    cjpy_dir = base / "csi1800_data/cjpy70"
    cjpy_dir.mkdir(parents=True, exist_ok=True)
    (cjpy_dir / "manifest.json").write_text(json.dumps({
        "window": {"ym_start": "201801", "ym_end": "202611"},
        "factors": [
            {"factor": "PETTM", "months_done": 70, "formula": "1/TURN", "dtype": "float"},
            {"factor": "SUSPENSION_DAYS", "months_done": 0, "formula": "bad", "dtype": "float"},
        ],
        "server_broken": [{"factor": "SUSPENSION_DAYS", "note": "70/70格FAIL"}],
        "excluded_factors": {"INDEX_PETTM": "纯指数"},
    }, ensure_ascii=False), encoding="utf-8")
    pd.DataFrame({"factor": ["PETTM"], "201801": [0.9], "202611": [0.95]}).to_csv(
        cjpy_dir / "coverage.csv", index=False)

    # pit_v7(x) / pit_v8(y) 双周长表: ME 与 M15 值可区分
    p7 = fdir / "pit_v7"
    p7.mkdir(parents=True, exist_ok=True)
    (p7 / "manifest.json").write_text(json.dumps({
        "factors": [{"factor": "x", "cn_name": "治理测试", "gate": "g",
                     "materialized_start": "20210115", "materialized_end": "20261130",
                     "dates_done": 4, "me_months": 2, "m15_months": 2, "rows": 8}]
    }, ensure_ascii=False), encoding="utf-8")
    _wpq(p7 / "x.parquet", pd.DataFrame([
        {"trade_date": 20261030, "ym": 202610, "period_type": "ME", "ts_code": TS_CODES[0], "value": 1.0},
        {"trade_date": 20261030, "ym": 202610, "period_type": "ME", "ts_code": TS_CODES[1], "value": 5.0},
        {"trade_date": 20261015, "ym": 202610, "period_type": "M15", "ts_code": TS_CODES[0], "value": 2.0},
        {"trade_date": 20261015, "ym": 202610, "period_type": "M15", "ts_code": TS_CODES[1], "value": 6.0},
        {"trade_date": 20261130, "ym": 202611, "period_type": "ME", "ts_code": TS_CODES[0], "value": 1.1},
        {"trade_date": 20261130, "ym": 202611, "period_type": "ME", "ts_code": TS_CODES[1], "value": 5.1},
        {"trade_date": 20261114, "ym": 202611, "period_type": "M15", "ts_code": TS_CODES[0], "value": 2.1},
        {"trade_date": 20261114, "ym": 202611, "period_type": "M15", "ts_code": TS_CODES[1], "value": 6.1},
    ]))
    p8 = fdir / "pit_v8"
    p8.mkdir(parents=True, exist_ok=True)
    (p8 / "manifest.json").write_text(json.dumps({
        "factors": [{"factor": "y", "cn_name": "语义测试", "gate": "g",
                     "materialized_start": "20201231", "materialized_end": "20261130",
                     "dates_done": 4, "me_months": 2, "m15_months": 2, "rows": 8}]
    }, ensure_ascii=False), encoding="utf-8")
    _wpq(p8 / "y.parquet", pd.DataFrame([
        {"trade_date": 20261030, "ym": 202610, "period_type": "ME", "ts_code": TS_CODES[0], "value": 3.0},
        {"trade_date": 20261015, "ym": 202610, "period_type": "M15", "ts_code": TS_CODES[0], "value": 4.0},
        {"trade_date": 20261130, "ym": 202611, "period_type": "ME", "ts_code": TS_CODES[0], "value": 3.1},
        {"trade_date": 20261114, "ym": 202611, "period_type": "M15", "ts_code": TS_CODES[0], "value": 4.1},
    ]))

    # sw_ml_vit(CN_ASHARE_ML_VIT, 别名 VIT量价)
    _wpq(fdir / "sw_ml_vit/CN_ASHARE_ML_VIT.parquet", pd.DataFrame([
        {"trade_date": 20261030, "ym": 202610, "period_type": "ME", "ts_code": TS_CODES[0], "value": 0.52},
        {"trade_date": 20261015, "ym": 202610, "period_type": "M15", "ts_code": TS_CODES[0], "value": 0.55},
        {"trade_date": 20261130, "ym": 202611, "period_type": "ME", "ts_code": TS_CODES[0], "value": 0.53},
        {"trade_date": 20261116, "ym": 202611, "period_type": "M15", "ts_code": TS_CODES[0], "value": 0.56},
    ]))

    # 因子目录样例(meta 别名测试用)
    pd.DataFrame([
        {"factor_id": "sw2.CN_ASHARE_ML_VIT", "factor_name": "CN_ASHARE_ML_VIT", "source": "sw2",
         "category_cn": "机器学习量价(v2)", "warning": ""},
        {"factor_id": "sw2.估值_中性", "factor_name": "估值_中性", "source": "sw2",
         "category_cn": "风格中性化(v2)", "warning": ""},
        {"factor_id": "sw2.BP", "factor_name": "BP", "source": "sw2",
         "category_cn": "细分小因子(v2)", "warning": ""},
        {"factor_id": "pit.x", "factor_name": "x", "source": "pit",
         "category_cn": "V7纯PIT因子", "warning": ""},
        {"factor_id": "pit_v8.y", "factor_name": "y", "source": "pit_v8",
         "category_cn": "V8纯PIT因子", "warning": ""},
    ]).to_csv(fdir / "factor_catalog.csv", index=False)
    return base


# ---------- fixtures ----------

@pytest.fixture()
def fs_mod(tmp_path, monkeypatch):
    """隔离副本加载 factor_store.py: 源文件复制进 tmp_path, 模块级默认目录全部指向 tmp。"""
    monkeypatch.setenv("FMDATA_FACTOR_STORE", str(tmp_path / "default_factors"))
    monkeypatch.setenv("FMDATA_CSI1800_DATA", str(tmp_path / "default_csi1800"))
    dst = tmp_path / "factor_store_copy.py"
    dst.write_text(FACTOR_STORE_SRC.read_text(encoding="utf-8"), encoding="utf-8")
    return _load_module(dst, "b3_factor_store_copy")


@pytest.fixture()
def factor_root(tmp_path):
    """隔离因子 store 根(其下 factors/ 是 FactorStore 的 root)。"""
    return build_fixture_store(tmp_path / "fstore")


@pytest.fixture()
def fq_mod(tmp_path, monkeypatch):
    """factor_query.py 隔离加载: FMDATA_STORE_DIR 与默认锁路径都指向 tmp。"""
    monkeypatch.setenv("FMDATA_STORE_DIR", str(tmp_path / "fqstore"))
    monkeypatch.setenv("FMDATA_QUERY_LOCK", str(tmp_path / "fqstore" / "fq.lock"))
    return _load_module(FACTOR_QUERY_SRC, "b3_factor_query")


@pytest.fixture()
def register_fs_copy(fs_mod, monkeypatch):
    """把隔离副本注册进 sys.modules, 供 factor_query sw2 路由的懒加载命中。"""
    monkeypatch.setitem(sys.modules, "fmdata", types.ModuleType("fmdata"))
    monkeypatch.setitem(sys.modules, "fmdata.factor_store", fs_mod)
    return fs_mod


# ---------- 1. FactorStore 加固 ----------

def test_nonpit_guard_default_allows_and_audits_isolated_root(fs_mod, factor_root, tmp_path):
    fdir = factor_root / "factors"
    fs = fs_mod.FactorStore(root=str(fdir))
    # 默认(不传/传 True)放行: 围栏层调用在未物化的隔离目录上应报 KeyError 而非 PermissionError
    with pytest.raises(KeyError):
        fs.cross_section_by_id("htsc.demo", "2026-11")
    audit = fdir / "_nonpit_audit.log"
    assert audit.exists(), "默认放行必须写 root 下的审计日志"
    assert "htsc.demo" in audit.read_text(encoding="utf-8")
    fs._nonpit_guard("cjpy.PETTM")
    assert "cjpy.PETTM" in audit.read_text(encoding="utf-8")
    # 审计不落在 tmp 之外(零生产触碰)
    assert audit.parent == fdir

    # 默认 root=STORE(已被环境变量指到 tmp)时走旧路径: cjpy70/audit.log(也在 tmp 里)
    fs_default = fs_mod.FactorStore()
    fs_default._nonpit_guard("cjpy.PETTM")
    legacy_audit = tmp_path / "default_csi1800/cjpy70/audit.log"
    assert legacy_audit.exists(), "root==STORE 分支应保持旧审计路径(环境变量指到 tmp)"
    assert "cjpy.PETTM" in legacy_audit.read_text(encoding="utf-8")


def test_nonpit_guard_explicit_false_hard_denies(fs_mod, factor_root):
    fdir = factor_root / "factors"
    fs = fs_mod.FactorStore(root=str(fdir))
    with pytest.raises(PermissionError, match="allow_nonpit=False 拒绝读取"):
        fs._nonpit_guard("cjpy.PETTM", allow_nonpit=False)
    with pytest.raises(PermissionError, match="allow_nonpit=False 拒绝读取"):
        fs.cross_section_by_id("htsc.demo", "2026-11", allow_nonpit=False)
    with pytest.raises(PermissionError, match="allow_nonpit=False 拒绝读取"):
        fs.factor_history_by_id("cjpy.PETTM", "000001.SZ", allow_nonpit=False)
    assert not (fdir / "_nonpit_audit.log").exists(), "硬拒绝路径不得写审计"


def test_nonpit_guard_readonly_root_does_not_crash(fs_mod, tmp_path):
    ro = tmp_path / "ro_store"
    ro.mkdir()
    blocker = ro / "occupying_file"
    blocker.write_text("x", encoding="utf-8")
    if os.geteuid() == 0:
        # root 绕过权限位: 用「文件占位目录」触发 OSError 分支
        fs = fs_mod.FactorStore(root=str(blocker))
    else:
        ro.chmod(0o555)
        fs = fs_mod.FactorStore(root=str(ro))
    try:
        fs._nonpit_guard("htsc.demo")   # 写审计失败必须静默, 不得抛 OSError
    finally:
        ro.chmod(0o755)


def test_cross_section_any_sw_neutral(fs_mod, factor_root):
    fs = fs_mod.FactorStore(root=str(factor_root / "factors"))
    df = fs.cross_section_any("sw2.估值_中性", "2026-11")
    assert list(df.columns) == ["ts_code", "value"]
    assert len(df) == 3
    s = df.set_index("ts_code")["value"]
    assert s["000001.SZ"] == pytest.approx(100.0)   # 2026-11: j=1, i=0, k=0
    assert s["600519.SH"] == pytest.approx(110.0)   # i=1
    # 同列 2026-10 值不同(确认月过滤生效)
    s10 = fs.cross_section_any("sw2.动量_中性", "2026-10").set_index("ts_code")["value"]
    assert s10["000001.SZ"] == pytest.approx(4.0)   # j=0, i=0, k=4


def test_meta_vit_alias(fs_mod, factor_root):
    fs = fs_mod.FactorStore(root=str(factor_root / "factors"))
    m = fs.meta("sw2.VIT量价")
    assert m["factor_id"] == "sw2.CN_ASHARE_ML_VIT"
    m2 = fs.meta("sw2.CN_ASHARE_ML_VIT")
    assert m2["factor_name"] == m["factor_name"] == "CN_ASHARE_ML_VIT"
    with pytest.raises(KeyError):
        fs.meta("sw2.不存在的列")


def test_factor_history_pit_period_types(fs_mod, factor_root):
    fs = fs_mod.FactorStore(root=str(factor_root / "factors"))
    s_m15 = fs.factor_history_by_id("pit.x", "000001.SZ", period_type="M15")
    assert list(s_m15.index) == ["2026-10", "2026-11"]
    assert list(s_m15.to_numpy()) == [2.0, 2.1]
    s_me = fs.factor_history_by_id("pit.x", "000001.SZ")   # 默认 period_type="ME" 与旧版一致
    assert list(s_me.index) == ["2026-10", "2026-11"]
    assert list(s_me.to_numpy()) == [1.0, 1.1]
    s_explicit_me = fs.factor_history_by_id("pit.x", "000001.SZ", period_type="ME")
    assert list(s_explicit_me.to_numpy()) == [1.0, 1.1]
    s_all = fs.factor_history_by_id("pit.x", "000001.SZ", period_type=None)
    assert list(s_all.index) == ["20261015", "20261030", "20261114", "20261130"]  # trade_date 字符串索引
    assert s_all["20261015"] == 2.0 and s_all["20261030"] == 1.0


def test_factor_history_pit_v8_and_ml_vit_period_types(fs_mod, factor_root):
    fs = fs_mod.FactorStore(root=str(factor_root / "factors"))
    s15 = fs.factor_history_by_id("pit_v8.y", "000001.SZ", period_type="M15")
    assert list(s15.to_numpy()) == [4.0, 4.1]
    sall = fs.factor_history_by_id("pit_v8.y", "000001.SZ", period_type=None)
    assert "20261015" in sall.index and sall["20261015"] == 4.0
    vit_me = fs.factor_history_by_id("sw2.VIT量价", "000001.SZ")
    assert list(vit_me.to_numpy()) == [0.52, 0.53]
    vit_m15 = fs.factor_history_by_id("sw2.CN_ASHARE_ML_VIT", "000001.SZ", period_type="M15")
    assert list(vit_m15.to_numpy()) == [0.55, 0.56]
    vit_all = fs.factor_history_by_id("sw2.CN_ASHARE_ML_VIT", "000001.SZ", period_type=None)
    assert list(vit_all.index) == ["20261015", "20261030", "20261116", "20261130"]


def test_factor_history_signature_backward_compatible(fs_mod):
    sig = inspect.signature(fs_mod.FactorStore.factor_history_by_id)
    assert list(sig.parameters) == ["self", "factor_id", "ts_code", "allow_nonpit", "period_type"]
    assert sig.parameters["allow_nonpit"].default is True
    assert sig.parameters["period_type"].default == "ME"


def test_resolve_sw2_indrot_dynamic_glob(fs_mod, tmp_path):
    csi = tmp_path / "csi1800_data"
    csi.mkdir(parents=True)
    # 空目录 → 回退旧文件名(同目录)
    assert fs_mod._resolve_sw2_indrot_path(str(csi)) == str(csi / "sw2_indrot_stock_201801_202610.parquet")
    # 新文件名动态命中, 且取字典序最新
    (csi / "sw2_indrot_stock_201801_202610.parquet").write_bytes(b"p")
    (csi / "sw2_indrot_stock_201801_202712.parquet").write_bytes(b"p")
    hit = fs_mod._resolve_sw2_indrot_path(str(csi))
    assert hit.endswith("sw2_indrot_stock_201801_202712.parquet")
    # 模块初始化同样走动态解析(环境变量把 CSI1800_DATA 指到了 tmp)
    assert fs_mod._resolve_sw2_indrot_path() == fs_mod._SW_TABLES["sw2_indrot"]


# ---------- 2. build_factor_catalog ----------

def test_catalog_includes_sw_neutral_and_no_duplicates(tmp_path, monkeypatch):
    store = build_fixture_store(tmp_path / "catstore")
    monkeypatch.setenv("FMDATA_STORE_DIR", str(store))
    monkeypatch.setenv("FMDATA_CATALOG_LOCK", str(tmp_path / "cat.lock"))
    _load_module(CATALOG_SRC, "b3_catalog_build")
    out = pd.read_csv(store / "factors/factor_catalog.csv", dtype=str).fillna("")
    assert not out.factor_id.duplicated().any(), "factor_id 不得重复"
    neutral = out[(out.source == "sw2") & (out.factor_name.str.endswith("_中性"))]
    assert len(neutral) == 10, f"sw_neutral 应入目录 10 条, 实际 {len(neutral)}"
    assert set(neutral.factor_name) == set(NEUTRAL_COLS)
    assert (neutral.category_cn == "风格中性化(v2)").all()
    assert neutral.description.iloc[0].startswith("申万风格中性化月末截面")
    assert "sw_neutral_monthend.parquet" in neutral.description.iloc[0]
    for col in ("低波_中性", "反转_中性"):
        warn = out[out.factor_id == f"sw2.{col}"].iloc[0].warning
        assert "🔴合成方向与 v1 z 基相反" in warn, f"{col} 缺方向反转红线"
    for col in ("估值_中性", "动量_中性"):
        warn = out[out.factor_id == f"sw2.{col}"].iloc[0].warning
        assert "🔴合成方向与 v1 z 基相反" not in warn
    # 旧 facade 文案已更新; raw/chip 登记不被 neutral 覆盖
    bp_row = out[out.factor_id == "sw2.BP"].iloc[0]
    assert "facade不支持sw2前缀" not in bp_row.query_method
    assert "支持 POST /fetch/factor_query (sw2.*)" in bp_row.query_method
    assert out[out.factor_id == "sw2.估值"].iloc[0].category_cn == "风格(v2raw)"
    assert out[out.factor_id == "sw2.CN_ASHARE_CHIP__COST"].iloc[0].category_cn == "筹码(v2)"


# ---------- 3. factor_query ----------

def test_factor_query_pit_m15_not_silently_me(fq_mod, tmp_path):
    store = build_fixture_store(tmp_path / "fqstore")
    out_csv = tmp_path / "out_pit.csv"
    lock = tmp_path / "fq.lock"
    fq_mod.run_query("pit.x", trade_date="2026-10-M15", store_dir=store,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert list(df.columns) == ["factor_name", "ts_code", "trade_date", "factor_value"]
    assert set(df.trade_date) == {"20261015"}, "M15 查询不得静默返回 ME"
    assert df[df.ts_code == "000001.SZ"].iloc[0].factor_value == 2.0
    # 纯 YYYYMM → ME
    fq_mod.run_query("pit.x", trade_date="202610", store_dir=store,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert set(df.trade_date) == {"20261030"}
    assert df[df.ts_code == "000001.SZ"].iloc[0].factor_value == 1.0
    # YYYY-MM-ME 也认
    fq_mod.run_query("pit.x", trade_date="2026-11-ME", store_dir=store,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert set(df.trade_date) == {"20261130"}


def test_factor_query_invalid_trade_date_dies(fq_mod, tmp_path, capsys):
    store = build_fixture_store(tmp_path / "fqstore")
    with pytest.raises(SystemExit) as ei:
        fq_mod.run_query("pit.x", trade_date="bad", store_dir=store,
                         out_csv=tmp_path / "x.csv", lock_path=tmp_path / "l.lock")
    assert ei.value.code == 1
    err = capsys.readouterr().err
    assert "pit.x trade_date 格式无效" in err
    assert "ValueError" not in err   # 不再抛裸 ValueError


def test_factor_query_sw2_route(fq_mod, register_fs_copy, factor_root, tmp_path, capsys):
    out_csv = tmp_path / "sw2_out.csv"
    lock = tmp_path / "l.lock"
    fq_mod.run_query("sw2.BP", trade_date="2026-11", store_dir=factor_root,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert list(df.columns) == ["factor_name", "ts_code", "trade_date", "factor_value"]
    assert len(df) == 3
    assert set(df.trade_date) == {"202611"}
    assert df[df.ts_code == "600519.SH"].iloc[0].factor_value == 1001.0
    # ts_code 过滤
    fq_mod.run_query("sw2.BP", trade_date="2026-11", ts_code="000001.SZ",
                     store_dir=factor_root, out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv)
    assert len(df) == 1 and df.iloc[0].ts_code == "000001.SZ"
    # stock_research 调用惯例传 8 位日期: 月末宽表键=月, 必须归一为 YYYY-MM(不得拼成 2026-1130 查空)
    fq_mod.run_query("sw2.BP", trade_date="20261130", store_dir=factor_root,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert len(df) == 3 and set(df.trade_date) == {"20261130"}
    assert df[df.ts_code == "600519.SH"].iloc[0].factor_value == 1001.0
    # VIT 双周长表原样透传 8 位日期(精确 ME 日)
    fq_mod.run_query("sw2.VIT量价", trade_date="20261030", store_dir=factor_root,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert set(df.trade_date) == {"20261030"}
    assert df[df.ts_code == "000001.SZ"].iloc[0].factor_value == 0.52
    # 无 trade_date 显式报错
    with pytest.raises(SystemExit):
        fq_mod.run_query("sw2.BP", trade_date="", store_dir=factor_root,
                         out_csv=out_csv, lock_path=lock)
    # 情绪/择时表显式指引, 不走截面
    with pytest.raises(SystemExit) as ei:
        fq_mod.run_query("sw2.MARKET_SENTIMENT__TRADITIONAL", trade_date="2026-11",
                         store_dir=factor_root, out_csv=out_csv, lock_path=lock)
    assert ei.value.code == 1
    assert "非个股截面" in capsys.readouterr().err


def test_factor_query_cons7_preferred_and_empty_fail_closed(fq_mod, tmp_path, capsys):
    store = build_fixture_store(tmp_path / "fqstore")
    out_csv = tmp_path / "cons_out.csv"
    lock = tmp_path / "l.lock"
    # 命中 cons7 parquet 历史月; fixture 故意不建 consensus_factors.csv, 走 CSV 即失败 → 证明走 parquet
    assert not (store / "fundamentals/consensus_factors.csv").exists()
    fq_mod.run_query("cons.eps_fg_1y", trade_date="202611", store_dir=store,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert set(df.trade_date) == {"202611"}
    assert len(df) == 3
    assert df[df.ts_code == "000001.SZ"].iloc[0].factor_value == 200.0
    # 当月周快照(cons7 只到 202611, 查 20261213)→ 自动回退 CONS_CSV 周快照长表; 此时才建 CSV
    fund_dir = store / "fundamentals"
    fund_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([
        {"factor_name": "eps_fg_1y", "ts_code": "000001.SZ", "trade_date": "20261213",
         "factor_value": 0.42},
        {"factor_name": "eps_fg_1y", "ts_code": "600519.SH", "trade_date": "20261213",
         "factor_value": 0.51},
    ]).to_csv(fund_dir / "consensus_factors.csv", index=False)
    fq_mod.run_query("cons.eps_fg_1y", trade_date="20261213", store_dir=store,
                     out_csv=out_csv, lock_path=lock)
    df = pd.read_csv(out_csv, dtype={"trade_date": str})
    assert set(df.trade_date) == {"20261213"}, "cons7 缺该月应回退周快照长表"
    assert df[df.ts_code == "000001.SZ"].iloc[0].factor_value == 0.42
    # 空结果 fail-closed: cons7 缺月且回退后仍空 → 退出 1 且不覆写已有输出
    out_csv.write_text("SENTINEL", encoding="utf-8")
    with pytest.raises(SystemExit) as ei:
        fq_mod.run_query("cons.eps_fg_1y", trade_date="199001", store_dir=store,
                         out_csv=out_csv, lock_path=lock)
    assert ei.value.code == 1
    assert out_csv.read_text(encoding="utf-8") == "SENTINEL", "空结果不得覆写输出文件"
    assert "cons.eps_fg_1y 无数据" in capsys.readouterr().err
    # 无残留 .tmp 文件
    assert not list(out_csv.parent.glob(".*tmp*"))


def test_factor_query_main_priority_and_atomic_write(fq_mod, tmp_path, monkeypatch):
    store = build_fixture_store(tmp_path / "fqstore")   # fq_mod 的 FMDATA_STORE_DIR 即此路径
    assert fq_mod.STORE == Path(store) or str(fq_mod.STORE) == str(store)
    monkeypatch.setenv("FMDATA_PARAMS", json.dumps(
        {"factor_id": "cons.eps_fg_1y", "trade_date": "202611"}))
    # argv 应压过 FMDATA_PARAMS
    rc = fq_mod.main(["--factor-id", "pit.x", "--trade-date", "2026-10-M15"])
    assert rc == 0
    df = pd.read_csv(store / "factors/factor_query.csv", dtype={"trade_date": str})
    assert set(df.trade_date) == {"20261015"}   # argv 的 pit M15 生效, 不是 cons
    # PID 临时文件 + os.replace → 无残留
    assert not list((store / "factors").glob(".*tmp*"))


# ---------- 4. factor_screener ----------

def _stub_screener_imports(monkeypatch, factor_store_stub):
    rs = types.ModuleType("research_stats")
    rs.benjamini_hochberg = lambda *a, **k: []
    rs.deflated_sharpe = lambda *a, **k: {"sr0": float("nan"), "stat": float("nan"),
                                          "dsr": float("nan")}
    monkeypatch.setitem(sys.modules, "research_stats", rs)
    monkeypatch.setitem(sys.modules, "fmdata", types.ModuleType("fmdata"))
    monkeypatch.setitem(sys.modules, "fmdata.factor_store", factor_store_stub)
    ie = types.ModuleType("index_enhancement")
    ie_alpha = types.ModuleType("index_enhancement.alpha")
    ie_sel = types.ModuleType("index_enhancement.alpha.factor_selection")
    ie_sel._newey_west_tstat = lambda *a, **k: float("nan")
    ie_res = types.ModuleType("index_enhancement.research")
    ie_fe = types.ModuleType("index_enhancement.research.factor_eval")
    ie_fe.quantile_forward_returns = lambda *a, **k: pd.DataFrame()
    ie_fe.rank_ic_series = lambda *a, **k: pd.Series(dtype=float)
    ie_fe.summarize_ic = lambda *a, **k: types.SimpleNamespace(
        mean_ic=0.0, icir=0.0, positive_ratio=0.0, observations=0)
    monkeypatch.setitem(sys.modules, "index_enhancement", ie)
    monkeypatch.setitem(sys.modules, "index_enhancement.alpha", ie_alpha)
    monkeypatch.setitem(sys.modules, "index_enhancement.alpha.factor_selection", ie_sel)
    monkeypatch.setitem(sys.modules, "index_enhancement.research", ie_res)
    monkeypatch.setitem(sys.modules, "index_enhancement.research.factor_eval", ie_fe)
    try:
        import scipy.stats  # noqa: F401
    except Exception:
        st = types.ModuleType("scipy.stats")
        st.kurtosis = lambda *a, **k: 0.0
        st.skew = lambda *a, **k: 0.0
        st.norm = types.SimpleNamespace(sf=lambda *a, **k: 0.5)
        sc = types.ModuleType("scipy")
        sc.stats = st
        monkeypatch.setitem(sys.modules, "scipy", sc)
        monkeypatch.setitem(sys.modules, "scipy.stats", st)


def test_screener_namespaces_and_zero_std(monkeypatch):
    src = SCREENER_SRC.read_text(encoding="utf-8")
    assert '"cons", "cjpy", "htsc", "sw2", "ts", "rce", "rce_asof", "pit", "pit_v8"' in src
    assert "rce./rce_asof./pit./pit_v8." in src          # 错误提示文案同步
    assert "moomoo_iv_history" not in src      # 已上线源移出待接线表
    assert "cboe_iv_surface" not in src
    stub = types.ModuleType("fmdata.factor_store")
    stub.FactorStore = object
    _stub_screener_imports(monkeypatch, stub)
    monkeypatch.setattr(sys, "path", list(sys.path))   # 模块会自插 sys.path, 用副本隔离
    mod = _load_module(SCREENER_SRC, "b3_factor_screener")
    sr_const, t_const = mod.long_short_stats(pd.Series([1.0, 1.0, 1.0, 1.0, 1.0]))
    assert pd.isna(sr_const) and pd.isna(t_const), "零标准差必须回 NaN, 不产 inf"
    sr_ok, t_ok = mod.long_short_stats(pd.Series([0.1, -0.2, 0.3, -0.1, 0.2, 0.05, -0.05]))
    assert np.isfinite(sr_ok) and np.isfinite(t_ok)
    assert mod.long_short_stats(pd.Series([1.0])) == (np.nan, np.nan) or \
        (pd.isna(mod.long_short_stats(pd.Series([1.0]))[0]))
    # 白名单逻辑: rce/pit/pit_v8 不再被拒(直接调源码级常量验证)
    import ast
    tree = ast.parse(src)
    tuples = [n for n in ast.walk(tree) if isinstance(n, ast.Tuple)
              and all(isinstance(e, ast.Constant) and e.value in
                      ("cons", "cjpy", "htsc", "sw2", "ts", "rce", "rce_asof", "pit", "pit_v8")
                      for e in n.elts) and len(n.elts) == 9]
    assert tuples, "应存在 9 元命名空间白名单元组"


# ---------- 5. research_data_preflight ----------

def _make_preflight_store(tmp_path):
    """预检隔离底座: 目录 480 行覆盖 8 源 + sw_sentiment 三表非空 + 一致预期周快照。"""
    store = build_fixture_store(tmp_path / "pstore")
    sources = ["sw2", "ts", "cons", "cjpy", "htsc", "rce", "pit", "pit_v8"]
    rows = []
    for i in range(480):
        s = sources[i % len(sources)]
        rows.append({"factor_id": f"{s}.f{i}", "factor_name": f"f{i}", "source": s,
                     "category_cn": "c", "frequency": "monthly", "format": "wide",
                     "universe": "全A", "history_start": "2016-01", "pit_status": "p",
                     "query_method": "q", "description": "d", "warning": ""})
    pd.DataFrame(rows).to_csv(store / "factors/factor_catalog.csv", index=False)
    sdir = store / "factors/sw_sentiment"
    for fn in ("sw_market_sentiment.parquet", "sw_sentiment_timing_daily.parquet",
               "sw_sentiment_timing_weekly.parquet"):
        _wpq(sdir / fn, pd.DataFrame({"trade_date": ["2026-12-11"], "code": ["000300.SH"],
                                      "v": [1.0]}))
    snaps = store / "fundamentals/consensus_snapshots"
    snaps.mkdir(parents=True, exist_ok=True)
    (snaps / "snapshot_20261210.csv").write_text("factor_name,ts_code,trade_date,factor_value\n",
                                                 encoding="utf-8")
    return store


def test_research_data_preflight_ready_and_blocked(tmp_path):
    store = _make_preflight_store(tmp_path)
    mod = _load_module(PREFLIGHT_SRC, "b3_preflight")
    probe_ok = lambda url: {"ok": True}  # noqa: E731

    # 生产真结构注入: factor_scan() = (rows, stats) 2 元组
    healthy_rows = [
        ("sw2", "sw_raw_monthend_v2", "20261130", ["20261130"], []),
        ("pit_v7", "x", "20261114", ["20261114", "20261130"], []),
    ]
    buf = io.StringIO()
    assert mod.run_preflight(store_dir=str(store), scan_fn=lambda: (healthy_rows, {}),
                             probe_fn=probe_ok, out=buf) == 0
    assert "VERDICT: READY" in buf.getvalue()
    assert "2库/2文件" in buf.getvalue(), "READY 详情应打印实际扫描的库数/文件数"

    # 缺期: rows 第 5 项 missing 非空 → BLOCKED 且按库聚合点名
    missing_rows = list(healthy_rows) + [
        ("pit_v7", "x", "20261114", ["20261114"], ["20261130"]),
    ]
    buf2 = io.StringIO()
    rc2 = mod.run_preflight(store_dir=str(store), scan_fn=lambda: (missing_rows, {}),
                            probe_fn=probe_ok, out=buf2)
    assert rc2 == 1
    assert "VERDICT: BLOCKED" in buf2.getvalue()
    assert "pit_v7(缺期文件 1)" in buf2.getvalue()

    src = PREFLIGHT_SRC.read_text(encoding="utf-8")
    assert "sw_factor_value_v1_frozen" not in src
    assert '"202607" >=' not in src
    assert "run_preflight" in src


def test_research_data_preflight_scan_tuple_fail_closed(tmp_path):
    store = _make_preflight_store(tmp_path)
    mod = _load_module(PREFLIGHT_SRC, "b3_preflight_fail")
    probe_ok = lambda url: {"ok": True}  # noqa: E731
    # 空 rows: fail-closed BLOCKED(扫描为空不算健康)
    buf1 = io.StringIO()
    assert mod.run_preflight(store_dir=str(store), scan_fn=lambda: ([], {}),
                             probe_fn=probe_ok, out=buf1) == 1
    assert "0个因子文件(扫描为空)" in buf1.getvalue()
    # stats 任一值>0: 有文件没查成/读不了 → BLOCKED 且带 原因:个数
    ok_row = [("sw2", "sw_raw_monthend_v2", "20261130", ["20261130"], [])]
    buf2 = io.StringIO()
    assert mod.run_preflight(store_dir=str(store),
                             scan_fn=lambda: (ok_row, {"read_error": 3}),
                             probe_fn=probe_ok, out=buf2) == 1
    assert "read_error:3" in buf2.getvalue()
    # stats 全 0 不算读不了 → READY
    buf3 = io.StringIO()
    assert mod.run_preflight(store_dir=str(store),
                             scan_fn=lambda: (ok_row, {"read_error": 0}),
                             probe_fn=probe_ok, out=buf3) == 0
    assert "VERDICT: READY" in buf3.getvalue()
    # 扫描器挂了也是 BLOCKED(exit 1), 不崩
    buf4 = io.StringIO()
    assert mod.run_preflight(store_dir=str(store),
                             scan_fn=lambda: (_ for _ in ()).throw(RuntimeError("boom")),
                             probe_fn=probe_ok, out=buf4) == 1


def test_scan_factor_stores_passes_asof_kwarg(monkeypatch):
    """真机实测: factor_scan(asof=None) 会抛 'NoneType' object is not subscriptable——
    默认扫描器必须显式传 asof=昨日(UTC+8)的 ISO 日期。"""
    fake = types.ModuleType("fmdata_daily_lag")
    calls = {}

    def fake_scan(*args, **kwargs):
        calls["args"] = args
        calls["kwargs"] = kwargs
        return ([], {})

    fake.factor_scan = fake_scan
    monkeypatch.setitem(sys.modules, "fmdata_daily_lag", fake)
    monkeypatch.setattr(sys, "path", list(sys.path))   # 模块会自插 path, 用副本隔离
    mod = _load_module(PREFLIGHT_SRC, "b3_preflight_asof")
    mod._scan_factor_stores()
    assert calls["kwargs"].get("asof"), "_scan_factor_stores 必须以关键字传 asof, 不得无参调用"
    assert calls["args"] == (), "asof 必须走关键字参数"
    expected = (dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).date()
                - dt.timedelta(days=1)).isoformat()
    assert calls["kwargs"]["asof"] == expected, "asof 应为昨日北京时间(UTC+8)的 ISO 日期"
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}", calls["kwargs"]["asof"])


# ---------- 6. recipe_fetcher ----------

def test_fetch_stale_skips_on_demand_variants(monkeypatch):
    fake_cfg = types.ModuleType("fmdata.config")
    fake_cfg.STORE_DIR = "/tmp/b3-fake-store"
    fake_cfg.EM_API_KEY = ""
    fake_cfg.SW_MCP_URL = ""
    fake_cfg.SW_MCP_CODE = ""
    fake_cfg.WESTOCK_MCP_URL = ""
    monkeypatch.setitem(sys.modules, "fmdata", types.ModuleType("fmdata"))
    monkeypatch.setitem(sys.modules, "fmdata.config", fake_cfg)
    mod = _load_module(RECIPE_FETCHER_SRC, "b3_recipe_fetcher")

    fake_registry = types.ModuleType("fmdata.registry")
    fake_registry.list_datasets = lambda: {
        "a_on_demand": {"update_freq": "on_demand", "recipe": {"file": "x"}},
        "b_ondemand": {"update_freq": "ondemand", "recipe": {"file": "x"}},
        "c_daily": {"update_freq": "daily", "recipe": {"file": "x"},
                    "last_updated": "2000-01-01 00:00:00"},
    }
    monkeypatch.setitem(sys.modules, "fmdata.registry", fake_registry)
    calls = []

    def fake_fetch(name, params_override=None):
        calls.append(name)
        return {"status": "ok"}

    monkeypatch.setattr(mod, "fetch_dataset", fake_fetch)
    results = mod.fetch_stale(max_age_hours=1)
    assert calls == ["c_daily"], "on_demand 与 ondemand 都必须被跳过"
    assert [r["name"] for r in results] == ["c_daily"]


# ---------- 7. hk43-gdrive-backup.sh ----------

def test_hk43_backup_script_static():
    src = BACKUP_SH.read_text(encoding="utf-8")
    assert "gdrive:fmdata-parquet-mirror/store/factors" in src
    assert "sz81:/data/fmdata/store/factors" in src
    lines = src.splitlines()
    # [2/4] 追加的 factors 同步必须在 for 循环 done 之后(不在循环体内)
    loop_idx = next(i for i, l in enumerate(lines) if l.startswith("for subdir in factors"))
    done_idx = next(i for i in range(loop_idx, len(lines)) if lines[i].strip() == "done")
    factors_idx = next(i for i, l in enumerate(lines) if "gdrive:fmdata-parquet-mirror/store/factors" in l)
    assert done_idx < factors_idx, "store/factors 同步要放在 for 循环之后"
    # [3/4] tar 命令续行中间不得夹注释, 六个目录必须都在同一条 tar 命令内
    start = next(i for i, l in enumerate(lines) if l.lstrip().startswith("tar --zstd -cf"))
    end = next(i for i in range(start, len(lines)) if "/etc/nginx/sites-enabled" in lines[i])
    block = lines[start:end + 1]
    assert len(block) >= 6
    for l in block:
        assert not l.lstrip().startswith("#"), f"tar 续行中间夹注释(续行断裂 bug): {l!r}"
    for p in ("/home/ubuntu/.openviking/antigravity-plugin-state",
              "/home/ubuntu/.openviking/codex-plugin-state",
              "/home/ubuntu/.antigravity/workspace/GEMINI.md",
              "/home/ubuntu/.antigravity/workspace/memory",
              "/home/ubuntu/.antigravity/workspace/.agents",
              "/etc/nginx/sites-enabled"):
        assert any(p in l for l in block), f"目录不在 tar 命令参数里: {p}"
    # 注释已移到 tar 命令上方
    comment_idx = next(i for i, l in enumerate(lines) if "2026-12-11" in l and "不再明文进这个快照" in l)
    assert comment_idx < start
    # bash -n 语法检查(只解析不执行)
    r = subprocess.run(["bash", "-n", str(BACKUP_SH)], capture_output=True, text=True)
    assert r.returncode == 0, f"bash -n 失败: {r.stderr}"


# ---------- 8. 汇总: 暂存布局与生产布局兼容性自证 ----------

def test_source_discovery_prefers_staged_layout():
    """暂存布局存在时, 所有被测文件必须解析到 work/ 内, 绝不指向生产路径。"""
    for p in (FACTOR_STORE_SRC, RECIPE_FETCHER_SRC, CATALOG_SRC, FACTOR_QUERY_SRC,
              SCREENER_SRC, PREFLIGHT_SRC, BACKUP_SH):
        assert p is not None
        if STAGED_LAYOUT:
            assert p.is_relative_to(WORK), f"暂存布局下却解析到外部路径: {p}"
        assert "/data/fmdata" not in str(p)
