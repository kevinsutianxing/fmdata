# -*- coding: utf-8 -*-
"""Task 2 离线单测：fmdata 副本上 sw_ml_vit / sw_sentiment 的集成（2026-12-14）。

纯离线：
  - 只导入 /tmp/sw-new-factors-20261214/fmdata/ 里的模块（显式按文件路径加载 daily_lag
    与 governance，杜绝和生产副本串名）；
  - 全部数据用 tmp_path 假 parquet 构造，绝不读写生产 store；
  - 唯一的外部依赖 = 统一交易日历（fmdata_daily_lag.due_anchors 需要，只读）。
"""
import importlib.util
import os
import py_compile
import sys

import pandas as pd
import pytest

FMDATA_ROOT = "/home/ubuntu/fmdata"
WS_SCRIPTS = "/home/ubuntu/claude-workspace/scripts"
for _p in (FMDATA_ROOT, WS_SCRIPTS):
    if _p not in sys.path:
        sys.path.insert(0, _p)


def _load_by_path(path, name):
    """按文件路径加载模块（fmdata-governance.py 文件名带连字符）。"""
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


fsmod = _load_by_path(os.path.join(FMDATA_ROOT, "fmdata", "factor_store.py"),
                      "fmdata_factor_store_prod")


def _write_ml_vit_parquet(path, rows):
    """CN_ASHARE_ML_VIT 标准 5 列长表。rows = [(trade_date, ym, period_type, ts_code, value), ...]"""
    df = pd.DataFrame(rows, columns=["trade_date", "ym", "period_type", "ts_code", "value"])
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


def _write_sentiment_parquet(path, dates, codes):
    """sw_sentiment 三表同构：trade_date('YYYY-MM-DD') + code + 一个指标列。"""
    df = pd.DataFrame(
        [{"trade_date": d, "code": c, "sent_index": 0.5} for d in dates for c in codes]
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path


ML_VIT_STOCKS = ["000001.SZ", "300750.SZ", "600000.SH"]


# ── 1. sw_ml_vit 截面（ME / M15 / YYYYMMDD / 别名 / 个股全史） ──
def test_factor_store_sw_ml_vit_cross_section_me_m15_and_alias(tmp_path):
    pq_path = _write_ml_vit_parquet(
        tmp_path / "sw_ml_vit" / "CN_ASHARE_ML_VIT.parquet",
        [
            (20261113, 202611, "M15", "000001.SZ", 0.31),
            (20261113, 202611, "M15", "300750.SZ", 0.70),
            (20261113, 202611, "M15", "600000.SH", 0.52),
            (20261130, 202611, "ME", "000001.SZ", 0.27),
            (20261130, 202611, "ME", "300750.SZ", 0.68),
            (20261130, 202611, "ME", "600000.SH", 0.55),
        ],
    )
    assert pq_path.exists()
    fs = fsmod.FactorStore(root=tmp_path)

    # 'YYYY-MM' → ME 截面，3 行且数值精确一致（按 ts_code 升序）
    me = fs.cross_section_any("sw2.CN_ASHARE_ML_VIT", "2026-11")
    assert list(me["ts_code"]) == ["000001.SZ", "300750.SZ", "600000.SH"]
    assert list(me["value"]) == [0.27, 0.68, 0.55]

    # 别名 sw2.VIT量价 + 'YYYY-MM-M15' → M15 截面
    m15 = fs.cross_section_any("sw2.VIT量价", "2026-11-M15")
    assert list(m15["ts_code"]) == ["000001.SZ", "300750.SZ", "600000.SH"]
    assert list(m15["value"]) == [0.31, 0.70, 0.52]

    # 'YYYYMMDD' → 指定交易日截面（=20261130 的 ME）
    by_day = fs.cross_section_any("sw2.CN_ASHARE_ML_VIT", "20261130")
    assert list(by_day["ts_code"]) == ["000001.SZ", "300750.SZ", "600000.SH"]
    assert list(by_day["value"]) == [0.27, 0.68, 0.55]

    # 个股全史：只取 ME，ym 键归一成 'YYYY-MM'
    hist = fs.factor_history_by_id("sw2.CN_ASHARE_ML_VIT", "000001.SZ")
    assert list(hist.index) == ["2026-11"]
    assert list(hist.to_numpy()) == [0.27]


# ── 2. sw_sentiment 切片与校验 ──
def test_factor_store_sw_sentiment_slicing_and_validation(tmp_path):
    dates = ["2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"]
    codes = ["000300.SH", "000852.SH"]
    _write_sentiment_parquet(
        tmp_path / "sw_sentiment" / "sw_market_sentiment.parquet", dates, codes)
    _write_sentiment_parquet(
        tmp_path / "sw_sentiment" / "sw_sentiment_timing_daily.parquet", dates, codes)
    fs = fsmod.FactorStore(root=tmp_path)

    # start/end 两种写法（'YYYYMMDD' / 'YYYY-MM-DD'）按闭区间切片
    sub = fs.sw_sentiment("market_sentiment", start="20261209", end="2026-12-10")
    assert sorted(sub["trade_date"].unique().tolist()) == ["2026-12-09", "2026-12-10"]
    assert len(sub) == 4
    # 返回按 (trade_date, code) 稳定排序
    assert list(sub["trade_date"]) == sorted(sub["trade_date"])

    # code=单个字符串 → 只回该代码
    one = fs.sw_sentiment("timing_daily", code="000852.SH")
    assert set(one["code"]) == {"000852.SH"}
    assert len(one) == len(dates)
    # code=集合/列表 → isin
    many = fs.sw_sentiment("timing_daily", code=["000852.SH", "000300.SH"])
    assert len(many) == len(dates) * 2

    # 未知表名 → KeyError
    with pytest.raises(KeyError):
        fs.sw_sentiment("unknown_table")


# ── 3. daily_lag 登记与缺锚点识别 ──
def test_daily_lag_includes_sw_ml_vit_and_detects_missing_anchor(tmp_path):
    dl = _load_by_path(os.path.join(WS_SCRIPTS, "fmdata_daily_lag.py"),
                       "fmdata_daily_lag_prod")
    assert "sw_ml_vit" in dl.FACTOR_STORES
    entry = dl.FACTOR_STORES["sw_ml_vit"]
    assert entry[1] == "m15_me"
    assert entry[2] == 6

    # 到 asof=2026-12-14 该有的锚点（经统一交易日历）：11-13(M15) + 11-30(ME)
    anchors = dl.due_anchors("m15_me", "2026-12-14", 6)
    assert anchors == [("2026-11-13", "M15"), ("2026-11-30", "ME")]

    pq_path = _write_ml_vit_parquet(
        tmp_path / "factors" / "sw_ml_vit" / "CN_ASHARE_ML_VIT.parquet",
        [(20261113, 202611, "M15", "000001.SZ", 0.31),
         (20261113, 202611, "M15", "300750.SZ", 0.70),
         (20261113, 202611, "M15", "600000.SH", 0.52)],
    )
    rows, stats = dl.factor_scan(
        stores={"sw_ml_vit": entry}, asof="2026-12-14", store=tmp_path)
    assert stats.get("文件不在") is None
    assert len(rows) == 1
    name, stem, latest, due, missing = rows[0]
    assert (name, stem, latest) == ("sw_ml_vit", "CN_ASHARE_ML_VIT", "2026-11-13")
    assert missing == [("2026-11-30", "ME")]

    # 补上 20261130(ME) 之后不再缺
    _write_ml_vit_parquet(
        pq_path,
        [(20261113, 202611, "M15", "000001.SZ", 0.31),
         (20261113, 202611, "M15", "300750.SZ", 0.70),
         (20261113, 202611, "M15", "600000.SH", 0.52),
         (20261130, 202611, "ME", "000001.SZ", 0.27),
         (20261130, 202611, "ME", "300750.SZ", 0.68),
         (20261130, 202611, "ME", "600000.SH", 0.55)],
    )
    rows2, _ = dl.factor_scan(
        stores={"sw_ml_vit": entry}, asof="2026-12-14", store=tmp_path)
    assert len(rows2) == 1
    assert rows2[0][4] == []


# ── 4. 治理脚本两个集合登记三张情绪表 ──
def test_governance_registers_three_sw_sentiment_recipes(tmp_path):
    gov = _load_by_path(os.path.join(FMDATA_ROOT, "scripts", "fmdata-governance.py"),
                        "fmdata_governance_prod")
    three = {"sw_market_sentiment", "sw_sentiment_timing_daily", "sw_sentiment_timing_weekly"}
    assert three <= set(gov.EXTERNALLY_REFRESHED_BY_CRON)
    assert three <= set(gov.A_SHARE_SESSION_RECIPES)


# ── 5. 既有 sw2 通路行为不变：未知列仍走宽表分支抛 KeyError ──
def test_factor_store_existing_sw2_path_unchanged(tmp_path, monkeypatch):
    # 给 raw / chip / sw2_indrot 各立一个最小宽表，让 _sw_column_series 三表 schema 都查得到
    def _min_wide(path, key_col):
        path.parent.mkdir(parents=True, exist_ok=True)
        key_val = ["2026-11-30"] if key_col == "date" else ["202611"]
        pd.DataFrame({key_col: key_val, "ts_code": ["000001.SZ"]}).to_parquet(path, index=False)

    raw = tmp_path / "sw_raw_monthend_v2.parquet"
    chip = tmp_path / "sw_chip_monthend_v2.parquet"
    indrot = tmp_path / "sw2_indrot_stock_201801_202610.parquet"
    _min_wide(raw, "date")
    _min_wide(chip, "date")
    _min_wide(indrot, "ym")
    monkeypatch.setitem(fsmod._SW_TABLES, "sw2_indrot", str(indrot))  # 隔离生产绝对路径

    fs = fsmod.FactorStore(root=tmp_path)
    with pytest.raises(KeyError, match="not in sw raw/chip/neutral/sw2_indrot"):
        fs.cross_section_any("sw2.NOT_EXISTS_COL", "2026-11")


# ── 6. 目录生成器：语法与两段新登记 ──
def test_build_factor_catalog_fmdata_syntax_and_sw_sections(tmp_path):
    src = os.path.join(FMDATA_ROOT, "store", "scripts", "build_factor_catalog.py")
    # 只编译不执行（模块级会读 store 写 csv，绝不 import）
    py_compile.compile(src, cfile=str(tmp_path / "build_factor_catalog.pyc"), doraise=True)
    text = open(src, encoding="utf-8").read()
    assert "SW2_ML_VIT_PQ" in text
    assert "SW2_SENTIMENT_DIR" in text
    assert "FMDATA_STORE_DIR" in text
