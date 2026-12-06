"""fmdata.registry 的同名文件发现规则（2026-11-28 加）：store 里出现同名 CSV 时，数据集名归哪一个文件。
全部在临时目录里搭一棵小树，不读真的 store、不联网。背景见台账 SZ3-047：
研究导出里带 daily.csv / daily_basic.csv / adj_factor.csv 这种通用名，老规则「先碰到哪个算哪个」把三个数据集截走了。"""
import importlib.util
import os
import sys

import pytest

_PATH = os.environ.get("REG_MODULE")  # 自测时可以指向一份打了补丁的副本
if _PATH:
    import fmdata  # noqa: F401  先把包正常导入一遍（它自己会 import 真的 fmdata.registry），再把它换成副本
    _spec = importlib.util.spec_from_file_location("fmdata.registry", _PATH)
    R = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(R)
    sys.modules["fmdata.registry"] = R
else:
    R = importlib.import_module("fmdata.registry")

PX = "ts_code,trade_date,open,close,pct_chg\n000001.SZ,20260101,10,10.5,0.5\n"  # 像样的日线
NO_PCT = "ts_code,trade_date,open,close\n000001.SZ,20260101,10,10.5\n"           # 筹码窗口导出里的那种（没有 pct_chg）


@pytest.fixture
def store(tmp_path, monkeypatch):
    root = tmp_path / "store"
    (root / "recipes").mkdir(parents=True)
    monkeypatch.setattr(R, "STORE_DIR", root)
    monkeypatch.setattr(R, "RECIPES_DIR", root / "recipes")
    return root


def put(root, rel, text=PX):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return rel


def recipe(root, text):
    (root / "recipes" / "r.yaml").write_text(text, encoding="utf-8")


# ---------- ② 类别目录下的文件排在子目录里的前面 ----------

def test_file_in_the_category_dir_wins_over_a_nested_export_in_the_same_category(store):
    """同一个类别目录里：子目录那份的路径排在前面（chip_window… < daily.csv），老规则会取到它。"""
    put(store, "market/chip_window_20250701_20260930/daily.csv", NO_PCT)
    put(store, "market/daily.csv")
    assert R._discover_csv_files()["daily"]["file"] == "market/daily.csv"


def test_nested_export_does_not_take_the_dataset_name_from_another_category(store):
    put(store, "market/chip_window_20250701_20260930/daily.csv", NO_PCT)
    put(store, "market/chip_window_ext_20261001_20261027/daily.csv")
    put(store, "research_export/daily.csv")
    assert R._discover_csv_files()["daily"]["file"] == "research_export/daily.csv"


def test_search_order_is_shallow_first_then_by_path(store):
    for rel in ("research_export/csi1800_full_20261005/daily.csv", "market/zzz.csv", "factors/htsc/coverage.csv",
                "_backup_midmonth_20261126/midmonth_dates.csv", "market/chip_window_20250701_20260930/daily.csv",
                "research_export/daily.csv", "factors/htsc.bak.20261126-090938/coverage.csv", "macro/cpi.csv",
                "factors/midmonth/midmonth_dates.csv"):
        put(store, rel)
    got = [str(p.relative_to(store)) for p in R.csv_search_order()]
    assert got == ["macro/cpi.csv", "market/zzz.csv", "research_export/daily.csv",
                   "factors/htsc/coverage.csv", "factors/midmonth/midmonth_dates.csv",
                   "market/chip_window_20250701_20260930/daily.csv", "research_export/csi1800_full_20261005/daily.csv"]


def test_name_that_only_exists_in_subdirs_takes_the_first_in_path_order(store):
    put(store, "market/chip_window_ext_20261001_20261027/moneyflow.csv")
    put(store, "market/chip_window_20250701_20260930/moneyflow.csv")
    assert R._discover_csv_files()["moneyflow"]["file"] == "market/chip_window_20250701_20260930/moneyflow.csv"


def test_csv_loose_in_store_root_is_not_a_dataset(store):
    put(store, "ts_factor_list_paid_20261105.csv")
    put(store, "reference/ts_factor_list_paid_20261105.csv")
    got = R._discover_csv_files()["ts_factor_list_paid_20261105"]
    assert got["file"] == "reference/ts_factor_list_paid_20261105.csv" and got["category"] == "reference"


# ---------- ① 备份目录不参加 ----------

def test_backup_directories_are_skipped(store):
    put(store, "_backup_midmonth_20261126/midmonth_dates.csv")              # 排在字母序最前面的备份目录
    put(store, "factors/midmonth/midmonth_dates.csv")
    put(store, "factors/htsc.bak.20261126-090938/coverage.csv")            # 带 .bak 的备份目录
    put(store, "factors/htsc/coverage.csv")
    got = R._discover_csv_files()
    assert got["midmonth_dates"]["file"] == "factors/midmonth/midmonth_dates.csv"
    assert got["coverage"]["file"] == "factors/htsc/coverage.csv"


# ---------- 配方声明的 file 以配方为准 ----------

def test_recipe_declared_file_wins_over_a_same_name_file_in_another_category(store):
    put(store, "fundamentals/daily_basic.csv", NO_PCT)                     # 同名、排在前面
    put(store, "market/daily_basic.csv")
    recipe(store, "name: daily_basic\nfile: market/daily_basic.csv\nsource: tushare\nupdate_freq: daily\ndescription: 估值\n")
    ds = R._merge_recipes(R._discover_csv_files())["daily_basic"]
    assert ds["file"] == "market/daily_basic.csv" and ds["category"] == "market"
    assert ds["source"] == "tushare" and ds["update_freq"] == "daily" and ds["description"] == "估值"
    assert ds["columns"] == ["ts_code", "trade_date", "open", "close", "pct_chg"] and ds["rows"] == 1


def test_recipe_declaring_a_file_that_is_not_there_leaves_the_discovered_entry_alone(store):
    put(store, "market/daily_basic.csv", NO_PCT)
    recipe(store, "name: daily_basic\nfile: market/moved_elsewhere.csv\nsource: tushare\n")
    ds = R._merge_recipes(R._discover_csv_files())["daily_basic"]
    assert ds["file"] == "market/daily_basic.csv" and ds["columns"] == ["ts_code", "trade_date", "open", "close"]


def test_recipe_that_is_only_an_alias_still_gets_its_placeholder(store):
    put(store, "macro/lpr.csv")
    recipe(store, "name: shibor_lpr\nfile: macro/shibor.csv\nsource: tushare\n")
    ds = R._merge_recipes(R._discover_csv_files())
    assert ds["shibor_lpr"]["file"] == "macro/shibor.csv" and ds["shibor_lpr"]["exists"] is False
    assert ds["lpr"]["file"] == "macro/lpr.csv" and "recipe" not in ds["lpr"]


# ---------- 一直指向子目录的那几个保持原样 ----------

def test_long_standing_nested_binding_is_kept(store):
    put(store, "fundamentals/consensus_panel_full_history.csv")             # 顶层那份
    put(store, "fundamentals/consensus_history/consensus_panel_full_history.csv")
    assert R._discover_csv_files()["consensus_panel_full_history"]["file"] == \
        "fundamentals/consensus_history/consensus_panel_full_history.csv"


def test_pin_only_applies_while_that_file_is_there(store):
    put(store, "fundamentals/consensus_panel_full_history.csv")
    assert R._discover_csv_files()["consensus_panel_full_history"]["file"] == "fundamentals/consensus_panel_full_history.csv"


# ---------- 条目字段没变 ----------

def test_entry_fields_and_date_hint(store):
    put(store, "market/hs300_daily.csv", "date,close\n20260105,3900\n20260106,3910\n")
    put(store, "overseas/notes.csv", "")                                     # 空文件不该炸
    ds = R._discover_csv_files()
    assert ds["hs300_daily"] == {"file": "market/hs300_daily.csv", "category": "market", "rows": 2,
                                 "columns": ["date", "close"], "date_range": ["20260105", "20260106"],
                                 "last_updated": "20260106", "exists": True}
    assert ds["notes"]["rows"] == 0 and ds["notes"]["exists"] is True and ds["notes"]["columns"] == []


def test_init_registry_writes_the_same_binding(tmp_path, monkeypatch):
    """整条链（发现 + 并配方 + 落盘）走一遍：落盘的 registry 里 daily 指顶层那份。"""
    root = tmp_path / "store"
    (root / "recipes").mkdir(parents=True)
    put(root, "market/chip_window_20250701_20260930/daily.csv", NO_PCT)
    put(root, "research_export/daily.csv")
    monkeypatch.setattr(R, "STORE_DIR", root)
    monkeypatch.setattr(R, "RECIPES_DIR", root / "recipes")
    monkeypatch.setattr(R, "REGISTRY_FILE", tmp_path / "registry.json")
    R.init_registry_from_store()
    import json
    saved = json.load(open(tmp_path / "registry.json", encoding="utf-8"))["datasets"]
    assert saved["daily"]["file"] == "research_export/daily.csv" and saved["daily"]["columns"][4] == "pct_chg"


def test_recipe_alias_with_existing_file_gets_real_metadata(store):
    put(store, 'risk_all_a/meta_daily_stats.csv')
    recipe(store, 'name: risk_all_a_stats\ncategory: factors\nfile: risk_all_a/meta_daily_stats.csv\nsource: static\n')
    ds = R._merge_recipes(R._discover_csv_files())['risk_all_a_stats']
    assert ds['exists'] is True and ds['rows'] == 1 and ds['category'] == 'factors'
    assert ds['file'] == 'risk_all_a/meta_daily_stats.csv'
