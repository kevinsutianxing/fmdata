"""fetch_gfclaw_financial.py：从广发 gfclaw 数仓物化的两个财务数据集，要和原 akshare 文件对得上（2026-11-28）。

原文件副本在 AK_BEFORE（默认 ~/config-backups/akshare-replace-batch3-20261128/before/），换源上线后那里是旧版的唯一留存；
副本不在时对账类测试跳过，结构和命令行测试照跑。每条阈值都来自 11-28 的全量对账
（~/claude-workspace/.checkpoints/akshare-replace-20261128/batch3/recon-fund.md）。全部离线，不调 tushare / akshare。"""
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SCRIPT = Path(os.environ.get("GFF_SCRIPT", str(Path(__file__).resolve().parents[1] / "store" / "scripts" / "fetch_gfclaw_financial.py")))
BEFORE = Path(os.environ.get("AK_BEFORE", str(Path.home() / "config-backups/akshare-replace-batch3-20261128/before")))
TODAY = "2026-11-28"  # 对账那天；income_full 的 8 个报告期以此为基准，这些期的数据不会再变
PERIODS = ["20241231", "20250331", "20250630", "20250930", "20251231", "20260331", "20260630", "20260930"]
INCOME_COLS = ["code", "ts_code", "ann_date", "end_date", "归母净利润_元", "营收_元", "归母净利润_万元"]
EXPRESS_COLS = ["序号", "股票代码", "股票简称", "报告期", "每股收益", "营业收入-营业收入", "营业收入-去年同期", "营业收入-同比增长",
                "净利润-净利润", "净利润-去年同期", "净利润-同比增长", "每股净资产", "净资产收益率", "公告日期"]
NAMES = ["income_full", "performance_express"]

spec = importlib.util.spec_from_file_location("fetch_gfclaw_financial", SCRIPT)
gff = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gff)

needs_before = pytest.mark.skipif(not all((BEFORE / f"{n}.csv").exists() for n in NAMES), reason="没有原 akshare 文件的副本，跳过对账")


@pytest.fixture(scope="module")
def income():
    return gff.build_income_full(TODAY)


@pytest.fixture(scope="module")
def express():
    return gff.build_performance_express()


@pytest.fixture(scope="module")
def old(name=None):
    def _old(n):
        return pd.read_csv(BEFORE / f"{n}.csv", dtype=str)
    return _old


# ---------- 小函数 ----------

@pytest.mark.parametrize("day,expected", [
    ("2026-11-28", PERIODS),
    ("2026-12-31", PERIODS[1:] + ["20261231"]),   # 当天正好是季度末：算在内
    ("2027-01-01", PERIODS[1:] + ["20261231"]),
    ("2026-02-28", ["20240331", "20240630", "20240930", "20241231", "20250331", "20250630", "20250930", "20251231"]),
])
def test_quarter_ends(day, expected):
    """today 当天或之前的最近 8 个季度末。还没到披露季的季度末也在里面（那一期暂时没有行）。"""
    assert gff.quarter_ends(day) == expected


def test_yoy_uses_absolute_value_of_the_base_and_blanks_zero_or_missing():
    cur = pd.Series([120.0, 80.0, -20.0, 120.0, 100.0, 100.0])
    prev = pd.Series([100.0, 100.0, 100.0, -100.0, 0.0, np.nan])
    out = gff._yoy(cur, prev)
    assert out[:4].round(6).tolist() == [20.0, -20.0, -120.0, 220.0] and out[4:].isna().all()


# ---------- income_full ----------

def test_income_full_shape(income):
    assert list(income.columns) == INCOME_COLS
    assert sorted(income["end_date"].unique()) == PERIODS
    assert len(income) >= 35000
    assert not income.duplicated(["code", "end_date"]).any()
    assert income.equals(income.sort_values(["code", "end_date"]).reset_index(drop=True))
    assert income["归母净利润_元"].notna().all()
    assert ((income["归母净利润_万元"] - income["归母净利润_元"] / 10000).abs() < 1e-6).all()
    assert income["ann_date"].str.fullmatch(r"\d{8}").all()
    assert (income["ts_code"].str[:6] == income["code"]).all() and income["code"].str.fullmatch(r"\d{6}").all()


def test_income_full_keeps_the_latest_corrected_row(income):
    """同一期有更正行（数仓把更正前后的两行都留着）时，取公告日最晚的那行——和原脚本「同一期取最新公告」一个意思。"""
    raw = gff._table(gff.INCOME, ["ticker_id", "post_day", "cutoff_day", "scope_tag", "net_profit_parent_amt"])
    raw = raw[(raw["scope_tag"] == gff.CONSOLIDATED) & raw["ticker_id"].str.fullmatch(gff.CODE_PATTERN, na=False)]
    raw["end_date"] = gff._ymd(raw["cutoff_day"])
    raw = raw[raw["end_date"].isin(PERIODS) & raw["net_profit_parent_amt"].notna()]
    changed = raw.groupby(["ticker_id", "end_date"]).filter(lambda g: g["net_profit_parent_amt"].nunique() > 1)
    if changed.empty:
        pytest.skip("数仓这 8 期里没有数值变过的更正行")
    for (ticker, end), g in changed.groupby(["ticker_id", "end_date"]):
        row = income[(income["ts_code"] == ticker) & (income["end_date"] == end)]
        last = g.sort_values("post_day").iloc[-1]
        assert len(row) == 1
        assert row["归母净利润_元"].iloc[0] == last["net_profit_parent_amt"]
        assert row["ann_date"].iloc[0] == last["post_day"].strftime("%Y%m%d")


@needs_before
def test_income_full_matches_the_akshare_file(old, income):
    """原文件里代码也在新表里的行（去掉新三板等数仓没有的），按键至少 99% 对得上；对上的行里金额差 ≤ 1 元的至少 98%。
    对不上的那部分是更正 / 重述：原文件带更正后的值，数仓是首次公告的值。"""
    o = old("income_full")
    o = o[o["code"].isin(set(income["code"]))]
    m = o.merge(income, on=["code", "end_date"], how="left", suffixes=("_old", ""))
    assert m["归母净利润_元"].notna().mean() >= 0.99
    for col in ("归母净利润_元", "营收_元"):
        x = m.dropna(subset=[col + "_old", col])
        diff = (pd.to_numeric(x[col + "_old"]) - x[col]).abs()
        assert (diff <= 1).mean() >= 0.98, (col, (diff <= 1).mean())
    hit = m[m["ts_code"].notna()]
    assert (hit["ts_code_old"] == hit["ts_code"]).all()


# ---------- performance_express ----------

def test_performance_express_shape(express):
    assert list(express.columns) == EXPRESS_COLS
    assert len(express) >= 20000
    assert not express.duplicated(["股票代码", "报告期"]).any()
    assert express["序号"].tolist() == list(range(1, len(express) + 1))
    assert express["公告日期"].is_monotonic_decreasing
    assert express["公告日期"].str.fullmatch(r"\d{4}-\d{2}-\d{2}").all() and express["报告期"].str.fullmatch(r"\d{8}").all()
    assert express["股票代码"].str.fullmatch(r"\d{6}").all()
    yoy = express["净利润-同比增长"]
    both = express["净利润-净利润"].notna() & express["净利润-去年同期"].notna() & (express["净利润-去年同期"] != 0)
    assert yoy.notna()[both].all() and yoy.isna()[~both].all()


def test_express_growth_is_computed_not_read_from_the_broken_column(express):
    """数仓 fdm_profit_express.net_profit_parent_yoy 存的是上年同期的金额，不是同比，不能直接用。"""
    raw = gff._table(gff.EXPRESS, ["ticker_id", "cutoff_day", "net_profit_parent_yoy"])
    raw["报告期"] = gff._ymd(raw["cutoff_day"])
    m = express.dropna(subset=["净利润-同比增长"]).merge(raw, left_on=["ts" if False else "股票代码", "报告期"],
                                                        right_on=[raw["ticker_id"].str[:6], "报告期"], how="left")
    assert (m["净利润-同比增长"] - m["net_profit_parent_yoy"]).abs().mean() > 1


@needs_before
def test_performance_express_matches_the_akshare_file(old, express):
    """原文件那 12 行逐列对：金额逐元相等，两个同比现算的结果和原文件的差 ≤ 1e-6（这里取了 8 位小数）。"""
    m = old("performance_express").merge(express, on=["股票代码", "公告日期"], how="left", suffixes=("_old", ""))
    assert m["序号"].notna().all()
    for col in ("每股收益", "营业收入-营业收入", "营业收入-去年同期", "净利润-净利润", "净利润-去年同期", "每股净资产", "净资产收益率"):
        x = m.dropna(subset=[col + "_old", col])
        assert len(x) > 0 and ((pd.to_numeric(x[col + "_old"]) - x[col]).abs() <= 0.01).all(), col
    for col in ("营业收入-同比增长", "净利润-同比增长"):
        x = m.dropna(subset=[col + "_old", col])
        assert len(x) >= 10 and ((pd.to_numeric(x[col + "_old"]) - x[col]).abs() <= 1e-6).all(), col


# ---------- 命令行 ----------

def run_cli(*args, env=None):
    e = dict(os.environ, **(env or {}))
    return subprocess.run([sys.executable, "-W", "ignore", str(SCRIPT), *args], capture_output=True, text=True, env=e)


def test_cli_check_writes_nothing():
    targets = [gff.STORE / gff.DATASETS[n][0] / gff.DATASETS[n][1] for n in NAMES]
    before = {str(t): t.stat().st_mtime_ns for t in targets if t.exists()}
    p = run_cli("all", "--check")
    assert p.returncode == 0, p.stderr[-400:]
    assert p.stdout.count("（--check，没写文件）") == len(NAMES) and "OK:" not in p.stdout
    assert {str(t): t.stat().st_mtime_ns for t in targets if t.exists()} == before


def test_cli_out_dir(tmp_path):
    p = run_cli("all", "--out", str(tmp_path))
    assert p.returncode == 0, p.stderr[-400:]
    for n in NAMES:
        assert (tmp_path / f"{n}.csv").exists()
        assert list(pd.read_csv(tmp_path / f"{n}.csv", nrows=0).columns) == list(gff.DATASETS[n][4]().columns)


def test_written_files_have_no_float_noise(tmp_path):
    """相减、相除会带出 -0.10594274751299998 这种噪声，写进文件的数不该带它。"""
    noisy = []
    for n in NAMES:
        gff.run(n, out_dir=tmp_path)
        cells = pd.read_csv(tmp_path / gff.DATASETS[n][1], dtype=str)
        for c in cells.columns:
            hit = cells[c].astype(str).str.fullmatch(r"-?\d+\.\d{9,}|-0\.0")
            noisy += [(n, c, v) for v in cells.loc[hit, c]]
    assert not noisy, noisy[:6]


def test_cli_unknown_dataset():
    assert run_cli("no_such_dataset").returncode != 0


@pytest.mark.parametrize("name,case", [
    ("income_full", "akshare_file_with_neeq_rows_is_replaced"),
    ("income_full", "newer_file_is_kept"),
    ("income_full", "much_shorter_is_kept"),
    ("performance_express", "newer_file_is_kept"),
    ("performance_express", "much_shorter_is_kept"),
])
def test_guard(tmp_path, old, name, case):
    """写 store 时的护栏。原 akshare 版 income_full 有 69,766 行（一大半是新三板），新表 5 万多行：
    比行数时只算新表里也有的代码，所以这一版不会被护栏拦住。"""
    base = old(name)
    data = base
    if case == "newer_file_is_kept":
        key = gff.DATASETS[name][2]
        data = base.copy()
        data[key] = "2099-12-31" if name == "performance_express" else "20991231"
    elif case == "much_shorter_is_kept":
        # 业绩快报的原文件只有 12 行，重复到 36,000 行才够触发护栏（代码都在新表里）
        data = pd.concat([base] * (10 if name == "income_full" else 3000), ignore_index=True)
    target = tmp_path / "store" / "fundamentals" / f"{name}.csv"
    target.parent.mkdir(parents=True)
    data.to_csv(target, index=False)
    before = target.read_bytes()
    p = run_cli(name, env={"FMDATA_STORE": str(tmp_path / "store")})
    if case.startswith("akshare_file"):
        assert p.returncode == 0, p.stderr[-400:]
        assert target.read_bytes() != before and pd.read_csv(target, dtype=str)["end_date"].max() == PERIODS[-1]
    else:
        assert p.returncode != 0 and "不覆盖" in p.stdout + p.stderr and target.read_bytes() == before
