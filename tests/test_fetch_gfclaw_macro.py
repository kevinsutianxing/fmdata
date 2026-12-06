"""fetch_gfclaw_macro.py：从广发 gfclaw 数仓物化的 12 个数据集，要和原 akshare 文件对得上（2026-11-28）。

原文件副本在 AK_BEFORE（默认 ~/config-backups/akshare-replace-batch2-20261128/before/），换源上线后那里是唯一的旧版；
副本不在时对账类测试跳过，结构和命令行测试照跑。每条阈值都来自 11-28 的逐列核对。"""
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SCRIPT = Path(os.environ.get("GFM_SCRIPT", str(Path(__file__).resolve().parents[1] / "store" / "scripts" / "fetch_gfclaw_macro.py")))
BEFORE = Path(os.environ.get("AK_BEFORE", str(Path.home() / "config-backups/akshare-replace-batch2-20261128/before")))

spec = importlib.util.spec_from_file_location("fetch_gfclaw_macro", SCRIPT)
gfm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gfm)

needs_before = pytest.mark.skipif(not (BEFORE / "pmi.csv").exists(), reason="没有原 akshare 文件的副本，跳过对账")
NAMES = ["pmi", "credit", "macro_tsf", "macro_tsf_flow", "macro_ip2", "macro_retail", "macro_fai", "macro_usdcny",
         "cgb_yield_curve", "bond_composite_index", "bond_composite_full_price", "gold_sge"]


def build(name):
    return gfm.DATASETS[name][4]()


def keyed(frame, col):
    return frame[col].astype(str).str.replace(r"\D", "", regex=True)


def joined(name, key, old_filter=None):
    """新表与原表按键合并；两边都加一列 _k（标签里的数字）。"""
    new = build(name).assign(_k=lambda d: keyed(d, key))
    old = pd.read_csv(BEFORE / f"{name}.csv", dtype=str)
    if old_filter is not None:
        old = old[old_filter(old)]
    old = old.assign(_k=keyed(old, key))
    return new.drop_duplicates("_k").merge(old.drop_duplicates("_k"), on="_k", suffixes=("", "_old"))


def nums(m, a, b=None):
    return pd.to_numeric(m[a], errors="coerce"), pd.to_numeric(m[b or a + "_old"], errors="coerce")


def rel(m, a, b=None):
    x, y = nums(m, a, b)
    return ((x - y).abs() / y.abs().where(y.abs() > 1e-12)).dropna()


def absm(m, a, b=None):
    x, y = nums(m, a, b)
    return (x - y).abs().dropna()


# ---------- 月频 ----------

@needs_before
def test_pmi():
    df = build("pmi")
    assert list(df.columns) == ["月份", "制造业-指数", "制造业-同比增长", "非制造业-指数", "非制造业-同比增长"]
    assert df["月份"].str.fullmatch(r"\d{4}年\d{2}月份").all() and df["月份"].is_monotonic_decreasing
    assert len(df) >= 226 * 0.8
    m = joined("pmi", "月份")
    assert len(m) >= 200
    assert absm(m, "制造业-指数").max() < 1e-9 and absm(m, "非制造业-指数").max() < 1e-9
    assert absm(m, "制造业-同比增长").max() < 1e-6 and absm(m, "非制造业-同比增长").max() < 1e-6


@needs_before
def test_credit():
    df = build("credit")
    assert list(df.columns) == ["月份", "当月", "当月-同比增长", "当月-环比增长", "累计", "累计-同比增长"]
    assert df["月份"].is_monotonic_decreasing and len(df) >= 226 * 0.8
    m = joined("credit", "月份")
    assert len(m) >= 200
    assert (rel(m, "当月") <= 0.005).mean() >= 0.99  # 只有 2026年08月份 超差（初值 591 对修订值 552）
    assert (rel(m, "累计") <= 0.005).mean() >= 0.999
    assert rel(m.tail(1), "当月").iloc[0] <= 0.005  # 最后一期逐值相等
    assert set(m.loc[rel(m, "当月") > 0.005, "_k"]) == {"202608"}


@pytest.mark.parametrize("name", ["macro_tsf", "macro_tsf_flow"])
def test_tsf(name):
    df = build(name)
    cols = ["社会融资规模增量", "其中-人民币贷款", "其中-外币贷款", "其中-委托贷款", "其中-信托贷款",
            "其中-未贴现银行承兑汇票", "其中-企业债券", "其中-非金融企业境内股票融资"]
    assert list(df.columns) == ["月份"] + cols
    assert df["月份"].str.fullmatch(r"\d{6}").all() and df["月份"].is_monotonic_increasing and len(df) >= 136
    if not (BEFORE / "macro_tsf.csv").exists():
        return
    # 两个数据集同构，都拿 macro_tsf 的旧文件对账（旧表第 3 列的名字是错的，装的其实是外币贷款）
    old_cols = ["社会融资规模增量", "其中-人民币贷款", "其中-委托贷款外币贷款", "其中-委托贷款", "其中-信托贷款",
                "其中-未贴现银行承兑汇票", "其中-企业债券", "其中-非金融企业境内股票融资"]
    old = pd.read_csv(BEFORE / "macro_tsf.csv", dtype=str)
    old = old.drop(columns=["月份"]).assign(_k=keyed(old, "月份"))
    m = df.assign(_k=keyed(df, "月份")).merge(old.drop_duplicates("_k"), on="_k", suffixes=("", "_old"))
    assert len(m) >= 130
    revised = {("202012", "社会融资规模增量"), ("202012", "其中-企业债券"),  # 央行后来改过数的期
                ("202206", "其中-人民币贷款"), ("202112", "其中-非金融企业境内股票融资"), ("202604", "社会融资规模增量")}
    bad = []
    for c, co in zip(cols, old_cols):
        a, b = pd.to_numeric(m[c], errors="coerce"), pd.to_numeric(m[co + "_old" if co in cols else co], errors="coerce")
        over = (m["_k"] >= "201901") & ((a - b).abs() > 0.005 * b.abs() + 2.0).fillna(False)  # 相对 0.5% 或绝对 2 亿以内
        bad += [(k, c) for k in m.loc[over, "_k"] if (k, c) not in revised]
    assert not bad, bad[:6]
    a, b = nums(m, "其中-人民币贷款")
    assert abs(b[m["_k"] == "202206"].iloc[0] / a[m["_k"] == "202206"].iloc[0] - 2) <= 0.03  # 旧表 2022-06 的人民币贷款是新值的 2.02 倍
    # 2017—2018 年：央行 2019 年把地方政府专项债、ABS 等并入社融并重述了历史，重述后的增量只会更大
    mid = m[(m["_k"] >= "201701") & (m["_k"] <= "201812")]
    a, b = pd.to_numeric(mid["社会融资规模增量"]), pd.to_numeric(mid["社会融资规模增量_old"])
    assert len(mid) == 24 and (a >= b).mean() >= 0.95


@needs_before
def test_ip2():
    df = build("macro_ip2")
    assert list(df.columns) == ["月份", "同比增长", "累计增长", "发布时间"]
    assert df["月份"].is_monotonic_increasing and len(df) >= 207 * 0.8
    assert df["月份"].str[5:7].eq("01").sum() == 0  # 1 月只发 1—2 月合并数，不留单月行
    feb = df[df["月份"].str[5:7] == "02"]
    assert (feb["同比增长"] == feb["累计增长"]).all()
    assert (df["发布时间"] == df["月份"].str[:4] + "-" + df["月份"].str[5:7] + "-01").all()
    m = joined("macro_ip2", "月份")
    assert len(m) >= 200
    rest = m[m["_k"].str[4:6] != "02"]
    assert absm(rest, "同比增长").max() < 1e-9 and absm(rest, "累计增长").max() < 1e-9


@needs_before
def test_retail():
    df = build("macro_retail")
    assert list(df.columns) == ["月份", "当月", "同比增长", "环比增长", "累计", "累计-同比增长"]
    assert df["月份"].is_monotonic_decreasing and len(df) >= 211 * 0.8
    m = joined("macro_retail", "月份")
    assert len(m) >= 190
    assert rel(m, "当月").max() <= 2e-5 and rel(m, "累计").max() <= 2e-5
    assert absm(m, "同比增长").max() <= 0.15 and absm(m, "累计-同比增长").max() <= 0.15
    assert absm(m, "环比增长").max() <= 0.005  # 原表用四舍五入后的当月值算环比，差在千分之几个百分点


@needs_before
def test_fai():
    df = build("macro_fai")
    assert list(df.columns) == ["月份", "当月", "同比增长", "环比增长", "自年初累计", "自年初累计-同比增长"]
    assert df["月份"].is_monotonic_decreasing and len(df) >= 163 * 0.8
    assert df.loc[df["月份"].str[5:7] == "02", "当月"].isna().all()  # 1—2 月合并发布，2 月不拆
    m = joined("macro_fai", "月份")
    assert len(m) >= 160
    assert rel(m, "自年初累计").max() <= 2e-5
    have = m[pd.to_numeric(m["当月_old"], errors="coerce").notna()]
    assert len(have) >= 140 and (rel(have, "当月") <= 0.005).all()
    assert absm(have, "同比增长").max() <= 0.15 and absm(have, "环比增长").max() <= 0.15


# ---------- 日频 ----------

def test_usdcny():
    df = build("macro_usdcny")
    assert list(df.columns) == ["日期", "美元兑离岸人民币"] and len(df) >= 3000
    assert df["日期"].is_unique and df["日期"].is_monotonic_increasing and df["日期"].iloc[0] == "2012-04-30"


@needs_before
def test_cgb_yield_curve():
    df = build("cgb_yield_curve")
    tenors = ["1年", "2年", "3年", "5年", "7年", "10年", "20年", "30年"]
    assert list(df.columns) == ["曲线名称", "日期"] + tenors
    assert set(df["曲线名称"]) == {"中债国债收益率曲线"} and len(df) >= 6000
    assert df["日期"].is_unique and df["日期"].is_monotonic_increasing
    assert pd.to_datetime(df["日期"]).dt.dayofweek.isin([5, 6]).mean() <= 0.03  # 只有调休上班的周末（约 2.7%）
    m = joined("cgb_yield_curve", "日期", lambda o: o["曲线名称"] == "中债国债收益率曲线")
    assert len(m) >= 220
    for t in ["3年", "5年", "7年", "10年", "30年"]:
        assert absm(m, t).max() < 1e-9
    assert absm(m, "1年").max() <= 2e-4  # 只有 2026-09-17 / 18 差 0.0001（两边小数位不同）


@needs_before
@pytest.mark.parametrize("name", ["bond_composite_index", "bond_composite_full_price"])
def test_bond_index_dates_are_fixed(name):
    df = build(name)
    assert list(df.columns) == ["date", "value"] and len(df) >= 6000
    days = pd.to_datetime(df["date"])
    assert df["date"].is_unique and days.is_monotonic_increasing
    assert days.dt.dayofweek.isin([5, 6]).mean() <= 0.03  # 只有调休上班的周末；原文件有 1188 个周日的行
    old = pd.read_csv(BEFORE / f"{name}.csv", parse_dates=["date"]).sort_values("date")
    new = pd.Series(df["value"].astype(float).values, index=days.values)
    pos = new.index.searchsorted(old["date"].values, side="right")  # 每个原日期之后（不含）的第一个新交易日
    has = pos < len(new)
    assert has.sum() >= 6200  # 6227 个原日期能对上新表的下一个交易日
    r = new.iloc[pos[has]].values / old["value"].values[has] - 1
    assert np.abs(r).max() <= 5e-5  # 全价指数最大 0.0015%，是两边小数位的差


@needs_before
def test_gold_sge():
    df = build("gold_sge")
    assert list(df.columns) == ["交易时间", "晚盘价", "早盘价"]
    assert df["交易时间"].is_unique and df["交易时间"].is_monotonic_increasing and len(df) >= 2579
    assert df.iloc[0].tolist() == ["2016-04-19", 257.29, 256.92]  # 上海金基准价 2016-04-19 首发
    assert pd.to_datetime(df["交易时间"]).dt.dayofweek.eq(6).sum() == 0  # 原文件有 502 个周日（周一的值挂到了周日）
    old = pd.read_csv(BEFORE / "gold_sge.csv", parse_dates=["交易时间"]).sort_values("交易时间")
    new = df.set_index(pd.to_datetime(df["交易时间"]))
    pos = new.index.searchsorted(old["交易时间"].values, side="right")  # 原日期之后（不含）的第一个新交易日
    has = pos < len(new)
    assert has.sum() >= 2570
    got = new.iloc[pos[has]]
    assert (np.abs(got["早盘价"].values - old["早盘价"].values[has]) < 1e-9).mean() >= 0.999
    assert (np.abs(got["晚盘价"].values - old["晚盘价"].values[has]) < 1e-9).mean() >= 0.999
    assert np.abs(got["早盘价"].values - old["早盘价"].values[has]).max() <= 0.25  # 早盘价只有 2021 年两天差 0.06 / 0.22 元


# ---------- 命令行 ----------

def run_cli(*args, env=None):
    e = dict(os.environ, **(env or {}))
    return subprocess.run([sys.executable, "-W", "ignore", str(SCRIPT), *args], capture_output=True, text=True, env=e)


def test_cli_check_writes_nothing():
    targets = [gfm.STORE / gfm.DATASETS[n][0] / gfm.DATASETS[n][1] for n in NAMES]
    before = {str(t): t.stat().st_mtime_ns for t in targets if t.exists()}
    p = run_cli("all", "--check")
    assert p.returncode == 0, p.stderr[-400:]
    assert p.stdout.count("（--check，没写文件）") == len(NAMES) and "OK:" not in p.stdout
    assert {str(t): t.stat().st_mtime_ns for t in targets if t.exists()} == before


def test_cli_out_dir(tmp_path):
    p = run_cli("pmi", "--out", str(tmp_path))
    assert p.returncode == 0 and (tmp_path / "pmi.csv").exists()
    assert list(pd.read_csv(tmp_path / "pmi.csv", nrows=0).columns) == list(build("pmi").columns)


def test_written_files_have_no_float_noise(tmp_path):
    """相减、累加会带出 144431.91713000002 这种浮点噪声，写进文件的数不该带它
    （11-28 实测不加这一步时：credit 10 个、macro_fai 206 个、macro_usdcny 1219 个单元格）。"""
    noisy = []
    for n in NAMES:
        gfm.run(n, out_dir=tmp_path)
        cells = pd.read_csv(tmp_path / gfm.DATASETS[n][1], dtype=str)
        for c in cells.columns:
            hit = cells[c].astype(str).str.fullmatch(r"-?\d+\.\d{9,}|-0\.0")
            noisy += [(n, c, v) for v in cells.loc[hit, c]]
    assert not noisy, noisy[:6]


def test_cli_unknown_dataset():
    assert run_cli("no_such_dataset").returncode != 0


@pytest.mark.parametrize("case", ["older_file_is_replaced", "newer_file_is_kept", "much_shorter_is_kept"])
def test_guard(tmp_path, case):
    old = pd.read_csv(BEFORE / "pmi.csv", dtype=str)
    if case == "newer_file_is_kept":
        old.loc[old.index[0], "月份"] = "2099年12月份"
    elif case == "much_shorter_is_kept":
        old = pd.concat([old] * 10, ignore_index=True)
    else:
        old = old.iloc[1:]  # 去掉最新一行，重写后应当补回来
    target = tmp_path / "macro/pmi.csv"
    target.parent.mkdir(parents=True)
    old.to_csv(target, index=False)
    before = target.read_bytes()
    p = run_cli("pmi", env={"FMDATA_STORE": str(tmp_path)})
    if case == "older_file_is_replaced":
        assert p.returncode == 0 and target.read_bytes() != before
        assert pd.read_csv(target, dtype=str)["月份"].iloc[0] == pd.read_csv(BEFORE / "pmi.csv", dtype=str)["月份"].iloc[0]
    else:
        assert p.returncode != 0 and "不覆盖" in p.stdout + p.stderr and target.read_bytes() == before
