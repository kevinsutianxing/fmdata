"""台账 SZ3-104：带截面标准化的两条因子（sue_ded_np、shareholder_yield_gov）要按研究线的口径做——
指数成分股（中证 1800）自己成一个截面做标准化，截面里其余股票用全截面的标准化值。
2026-12-06 上午把截面股票池从 1,800 只成分股扩成全 A（SZ3-099）时，这两条被连带改成了「全 A 里标准化」，
和研究线验证过的不是同一个因子（中证 300 里月度 IC 0.0235 → 0.0142）。
只用内存里现编的小表，取数函数换成桩；不联网、不读写生产的因子文件。
环境变量 V7_SCRIPTS_DIR 指定从哪个目录 import 脚本（缺省生产的 scripts 目录），暂存副本也能测。"""
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, os.environ.get("V7_SCRIPTS_DIR", str(Path.home() / "fmdata" / "scripts")))
import materialize_v7_pit_factors as m  # noqa: E402

TD, YM = "20250829", 202508
CODES = [f"{i:06d}.SZ" for i in range(1, 9)]          # 8 只：前 6 只是中证 1800 成分股，后 2 只不是
MEMBERS = set(CODES[:6])
MEMBER = np.array([c in MEMBERS for c in CODES])


def test_members_are_standardized_within_members_and_the_rest_within_everyone():
    rng = np.random.default_rng(7)
    x = np.concatenate([rng.normal(0.0, 0.01, 6), np.array([0.9, -0.9])])     # 成分股波动小，池外两只在两头
    out = m.zscore_scoped(x, MEMBER)

    assert np.allclose(out[MEMBER], m.zscore_vec(x[MEMBER]))
    assert np.allclose(out[~MEMBER], m.zscore_vec(x)[~MEMBER])
    assert not np.allclose(out[MEMBER], m.zscore_vec(x)[MEMBER])              # 同一个原值，在全 A 里标准化会被池外两只压扁


def test_scoped_equals_plain_when_everyone_or_no_one_is_a_member():
    x = np.random.default_rng(11).normal(0.0, 1.0, 8)

    assert np.allclose(m.zscore_scoped(x, np.ones(8, bool)), m.zscore_vec(x))
    assert np.allclose(m.zscore_scoped(x, np.zeros(8, bool)), m.zscore_vec(x))


def _governance(monkeypatch):
    """桩：资产负债表每只股票两份年报、分红表每只股票两条，只有前 7 只有数；算出四个面板。"""
    def reader(table, cols, *a, **k):
        if table == "fdm_balance_core":
            rows = [(c, "20240429", "20231231", 1e8 * (i + 1)) for i, c in enumerate(CODES[:7])]
            rows += [(c, "20250428", "20241231", 1e8 * (2 * i + 2)) for i, c in enumerate(CODES[:7])]
            return pd.DataFrame(rows, columns=["ticker_id", "post_day", "cutoff_day", "treasury_share_deduction_amt"])
        if table == "corp_dividend_event":
            rows = [(c, "20240615", 0.05 * ((i % 3) + 1)) for i, c in enumerate(CODES[:7])]
            rows += [(c, "20250613", 0.10 * ((i % 3) + 1)) for i, c in enumerate(CODES[:7])]
            return pd.DataFrame(rows, columns=["ticker_id", "post_day", "cash_dividend_per_share_pretax"])
        return pd.DataFrame(columns=cols)

    monkeypatch.setattr(m, "read_gfclaw_range", reader)
    items = [{"td": TD, "ym": "2025-08", "ym_int": YM, "period_type": "ME"}]
    full_mv = {TD: pd.Series([2e10, 3e10, 5e10, 8e10, 1.2e11, 2e11, 4e10, 9e10], index=CODES)}   # 万元
    raw_close = {TD: pd.Series([10.0, 20.0, 15.0, 8.0, 12.0, 30.0, 25.0, 5.0], index=CODES)}
    shrink = {TD: pd.Series(np.nan, index=CODES)}
    return m.compute_governance(items, {TD: CODES}, set(CODES), full_mv, raw_close, shrink, {TD: MEMBERS})


def test_governance_composite_uses_the_research_line_scope(monkeypatch):
    tb, dy, net_bb, gov = _governance(monkeypatch)
    nb = net_bb[TD].to_numpy(dtype=float)
    dyv = dy[TD].to_numpy(dtype=float)
    got = gov[TD].to_numpy(dtype=float)
    within = 0.65 * m.zscore_vec(nb[MEMBER]) + 0.35 * m.zscore_vec(dyv[MEMBER])
    everyone = 0.65 * m.zscore_vec(nb) + 0.35 * m.zscore_vec(dyv)

    assert np.allclose(got[MEMBER], within)                                  # 成分股：在成分股里标准化
    assert np.allclose(got[~MEMBER], everyone[~MEMBER])                      # 其余：在全截面里标准化
    assert not np.allclose(got[MEMBER], everyone[MEMBER])


def _ind_rows(code: str, growth: float) -> list[tuple]:
    """一只股票 2023 年一季报到 2025 年中报共 10 份合并报表的累计扣非净利润（元），每年比上一年多 growth。"""
    rows = []
    for yy in (2023, 2024, 2025):
        for mmdd, share in (("0331", 0.2), ("0630", 0.5), ("0930", 0.8), ("1231", 1.0)):
            cum = 1e8 * (1 + growth) ** (yy - 2023) * share
            post = (pd.Timestamp(f"{yy}{mmdd}") + pd.Timedelta(days=28)).strftime("%Y%m%d")
            rows.append((code, post, f"{yy}{mmdd}", "合并报表", cum))
    return rows


def test_sue_is_standardized_with_the_same_member_mask(monkeypatch):
    """成分股里的 4 只、池外 1 只走主式（要 10 份季报），另外 3 只走快报回退；看标准化时用的截面掩码对不对。"""
    growth = {CODES[0]: 0.10, CODES[1]: 0.20, CODES[2]: -0.05, CODES[3]: 0.30, CODES[6]: 0.50}
    express = {CODES[4]: 40.0, CODES[5]: -30.0, CODES[7]: 60.0}

    def reader(table, cols, *a, **k):
        if table == "fdm_indicator_core":
            rows = [r for c, g in growth.items() for r in _ind_rows(c, g)]
            return pd.DataFrame(rows, columns=["ticker_id", "post_day", "cday_placeholder", "scope_tag", "net_profit_ded_nr_amt"]) \
                .rename(columns={"cday_placeholder": "cutoff_day"})
        if table == "fdm_profit_express":
            return pd.DataFrame(
                [(c, "20250720", "20250630", y, np.nan, np.nan) for c, y in express.items()],
                columns=["ticker_id", "post_day", "cutoff_day", "net_profit_ded_yoy", "net_profit_parent_amt",
                         "prior_year_net_profit_parent_amt"],
            )
        return pd.DataFrame(columns=cols)

    monkeypatch.setattr(m, "read_gfclaw_range", reader)
    seen = []
    real = m.zscore_scoped

    def spy(x, in_scope):
        seen.append((np.array(x, dtype=float), np.array(in_scope, dtype=bool)))
        return real(x, in_scope)

    monkeypatch.setattr(m, "zscore_scoped", spy)
    items = [{"td": TD, "ym": "2025-08", "ym_int": YM, "period_type": "ME"}]
    sue, _aog = m.compute_sue_and_aog_event(items, {TD: CODES}, set(CODES), pd.DataFrame(), {TD: MEMBERS})

    assert len(seen) == 2                                                   # 主式一次、回退一次
    prim, fb, scope = seen[0][0], seen[1][0], seen[0][1]
    assert np.array_equal(scope, MEMBER)
    assert np.isfinite(prim[list(CODES).index(CODES[0])]) and np.isfinite(fb[list(CODES).index(CODES[4])])
    got = sue[TD].to_numpy(dtype=float)
    expected = np.where(np.isfinite(prim), real(prim, scope), np.where(np.isfinite(fb), real(fb, scope), np.nan))
    everyone = np.where(np.isfinite(prim), m.zscore_vec(prim), np.where(np.isfinite(fb), m.zscore_vec(fb), np.nan))
    assert np.allclose(got, expected, equal_nan=True)
    assert not np.allclose(got[MEMBER], everyone[MEMBER])


def test_sue_data_windows_follow_the_research_line_from_2020_12(monkeypatch):
    """2020-12 及以后的锚点：指标表从 2017-01、快报和预告从 2020-01 起，和研究线原稿一样（不能收窄成「锚点往前 460 天」：
    表里有带远期截止日的预告，窄窗口读不到）；更早的锚点照旧（所在年往前 4 年 / 往前 460 天）。只看取数时传进去的起始月份。"""
    seen = []

    def reader(table, cols, start_ym, end_ym, *a, **k):
        seen.append((table, start_ym))
        return pd.DataFrame(columns=cols)

    monkeypatch.setattr(m, "read_gfclaw_range", reader)
    empty = {TD: pd.Series(np.nan, index=CODES)}
    shrink = {TD: pd.Series(np.nan, index=CODES)}
    m.compute_sue_and_aog_event([{"td": TD, "ym": "2025-08", "ym_int": YM, "period_type": "ME"}], {TD: CODES}, set(CODES), pd.DataFrame(), {TD: MEMBERS})
    assert [(t, s) for t, s in seen if t in ("fdm_indicator_core", "fdm_profit_express")] == [("fdm_indicator_core", "2017-01"), ("fdm_profit_express", "2020-01")]
    seen.clear()
    m.compute_sue_and_aog_event([{"td": "20190315", "ym": "2019-03", "ym_int": 201903, "period_type": "ME"}], {"20190315": CODES}, set(CODES), pd.DataFrame(), {"20190315": MEMBERS})
    assert [(t, s) for t, s in seen if t in ("fdm_indicator_core", "fdm_profit_express")] == [("fdm_indicator_core", "2015-01"), ("fdm_profit_express", "2017-12")]
