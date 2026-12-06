"""台账 SZ3-102：V7 纯 PIT 因子物化脚本算 2018、2019 年的锚点时会 KeyError。
fdm_balance_core 2020 年以前的分区没有 treasury_share_deduction_amt（库存股扣减金额）这一列，窗口里的分区全都没有时，
read_gfclaw_range 拼出来的表就没有它。修成当空值、照旧记 0——和对 2020 年及以后的锚点里缺列的老分区是同一条规矩
（库里 2018、2019 年的 treasury_buyback_yield 全是 0）。
只用内存里现编的小表，把取数函数换成桩；不联网、不读不写生产的因子文件。
环境变量 V7_SCRIPTS_DIR 指定从哪个目录 import 脚本（缺省生产的 scripts 目录），暂存副本也能测。"""
import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, os.environ.get("V7_SCRIPTS_DIR", str(Path.home() / "fmdata" / "scripts")))
import materialize_v7_pit_factors as m  # noqa: E402

TD, YM = "20180629", 201806
CODES = ["000001.SZ", "000002.SZ"]


def _run(monkeypatch, treasury_values):
    """桩：资产负债表只给 000001.SZ 一行 2018 年一季报（库存股那一列给不给、给什么由 treasury_values 决定，
    None = 整列都没有）；分红表给 000001.SZ 一条每股 0.2 元；别的表回空表。返回四个面板。"""
    def reader(table, cols, *a, **k):
        if table == "fdm_balance_core":
            df = pd.DataFrame({"ticker_id": ["000001.SZ"], "post_day": ["20180428"], "cutoff_day": ["20180331"], "scope_tag": ["合并报表"]})
            if treasury_values is not None:
                df["treasury_share_deduction_amt"] = treasury_values
            return df
        if table == "corp_dividend_event":
            return pd.DataFrame({"ticker_id": ["000001.SZ"], "post_day": ["20180620"], "cash_dividend_per_share_pretax": [0.2]})
        return pd.DataFrame(columns=cols)

    monkeypatch.setattr(m, "read_gfclaw_range", reader)
    items = [{"td": TD, "ym": "2018-06", "ym_int": YM, "period_type": "ME"}]
    univ = {TD: CODES}
    full_mv = {TD: pd.Series([2e10, 3e10], index=CODES)}                 # 万元：200 亿、300 亿
    raw_close = {TD: pd.Series([10.0, 20.0], index=CODES)}
    shrink = {TD: pd.Series([np.nan, np.nan], index=CODES)}
    return m.compute_governance(items, univ, set(CODES), full_mv, raw_close, shrink, {TD: set(CODES)})   # 全是成分股：不分支


def test_no_treasury_column_in_whole_window_is_zero_not_keyerror(monkeypatch):
    tb, dy, net_bb, gov = _run(monkeypatch, None)

    assert tb[TD].tolist()[0] == 0.0 and np.isnan(tb[TD].tolist()[1])      # 没有库存股数据记 0；没有资产负债表的股票是空值
    assert net_bb[TD].tolist()[0] == 0.0 and np.isnan(net_bb[TD].tolist()[1])
    assert gov[TD].notna().all()


def test_treasury_column_all_nan_behaves_the_same(monkeypatch):
    tb, *_ = _run(monkeypatch, [np.nan])

    assert tb[TD].tolist()[0] == 0.0


def test_treasury_column_present_still_computes_yield(monkeypatch):
    tb, dy, *_ = _run(monkeypatch, [5e8])                                 # 上年同期没有数（记 0），所以是全额 / 市值

    assert tb[TD].tolist()[0] == pytest.approx(5e8 / (2e10 * 1e4))
    assert dy[TD].tolist()[0] == pytest.approx(0.02)                      # 0.2 元 / 10 元
