"""store/scripts/refresh_consensus.py 里「东财预测表 → analyst_consensus 的列」的两个纯函数。

这个脚本一 import 就会去调 akshare，所以测试不 import 它，只把这两个函数的源码取出来执行。
2026-11-28 补的：年度跟着东财列名走，不再写死成 2025—2028；东财给同一只股票的第二行去掉。"""
import ast
import os
import re

import pandas as pd
import pytest

SCRIPT = os.environ.get("RC_SCRIPT", "/home/ubuntu/fmdata/store/scripts/refresh_consensus.py")
COLUMNS_21 = ["SECUCODE", "SECURITY_CODE", "SECURITY_NAME_ABBR", "RATING_ORG_NUM", "RATING_BUY_NUM", "RATING_ADD_NUM",
              "RATING_NEUTRAL_NUM", "RATING_REDUCE_NUM", "RATING_SALE_NUM",
              "YEAR1", "YEAR_MARK1", "EPS1", "YEAR2", "YEAR_MARK2", "EPS2", "YEAR3", "YEAR_MARK3", "EPS3",
              "YEAR4", "YEAR_MARK4", "EPS4"]


def _load():
    tree = ast.parse(open(SCRIPT, encoding="utf-8").read())
    namespace = {"pd": pd, "re": re}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in ("forecast_years", "map_profit_forecast"):
            exec(compile(ast.Module(body=[node], type_ignores=[]), SCRIPT, "exec"), namespace)
    return namespace["forecast_years"], namespace["map_profit_forecast"]


def _em_frame(years, n=3):
    """假一份东财返回：映射用到的列 + 一个映射用不到的列，后面几列是「<年>预测每股收益」。"""
    data = {"代码": ["%06d" % (600000 + i) for i in range(n)], "名称": ["股票%d" % i for i in range(n)], "研报数": list(range(n)),
            "用不到的列": ["a", "b", "c", "d", "e", "f"][:n]}
    for k in ("买入", "增持", "中性", "减持", "卖出"):
        data["机构投资评级(近六个月)-%s" % k] = [1] * n
    for j, y in enumerate(years):
        data["%d预测每股收益" % y] = [1.5 + j + i for i in range(n)]
    return pd.DataFrame(data)


def test_years_come_from_the_column_names_and_are_sorted():
    forecast_years, _ = _load()
    assert forecast_years(["代码", "2026预测每股收益", "名称", "2029预测每股收益", "2027预测每股收益", "2028预测每股收益"]) == [2026, 2027, 2028, 2029]
    assert forecast_years(["代码", "2025预测每股收益", "2026预测每股收益", "2027预测每股收益", "2028预测每股收益", "2029预测每股收益"]) == [2025, 2026, 2027, 2028]  # 多了只取前四个
    assert forecast_years(["代码", "名称"]) == []


def test_the_2026_layout_gives_the_same_21_columns_as_before_and_marks_last_year_as_actual():
    _, map_profit_forecast = _load()
    out = map_profit_forecast(_em_frame([2025, 2026, 2027, 2028]), 2026)
    assert list(out.columns) == COLUMNS_21
    assert out[["YEAR1", "YEAR2", "YEAR3", "YEAR4"]].iloc[0].tolist() == [2025, 2026, 2027, 2028]
    assert out[["YEAR_MARK1", "YEAR_MARK2", "YEAR_MARK3", "YEAR_MARK4"]].iloc[0].tolist() == ["A", "E", "E", "E"]
    assert out["EPS1"].tolist() == [1.5, 2.5, 3.5] and out["EPS4"].tolist() == [4.5, 5.5, 6.5]
    assert out["SECUCODE"].tolist() == ["600000.SH", "600001.SH", "600002.SH"] and out["RATING_BUY_NUM"].tolist() == [1, 1, 1]


def test_next_year_the_first_column_is_still_marked_actual_without_anyone_editing_the_script():
    _, map_profit_forecast = _load()
    out = map_profit_forecast(_em_frame([2026, 2027, 2028, 2029]), 2027)
    assert out[["YEAR1", "YEAR4"]].iloc[0].tolist() == [2026, 2029]
    assert out["YEAR_MARK1"].iloc[0] == "A" and out["EPS2"].iloc[0] == 2.5  # 2027 那一列


def test_zero_padded_shenzhen_suffix():
    _, map_profit_forecast = _load()
    frame = _em_frame([2025, 2026, 2027, 2028], n=2)
    frame["代码"] = ["1", "300750"]
    out = map_profit_forecast(frame, 2026)
    assert out["SECUCODE"].tolist() == ["000001.SZ", "300750.SZ"]


def test_the_second_row_eastmoney_returns_for_the_same_stock_is_dropped():
    """实情（2026-11-28 实测）：东财给一部分股票返回两行，映射用到的列逐个相同、没用到的列不同——所以按映射后的 21 列去重。"""
    _, map_profit_forecast = _load()
    frame = _em_frame([2025, 2026, 2027, 2028], n=4)
    again = frame.iloc[[1, 1, 3]].copy()
    again["用不到的列"] = ["x", "y", "z"]
    out = map_profit_forecast(pd.concat([frame, again], ignore_index=True), 2026)
    assert len(out) == 4 and out["SECURITY_CODE"].is_unique
    assert out["EPS2"].tolist() == [2.5, 3.5, 4.5, 5.5]


def test_two_rows_of_one_stock_that_differ_in_the_mapped_columns_are_both_kept():
    """去重只去掉映射后完全相同的行；数值不一样的两行照旧都留着（和改之前一样，不替东财挑）。"""
    _, map_profit_forecast = _load()
    frame = _em_frame([2025, 2026, 2027, 2028], n=2)
    other = frame.iloc[[0]].copy()
    other["研报数"] = [9]
    out = map_profit_forecast(pd.concat([frame, other], ignore_index=True), 2026)
    assert len(out) == 3


def test_fewer_than_four_year_columns_is_an_error_so_the_old_files_stay_untouched():
    _, map_profit_forecast = _load()
    with pytest.raises(ValueError, match="不足 4 个"):
        map_profit_forecast(_em_frame([2026, 2027, 2028]), 2026)

def test_exchange_and_leading_zeros():
    _, mapper = _load()
    frame = _em_frame([2025,2026,2027,2028], 6)
    frame["代码"] = [1, "300750", "600519", "920268", "830799", "430047"]
    out = mapper(frame, 2026)
    assert out.SECUCODE.tolist() == ["000001.SZ","300750.SZ","600519.SH","920268.BJ","830799.BJ","430047.BJ"]
    assert out.SECURITY_CODE.iloc[0] == "000001"
