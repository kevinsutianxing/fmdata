#!/usr/bin/env python3
"""从广发 gfclaw 数仓物化 fmdata 的宏观 / 利率 / 债市 / 黄金数据集（2026-11-28 起替代原来的 akshare 源）。

用法：python3 fetch_gfclaw_macro.py <数据集名|all> [--out 目录] [--check]
  --out    结果写到指定目录而不是 store（测试用）
  --check  只构建、自检、打印摘要，不写文件
只读本地 parquet，不联网；数仓由 /data/gfclaw/scripts/daily_sync.sh（cron 23:10）每夜更新。写盘用 tmp + rename。
写 store 时的护栏：新数据的最后一期比现有文件早，或行数不到现有文件的 80%，就不覆盖，退出码 1。
写盘前浮点列取 8 位小数：相减、累加带出来的浮点噪声（144431.91713000002）不进文件，数值本身不变。
数据集名、文件名、列名与原 akshare 版保持一致（个别例外写在各自的注释里）。"""
import argparse
import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

GF = Path("/data/gfclaw/local_market_data")
MACRO = GF / "macro_data/snapshot/part-current.parquet"
GOLD = GF / "commodity_gold_spot_quote_daily"
STORE = Path(os.environ.get("FMDATA_STORE", "/data/fmdata/store"))

_MACRO = None


def _macro():
    global _MACRO
    if _MACRO is None:
        t = pq.ParquetFile(MACRO).read(columns=["dt", "wind_code", "value"]).to_pandas()
        _MACRO = t.assign(dt=pd.to_datetime(t["dt"]))
    return _MACRO


def series(code):
    """macro_data 里一个 Wind 指标：按日期升序的 float 序列（同日多条取最后一条）。"""
    t = _macro()
    x = t[t["wind_code"] == code].sort_values("dt").drop_duplicates("dt", keep="last")
    if x.empty:
        sys.exit("macro_data 里没有 Wind 代码 %s，gfclaw 数仓是否同步完整？" % code)
    return pd.Series(x["value"].astype(float).values, index=pd.DatetimeIndex(x["dt"]))


def monthly(code):
    """月频指标：索引换成「年-月」。"""
    s = series(code).to_period("M")
    return s[~s.index.duplicated(keep="last")]


def complete(frame):
    """把月频表补成连续的月份（缺的月份留空），后面按位置做同比 / 环比才对得齐。"""
    idx = pd.period_range(frame.index.min(), frame.index.max(), freq="M")
    return frame.reindex(idx)


def ym_cn(p):
    return "%04d年%02d月份" % (p.year, p.month)


def ym_num(p):
    return "%04d%02d" % (p.year, p.month)


def labeled(frame, fmt, ascending):
    """月频表 → 第一列「月份」。fmt: ym_cn / ym_num。"""
    out = pd.DataFrame({"月份": [fmt(p) for p in frame.index]})
    for c in frame.columns:
        out[c] = frame[c].astype(float).values
    return out if ascending else out.iloc[::-1].reset_index(drop=True)


# ---- 月频宏观（东财口径的原表，全部由 Wind 指标重建；派生列与原表同一算法） ----

def build_pmi():
    f = complete(pd.DataFrame({"制造业-指数": monthly("M0017126"),
                               "非制造业-指数": monthly("M0048236")}).dropna())
    f["制造业-同比增长"] = (f["制造业-指数"].pct_change(12) * 100).round(8)
    f["非制造业-同比增长"] = (f["非制造业-指数"].pct_change(12) * 100).round(8)
    cols = ["制造业-指数", "制造业-同比增长", "非制造业-指数", "非制造业-同比增长"]  # 与原表列序一致
    return labeled(f[cols].dropna(), ym_cn, ascending=False)


def build_credit():
    # 原表的「当月」是社融口径的新增人民币贷款（M5206731），不是金融机构口径（M0009973）——对账定过的
    f = complete(pd.DataFrame({"当月": monthly("M5206731").dropna()}))
    f["当月-同比增长"] = (f["当月"].pct_change(12) * 100).round(8)
    f["当月-环比增长"] = (f["当月"].pct_change(1) * 100).round(8)
    f["累计"] = f["当月"].groupby(f.index.year).cumsum()
    f["累计-同比增长"] = (f["累计"].pct_change(12) * 100).round(8)
    return labeled(f.dropna(subset=["当月"]), ym_cn, ascending=False)


TSF_COLS = [("社会融资规模增量", "M5206730"), ("其中-人民币贷款", "M5206731"), ("其中-外币贷款", "M5206732"),
            ("其中-委托贷款", "M5206733"), ("其中-信托贷款", "M5206734"),
            ("其中-未贴现银行承兑汇票", "M5206735"), ("其中-企业债券", "M5206736"),
            ("其中-非金融企业境内股票融资", "M5206737")]


def build_tsf():
    # 原表第 3 列叫「其中-委托贷款外币贷款」，装的其实是外币贷款（对账逐值全等），这里改成正确的列名
    f = pd.DataFrame({c: monthly(k) for c, k in TSF_COLS}).dropna(how="all")
    return labeled(f, ym_num, ascending=True)


def build_ip2():
    # 国家统计局 1—2 月只发合并数。Wind 的当月同比在 1 月、2 月各给一个拆分值（原表没有），这里照原表：
    # 1 月留空，2 月取累计同比（就是 1—2 月合并同比）；3—12 月两源逐值相等
    f = complete(pd.DataFrame({"同比增长": monthly("M0000545"),
                               "累计增长": monthly("M0000011")}).dropna())
    yoy = f["同比增长"].astype(float).copy()
    yoy[f.index.month == 1] = float("nan")
    yoy[f.index.month == 2] = f.loc[f.index.month == 2, "累计增长"].astype(float)
    f["同比增长"] = yoy
    f = f.dropna(subset=["同比增长", "累计增长"])
    out = labeled(f, ym_cn, ascending=True)
    out["发布时间"] = ["%04d-%02d-01" % (p.year, p.month) for p in f.index]  # 原表填的是当月 1 号
    return out


def build_retail():
    f = complete(pd.DataFrame({"当月": monthly("M0001427"), "同比增长": monthly("M0001428"),
                               "累计": monthly("M0001439"), "累计-同比增长": monthly("M0001440")}))
    f["环比增长"] = (f["当月"].pct_change(1) * 100).round(8)  # 原表是未季调环比 = 当月 / 上月 - 1
    cols = ["当月", "同比增长", "环比增长", "累计", "累计-同比增长"]
    return labeled(f[cols].dropna(subset=["当月"]), ym_cn, ascending=False)


def build_fai():
    f = complete(pd.DataFrame({"自年初累计": monthly("M0000272"),
                               "自年初累计-同比增长": monthly("M0000273")}))  # 第二列是新加的
    cur, prev = [], {}
    for p, x in f["自年初累计"].items():
        if p.month == 2:
            cur.append(float("nan"))  # 1—2 月合并发布，原表 2 月也不拆当月值
        elif p.month == 1:
            cur.append(x)
        else:
            q = prev.get(p - 1)
            cur.append(x - q if q is not None and pd.notna(q) else float("nan"))
        prev[p] = x
    f["当月"] = cur
    f["同比增长"] = (f["当月"].pct_change(12) * 100).round(8)
    f["环比增长"] = (f["当月"].pct_change(1) * 100).round(8)
    cols = ["当月", "同比增长", "环比增长", "自年初累计", "自年初累计-同比增长"]
    return labeled(f[cols].dropna(subset=["自年初累计"]), ym_cn, ascending=False)


# 没有换的：macro_trade_customs（海关进出口）。月度金额两源逐值相等，但同比列在 2021—2022 年
# 最多差 2.7 个百分点、进口同比有 88 个月超 0.15 个百分点，没查清哪边对，所以这个数据集留在 akshare（按需）。


def build_usdcny():
    f = series("M0290205").dropna()
    return pd.DataFrame({"日期": f.index.strftime("%Y-%m-%d"), "美元兑离岸人民币": f.values})


# ---- 日频：利率、债市、黄金 ----

TENORS = [("1年", "S0059744"), ("2年", "S0059745"), ("3年", "S0059746"), ("5年", "S0059747"),
          ("7年", "S0059748"), ("10年", "S0059749"), ("20年", "M1000168"), ("30年", "M1000169")]


def build_cgb_yield_curve():
    # 原表（akshare）一天三条曲线、带 3月 / 6月 期限、只有 2026 年；数仓只有国债曲线、没有 3月 / 6月，补了 2年 / 20年
    f = pd.DataFrame({t: series(k) for t, k in TENORS}).sort_index()
    out = pd.DataFrame({"曲线名称": "中债国债收益率曲线", "日期": f.index.strftime("%Y-%m-%d")})
    for t, _ in TENORS:
        out[t] = f[t].astype(float).values
    return out.dropna(how="all", subset=[t for t, _ in TENORS])


def build_bond(code):
    # 原 akshare 版的日期错前一个交易日（文件里有 1188 个周日的行，周五的值挂在周四、周一的值挂在周日）；
    # 数仓的日期就是中债估值日，只落在工作日。原文件 D 日的值 = 这里的下一个交易日。
    def _build():
        f = series(code).dropna()
        return pd.DataFrame({"date": f.index.strftime("%Y-%m-%d"), "value": f.values})
    return _build


def build_gold_sge():
    # 上海金基准价 SHAU，日期就是交易日。原 akshare 版的日期错前一个交易日（原文件 D 日的早 / 晚盘价 =
    # 数仓 D 的下一个交易日那一行；原文件第一行写 2016-04-18，而上海金基准价 2016-04-19 才首发，且有 502 个周日）。
    # 数仓表是全部上金所合约（Au9999、Au(T+D) 等 39 个），这里只取 SHAU.SGE
    t = pq.read_table(str(GOLD), filters=[("ticker_id", "=", "SHAU.SGE")]).to_pandas()
    t = t.sort_values("mark_day").drop_duplicates("mark_day", keep="last")
    if t.empty:
        sys.exit("gfclaw 黄金表里没有 SHAU.SGE")
    return pd.DataFrame({"交易时间": pd.to_datetime(t["mark_day"]).dt.strftime("%Y-%m-%d"),
                         "晚盘价": t["day_last_px"].astype(float).values,
                         "早盘价": t["day_first_px"].astype(float).values})


# 数据集名 → (类别目录, 文件名, 日期列, 频率 M/D, 构建函数)
DATASETS = {
    "pmi": ("macro", "pmi.csv", "月份", "M", build_pmi),
    "credit": ("macro", "credit.csv", "月份", "M", build_credit),
    "macro_tsf": ("macro", "macro_tsf.csv", "月份", "M", build_tsf),
    "macro_tsf_flow": ("macro", "macro_tsf_flow.csv", "月份", "M", build_tsf),
    "macro_ip2": ("macro", "macro_ip2.csv", "月份", "M", build_ip2),
    "macro_retail": ("macro", "macro_retail.csv", "月份", "M", build_retail),
    "macro_fai": ("macro", "macro_fai.csv", "月份", "M", build_fai),
    "macro_usdcny": ("macro", "macro_usdcny.csv", "日期", "D", build_usdcny),
    "cgb_yield_curve": ("macro", "cgb_yield_curve.csv", "日期", "D", build_cgb_yield_curve),
    "bond_composite_index": ("market", "bond_composite_index.csv", "date", "D", build_bond("M0051552")),
    "bond_composite_full_price": ("market", "bond_composite_full_price.csv", "date", "D", build_bond("M0265799")),
    "gold_sge": ("market", "gold_sge.csv", "交易时间", "D", build_gold_sge),
}


def last_key(frame, key_col, freq):
    """最后一期的可比键：月频 'YYYYMM'，日频 'YYYYMMDD'（原表的「2026年10月份」取数字部分也一样）。"""
    digits = frame[key_col].astype(str).str.replace(r"\D", "", regex=True)
    return digits.str[:6 if freq == "M" else 8].max()


def run(name, out_dir=None, check=False):
    cat, fname, key_col, freq, builder = DATASETS[name]
    frame = builder()
    if frame.empty or key_col not in frame.columns:
        sys.exit("%s：物化结果为空或缺日期列 %s" % (name, key_col))
    if frame[key_col].astype(str).duplicated().any():
        sys.exit("%s：日期列有重复" % name)
    target = (Path(out_dir) if out_dir else STORE / cat) / fname
    if out_dir is None and target.exists():  # 护栏：只在写 store 时生效
        old = pd.read_csv(target, dtype=str)
        old_key, new_key = last_key(old, key_col, freq), last_key(frame, key_col, freq)
        if new_key < old_key:
            sys.exit("%s：新数据最后一期 %s 早于现有文件 %s，不覆盖" % (name, new_key, old_key))
        if len(frame) < len(old) * 0.8:
            sys.exit("%s：新数据 %d 行不到现有文件 %d 行的 80%%，不覆盖" % (name, len(frame), len(old)))
    first, last = frame[key_col].astype(str).iloc[0], frame[key_col].astype(str).iloc[-1]
    summary = "%s: %d 行，%d 列，%s → %s" % (name, len(frame), len(frame.columns), first, last)
    if check:
        print(summary + "（--check，没写文件）")
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(".%s.%d.tmp" % (target.name, os.getpid()))
    floats = frame.select_dtypes(include="float")
    frame[floats.columns] = floats.round(8)  # 相减、累加会带出浮点噪声（144431.91713000002）；取 8 位小数去掉，数值不变
    frame.to_csv(tmp, index=False)
    os.replace(tmp, target)
    print("OK: %s -> %s (%d rows) | %s" % (name, target, len(frame), summary))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="从广发 gfclaw 数仓物化 fmdata 数据集（替代 akshare）")
    ap.add_argument("dataset", help="数据集名，或 all")
    ap.add_argument("--out", help="结果写到这个目录（测试用），不写 store")
    ap.add_argument("--check", action="store_true", help="只构建和自检，不写文件")
    a = ap.parse_args()
    names = list(DATASETS) if a.dataset == "all" else [a.dataset]
    for n in names:
        if n not in DATASETS:
            sys.exit("不认识的数据集：%s（可选：%s）" % (n, " ".join(DATASETS)))
    for n in names:
        run(n, a.out, a.check)
