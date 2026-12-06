#!/usr/bin/env python3
"""从广发 gfclaw 数仓物化 fmdata 的两个财务数据集（2026-11-28 起替代原来的 akshare 源）。

用法：python3 fetch_gfclaw_financial.py <数据集名|all> [--out 目录] [--check]
  --out    结果写到指定目录而不是 store（测试用）
  --check  只构建、自检、打印摘要，不写文件
只读本地 parquet，不联网；数仓由 /data/gfclaw/scripts/daily_sync.sh（cron 23:10）每夜更新。写盘用 tmp + rename。
写 store 时的护栏：新数据的最后一期比现有文件早，或行数不到现有文件（只算新数据里也有的代码）的 80%，就不覆盖，退出码 1。
写盘前浮点列取 8 位小数：相减、累加带出来的浮点噪声不进文件，数值本身不变。

income_full：最近 8 个季度末的全市场正式财报（归母净利润、营业总收入），读 fdm_income_core 的合并报表。
  文件名、7 个列名和原 akshare 版（东财业绩报表 stock_yjbb_em）一致。和原版的差别：
  - 代码只收 6 位数字的交易所代码。原版年报期 / 半年报期混着新三板公司（约 5700 只）；数仓里另有一批 A 开头的
    非交易所代码（年报期约 1400 家），两边这些都不进这个数据集。
  - ann_date 是这条记录自己的公告日；同一期有更正行时取最晚公告的那行。原版是东财的「最新公告日期」。
  - 数值是首次公告的值。原版带的是更正 / 重述后的值：2026-11-28 对账，44,524 行里 648 行因此不同。
  - 新股上市前的报告期这里没有（数仓从上市后才有）。
performance_express：业绩快报全量（2005 年起），读 fdm_profit_express。
  列名沿用原 akshare 版（东财 stock_yjkb_em），差别：
  - 代码只收 6 位数字的交易所代码（数仓里有一行 T00018，不收）。
  - 原版的「所处行业」「营业收入-季度环比增长」「净利润-季度环比增长」数仓没有，不再提供。
  - 多一列「报告期」：原版只有最新一期、看不出来；这里是全量。
  - 两个同比增长由本期和上年同期的金额现算：数仓的 net_profit_parent_yoy 整列存的是上年同期的金额，不能用。
    上年同期为负时按 (本期 - 上年同期) ÷ |上年同期| 算；上年同期为空或为 0 时留空。
  - 按公告日期倒序，序号从 1 起；研究页取前 4 行，看到的就是最近 4 条。
  - 股票简称取自数仓的证券资料，科创板带 -U / -W 后缀，和东财略有出入。"""
import argparse
import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

GF = Path("/data/gfclaw/local_market_data")
INCOME = GF / "fdm_income_core"
EXPRESS = GF / "fdm_profit_express"
PROFILE = GF / "eq_security_profile/snapshot"
STORE = Path(os.environ.get("FMDATA_STORE", "/data/fmdata/store"))
CONSOLIDATED = "408001000"  # fdm_income_core.scope_tag：合并报表（全表目前只有这一个取值）
QUARTERS = 8                # income_full 取最近几个季度末，和原 akshare 脚本一致
CODE_PATTERN = r"\d{6}\.(SH|SZ|BJ)"  # 交易所代码；数仓里另有 A / T 开头的非交易所代码，两个数据集都不收

# 数据集 → (类别目录, 文件名, 最后一期所在的列, 代码列, 物化函数)
DATASETS = {
    "income_full": ("fundamentals", "income_full.csv", "end_date", "code", None),
    "performance_express": ("fundamentals", "performance_express.csv", "公告日期", "股票代码", None),
}


def _table(path, columns):
    return pq.read_table(str(path), columns=columns).to_pandas()


def _ymd(series):
    return pd.to_datetime(series).dt.strftime("%Y%m%d")


def quarter_ends(today, n=QUARTERS):
    """today 当天或之前的最近 n 个季度末（YYYYMMDD），升序。还没到披露季的季度末也算在内（那一期暂时没有行）。"""
    end = pd.Timestamp(today)
    if not end.is_quarter_end:  # date_range 的 end 会对齐到之后的季度末，所以先退到不晚于 today 的最近一个
        end -= pd.offsets.QuarterEnd()
    days = pd.date_range(end=end, freq=pd.offsets.QuarterEnd(), periods=n)
    return sorted(days.strftime("%Y%m%d"))


def _yoy(cur, prev):
    """同比（%）：(本期 - 上年同期) ÷ |上年同期| × 100；上年同期为空或为 0 时为空。"""
    prev = prev.where(prev != 0)
    return (cur - prev) / prev.abs() * 100


def build_income_full(today=None):
    periods = quarter_ends(today or pd.Timestamp.now())
    t = _table(INCOME, ["ticker_id", "post_day", "cutoff_day", "scope_tag", "total_revenue_amt", "net_profit_parent_amt"])
    t = t[(t["scope_tag"] == CONSOLIDATED) & t["ticker_id"].str.fullmatch(CODE_PATTERN, na=False)]
    t = t.assign(end_date=_ymd(t["cutoff_day"]))
    t = t[t["end_date"].isin(periods) & t["net_profit_parent_amt"].notna()]
    t = t.sort_values("post_day", na_position="first").drop_duplicates(["ticker_id", "end_date"], keep="last")
    frame = pd.DataFrame({
        "code": t["ticker_id"].str[:6],
        "ts_code": t["ticker_id"],
        "ann_date": _ymd(t["post_day"]),
        "end_date": t["end_date"],
        "归母净利润_元": t["net_profit_parent_amt"].astype(float),
        "营收_元": t["total_revenue_amt"].astype(float),
    })
    frame["归母净利润_万元"] = frame["归母净利润_元"] / 10000
    return frame.sort_values(["code", "end_date"]).reset_index(drop=True)


def build_performance_express():
    t = _table(EXPRESS, ["ticker_id", "post_day", "cutoff_day", "reported_eps", "total_revenue_amt",
                         "prior_year_total_revenue_amt", "net_profit_parent_amt", "prior_year_net_profit_parent_amt",
                         "bps", "weighted_roe"])
    t = t[t["ticker_id"].str.fullmatch(CODE_PATTERN, na=False)]
    t = t.merge(_table(PROFILE, ["ticker_id", "short_label"]), on="ticker_id", how="left")
    rev, rev0 = t["total_revenue_amt"].astype(float), t["prior_year_total_revenue_amt"].astype(float)
    np_, np0 = t["net_profit_parent_amt"].astype(float), t["prior_year_net_profit_parent_amt"].astype(float)
    frame = pd.DataFrame({
        "股票代码": t["ticker_id"].str[:6],
        "股票简称": t["short_label"],
        "报告期": _ymd(t["cutoff_day"]),
        "每股收益": t["reported_eps"],
        "营业收入-营业收入": rev,
        "营业收入-去年同期": rev0,
        "营业收入-同比增长": _yoy(rev, rev0),
        "净利润-净利润": np_,
        "净利润-去年同期": np0,
        "净利润-同比增长": _yoy(np_, np0),
        "每股净资产": t["bps"],
        "净资产收益率": t["weighted_roe"],
        "公告日期": _ymd(t["post_day"]).str.replace(r"(\d{4})(\d{2})(\d{2})", r"\1-\2-\3", regex=True),
    })
    frame = frame.sort_values(["公告日期", "股票代码"], ascending=[False, True], na_position="last").reset_index(drop=True)
    frame.insert(0, "序号", range(1, len(frame) + 1))
    return frame


DATASETS["income_full"] = DATASETS["income_full"][:4] + (build_income_full,)
DATASETS["performance_express"] = DATASETS["performance_express"][:4] + (build_performance_express,)


def run(name, out_dir=None, check=False):
    cat, fname, key_col, code_col, builder = DATASETS[name]
    frame = builder()
    if frame.empty or key_col not in frame.columns:
        sys.exit("%s：物化结果为空或缺日期列 %s" % (name, key_col))
    if frame.duplicated([code_col, "报告期" if name == "performance_express" else "end_date"]).any():
        sys.exit("%s：同一只、同一报告期出现了多行" % name)
    target = (Path(out_dir) if out_dir else STORE / cat) / fname
    if out_dir is None and target.exists():  # 护栏：只在写 store 时生效
        old = pd.read_csv(target, dtype=str)
        old_key, new_key = old[key_col].max(), frame[key_col].max()
        if new_key < old_key:
            sys.exit("%s：新数据最后一期 %s 早于现有文件 %s，不覆盖" % (name, new_key, old_key))
        old_same = old[old[code_col].isin(set(frame[code_col]))]
        if len(frame) < len(old_same) * 0.8:
            sys.exit("%s：新数据 %d 行不到现有文件同代码 %d 行的 80%%，不覆盖" % (name, len(frame), len(old_same)))
    key = frame[key_col].astype(str)
    summary = "%s: %d 行，%d 列，%s → %s" % (name, len(frame), len(frame.columns), key.min(), key.max())
    if check:
        print(summary + "（--check，没写文件）")
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(".%s.%d.tmp" % (target.name, os.getpid()))
    floats = frame.select_dtypes(include="float")
    # 相减、相除会带出浮点噪声（-0.10594274751299998），取 8 位小数去掉，数值本身不变。
    # 用 Python 的 round 而不是 Series.round：后者是先乘 1e8 再除回去，大金额反而带出噪声（12238490171.34 → 12238490171.340002）。
    frame[floats.columns] = floats.map(lambda v: round(v, 8))
    frame.to_csv(tmp, index=False)
    os.replace(tmp, target)
    print("OK: %s -> %s (%d rows) | %s" % (name, target, len(frame), summary))


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="从广发 gfclaw 数仓物化 fmdata 财务数据集（替代 akshare）")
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
