#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把广发数仓 gfclaw macro_data 快照里的美元指数物化为 fmdata 的 dxy_index CSV。

只读本地 parquet，不发网络请求、不 import fmdata；
五条校验任一不过就退出码 1 且不写文件（也不留临时文件）。
"""
import argparse
import os
import sys
from datetime import date, datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

DEFAULT_PARQUET = "/data/gfclaw/local_market_data/macro_data/snapshot/part-current.parquet"
DEFAULT_OUT = "/data/fmdata/store/overseas/dxy_index.csv"
TARGET_NAME = "美元指数"
TARGET_WIND_CODE = "M0000271"
START_DATE = "2020-01-01"
MIN_ROWS = 1500
VALUE_LOW, VALUE_HIGH = 50.0, 200.0
MAX_LAG_DAYS = 10
REQUIRED_COLUMNS = ("dt", "wind_code", "value", "name")
TZ = ZoneInfo("Asia/Shanghai")


class FetchError(Exception):
    """加载/参数阶段失败（文件不存在、缺列、读不出、结构不对、--today 格式错）。"""


def _flat_exc(exc, limit):
    """把异常原文压成一行并截断，保证 stderr 只有一行中文报错、不带 traceback。"""
    return " ".join(str(exc).split())[:limit]


def parse_today(raw):
    """None → Asia/Shanghai 当天；否则解析 YYYY-MM-DD。"""
    if raw is None:
        return datetime.now(TZ).date()
    try:
        return datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError:
        raise FetchError(f"--today 格式应为 YYYY-MM-DD: {raw!r}")


def load_frame(parquet_path):
    """读四列 → 过滤美元指数 → 2020 起升序，返回带 date(str)/value(float) 列的 DataFrame。"""
    if not os.path.isfile(parquet_path):
        raise FetchError(f"输入文件不存在: {parquet_path}")
    try:
        table = pq.read_table(parquet_path, columns=list(REQUIRED_COLUMNS))
    except Exception as exc:
        raise FetchError(f"读 parquet 失败（需要列 {'/'.join(REQUIRED_COLUMNS)}）: {_flat_exc(exc, 200)}")
    df = table.to_pandas()
    try:
        df["value"] = pd.to_numeric(df["value"], errors="raise")
        keep = (
            (df["name"] == TARGET_NAME)
            & (df["wind_code"] == TARGET_WIND_CODE)
            & (df["dt"] >= pd.Timestamp(START_DATE))
        )
        df = df.loc[keep, ["dt", "value"]].sort_values("dt", kind="stable").reset_index(drop=True)
        df["date"] = df["dt"].dt.strftime("%Y-%m-%d")
    except Exception as exc:
        raise FetchError(
            f"parquet 结构不对（dt 应为时间戳、value 应为数值）: {_flat_exc(exc, 160)}"
        )
    return df


def validate(df, today):
    """逐条校验，返回不过项的中文行列表（空列表 = 全过）。"""
    problems = []
    n = len(df)
    if n < MIN_ROWS:
        problems.append(f"dxy_index: 校验不过——行数不足: {n} 行 (下限 {MIN_ROWS} 行)")

    dates = df["date"]
    dup = dates[dates.duplicated(keep=False)]
    if len(dup):
        first = dup.iloc[0]
        problems.append(
            f"dxy_index: 校验不过——日期有重复: {first} 出现 {int((dates == first).sum())} 次"
            f" (共 {len(dup)} 行涉重复日期)"
        )

    values = df["value"].to_numpy(dtype=float, na_value=np.nan) if n else np.array([])
    n_nan = int(np.isnan(values).sum())
    n_inf = int(np.isinf(values).sum())
    if n_nan or n_inf:
        problems.append(
            f"dxy_index: 校验不过——value 有空值或 inf: NaN {n_nan} 个 / inf {n_inf} 个"
        )

    finite = np.isfinite(values)
    out_of_range = finite & ((values <= VALUE_LOW) | (values >= VALUE_HIGH))
    if out_of_range.any():
        sample = float(values[out_of_range][0])
        problems.append(
            f"dxy_index: 校验不过——value 越界: {int(out_of_range.sum())} 个不在"
            f" ({VALUE_LOW:g}, {VALUE_HIGH:g}) 内, 例如 {sample:.4f}"
        )

    if n:
        last = date.fromisoformat(dates.iloc[-1])
        lag = abs((today - last).days)
        if lag > MAX_LAG_DAYS:
            problems.append(
                f"dxy_index: 校验不过——末行日期太旧: last={dates.iloc[-1]}"
                f" today={today.isoformat()} 相距 {lag} 天 (上限 {MAX_LAG_DAYS} 天)"
            )
    return problems


def write_csv(df, out_path):
    """先写同目录隐藏临时文件再 os.replace；写失败时清掉临时文件。"""
    out_dir = os.path.dirname(os.path.abspath(out_path))
    os.makedirs(out_dir, exist_ok=True)
    tmp_path = os.path.join(out_dir, "." + os.path.basename(out_path) + ".tmp")
    try:
        with open(tmp_path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("date,value\n")
            for d, v in zip(df["date"], df["value"]):
                fh.write(f"{d},{float(v):.4f}\n")
        os.replace(tmp_path, out_path)
    except BaseException:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)
        raise


def build_parser():
    parser = argparse.ArgumentParser(description="物化 gfclaw 美元指数为 dxy_index CSV")
    parser.add_argument("--parquet", default=DEFAULT_PARQUET, help="输入 parquet")
    parser.add_argument("--out", default=DEFAULT_OUT, help="输出 CSV")
    parser.add_argument("--today", default=None, help="YYYY-MM-DD，默认 Asia/Shanghai 当天")
    parser.add_argument("--dry-run", action="store_true", help="只打印不写文件")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        today = parse_today(args.today)
        df = load_frame(args.parquet)
    except FetchError as exc:
        print(f"dxy_index: {exc}", file=sys.stderr)
        return 1

    problems = validate(df, today)
    if problems:
        for line in problems:
            print(line, file=sys.stderr)
        return 1

    summary = (
        f"dxy_index: {len(df)} rows {df['date'].iloc[0]}..{df['date'].iloc[-1]}"
        f" last={float(df['value'].iloc[-1]):.4f}"
    )
    if args.dry_run:
        print(summary + " (dry-run，未写文件)")
        return 0
    try:
        write_csv(df, args.out)
    except OSError as exc:
        print(f"dxy_index: 写 CSV 失败: {exc}", file=sys.stderr)
        return 1
    print(summary)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
