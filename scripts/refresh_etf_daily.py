#!/usr/bin/env python3
"""Refresh all industry ETF daily data from tushare.

Covers 37 ETFs used in sector rotation strategy.
Outputs:
  - market/etf_daily.csv (long format: code, trade_date, OHLCV, pct_chg, etc.)
  - market/etf_data/{code}.csv (individual ETF files for strategy reuse)
"""
import sys
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fmdata.config import STORE_DIR
from fmdata.market_increment import run

STORE = STORE_DIR / "market"
OUTPUT = STORE / "etf_daily.csv"
INDIVIDUAL_DIR = STORE / "etf_data"

# 37 ETFs for sector rotation (31 mapped + 6 extra)
ETF_CODES = [
    "512800",  # 银行ETF
    "512880",  # 证券ETF
    "512200",  # 房地产ETF
    "516950",  # 基建ETF
    "159745",  # 建材ETF
    "159996",  # 家电ETF
    "512690",  # 酒ETF
    "159871",  # 纺织ETF
    "562350",  # 轻工ETF
    "516150",  # 消费ETF
    "159766",  # 旅游ETF
    "512010",  # 医药ETF
    "159825",  # 农业ETF
    "515030",  # 新能源车ETF
    "515880",  # 通信ETF
    "512720",  # 计算机ETF
    "159997",  # 电子ETF
    "512980",  # 传媒ETF
    "159755",  # 电池ETF
    "516320",  # 高端装备ETF
    "159870",  # 化工ETF
    "512400",  # 有色金属ETF
    "515210",  # 钢铁ETF
    "515220",  # 煤炭ETF
    "159981",  # 能源化工ETF
    "159611",  # 电力ETF
    "159843",  # 仓储物流ETF
    "512660",  # 军工ETF
    "159928",  # 消费ETF汇添富
    "512580",  # 环保ETF
    "159869",  # 游戏ETF
    # Extra ETFs in existing data
    "516110",  # 汽车ETF
    "159619",  # 半导体ETF
    "159301",  # 新能源ETF
    "515970",  # 医药创新ETF
    "560280",  # 中证1000ETF
    "159662",  # 芯片ETF
]


def code_to_ts(code: str) -> str:
    """Convert 6-digit code to tushare ts_code format."""
    if code.startswith(("51", "56")):
        return f"{code}.SH"
    elif code.startswith("15"):
        return f"{code}.SZ"
    return f"{code}.SZ"


def derive_individual(data):
    return {INDIVIDUAL_DIR / (code + ".csv"): (rows, ["trade_date", "code"])
            for code, rows in data.groupby("code") if code in ETF_CODES}


def main():
    run(OUTPUT, {c: code_to_ts(c) for c in ETF_CODES}, derive_individual, fund=True)


if __name__ == "__main__":
    main()
