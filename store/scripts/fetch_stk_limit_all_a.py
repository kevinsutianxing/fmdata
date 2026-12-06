#!/usr/bin/env python3
"""Fetch full-A stk_limit (20180102..20261007) resumably and merge with 20261008..20261125."""
import os, time
from pathlib import Path
import pandas as pd
import tushare as ts

MKT = Path("/data/fmdata/store/market")
CKPT_DIR = Path("/tmp/stk_limit_2018_2026_chunks")
CKPT_DIR.mkdir(parents=True, exist_ok=True)
OUT = MKT / "stk_limit_all_a_20180102_20261125.parquet"
TAIL = MKT / "stk_limit_all_a_20261008_20261125.parquet"

env_p = Path.home() / "fmdata/.env"
if env_p.exists():
    for line in env_p.read_text().splitlines():
        if line.startswith("TUSHARE_TOKEN="):
            os.environ["TUSHARE_TOKEN"] = line.split("=", 1)[1].strip().strip("\"").strip("'")

pro = ts.pro_api(os.environ.get("TUSHARE_TOKEN", ""))

def retry(fn, **kw):
    for i in range(6):
        try:
            return fn(**kw)
        except Exception as e:
            if i < 5:
                time.sleep(2 + i * 3)
                continue
            raise

cal = pd.read_csv("/data/fmdata/store/research_export/trade_cal.csv", dtype=str)
tds = sorted(cal.loc[(cal["is_open"] == "1") & (cal["cal_date"] >= "20180102") & (cal["cal_date"] <= "20261007"), "cal_date"].tolist())
by_year = {}
for td in tds:
    by_year.setdefault(td[:4], []).append(td)

for yr, y_tds in sorted(by_year.items()):
    yp = CKPT_DIR / f"stk_limit_{yr}.parquet"
    if yp.exists():
        print(f"[{yr}] already exists ({yp}), skipping", flush=True)
        continue
    parts = []
    for idx, td in enumerate(y_tds, 1):
        df = retry(pro.stk_limit, trade_date=td)
        if df is not None and not df.empty:
            parts.append(df[["trade_date", "ts_code", "up_limit", "down_limit"]])
        time.sleep(0.11)
        if idx % 100 == 0:
            print(f"[{yr}] {idx}/{len(y_tds)}", flush=True)
    df_y = pd.concat(parts, ignore_index=True)
    df_y["up_limit"] = pd.to_numeric(df_y["up_limit"], errors="coerce")
    df_y["down_limit"] = pd.to_numeric(df_y["down_limit"], errors="coerce")
    df_y.to_parquet(yp.with_suffix(".parquet.tmp"), index=False, compression="zstd")
    yp.with_suffix(".parquet.tmp").replace(yp)
    print(f"[{yr}] saved {len(df_y)} rows", flush=True)

all_parts = [pd.read_parquet(CKPT_DIR / f"stk_limit_{yr}.parquet") for yr in sorted(by_year)]
if TAIL.exists():
    all_parts.append(pd.read_parquet(TAIL))
merged = pd.concat(all_parts, ignore_index=True).drop_duplicates(["trade_date", "ts_code"], keep="last")
merged = merged.sort_values(["trade_date", "ts_code"], kind="mergesort").reset_index(drop=True)
merged.to_parquet(OUT.with_suffix(".parquet.tmp"), index=False, compression="zstd")
OUT.with_suffix(".parquet.tmp").replace(OUT)
print(f"MERGED DONE: {OUT} rows={len(merged)} stocks={merged['ts_code'].nunique()} dates={merged['trade_date'].min()}..{merged['trade_date'].max()} ({merged['trade_date'].nunique()}u)", flush=True)
