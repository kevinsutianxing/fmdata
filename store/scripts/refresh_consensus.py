#!/usr/bin/env python3
"""Refresh analyst consensus data from akshare (weekly).
Produces: analyst_consensus.csv, consensus_detail.csv, consensus_proxy.csv
Also saves a weekly snapshot for historical accumulation.

2026-12-14 加固:
  - 顶层执行代码全部收进 main(argv=None):import 本模块不再触发任何网络/写盘副作用,
    `--only-consensus` 只刷 analyst_consensus(+快照)并更新 registry 里该项,
    跳过耗时的 consensus_detail(100 次 THS 请求)与 consensus_proxy(fmdata 配方走它)。
  - 所有写文件全部原子写(tmp + os.replace),断电/并发不再留半截 CSV。
  - today 用北京时间,UTC 02:00 的班次不再跨日前一天日期错位。
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

STORE = Path.home() / "fmdata" / "store"
REG_PATH = Path.home() / "fmdata" / "registry.json"
FMURL = "http://127.0.0.1:1934"
SNAP_DIR = STORE / "fundamentals" / "consensus_snapshots"


def forecast_years(columns):
    """东财返回里「<年>预测每股收益」几列的年份，从小到大，最多取 4 个。"""
    found = (re.match(r"^(\d{4})预测每股收益$", str(c)) for c in columns)
    return sorted(int(m.group(1)) for m in found if m)[:4]


def map_profit_forecast(df, this_year):
    """东财的业绩预测表 → analyst_consensus 的 21 列。年度跟着列名走，不写死：
    最早一年早于今年就标 A（上一年，年报已出），其余标 E。东财返回里有整行重复的行
    （2026-11 每周都有 400 行上下），按映射后的 21 列去掉，不然 consensus_proxy 和周快照跟着重复。"""
    years = forecast_years(df.columns)
    if len(years) < 4:
        raise ValueError("东财返回里「预测每股收益」的年份列不足 4 个：%s" % years)
    # Preserve six digits when upstream data inferred an integer. 900xxx is Shanghai B.
    codes = df['代码'].astype(str).str.strip().str.replace(r'\.0+$', '', regex=True).str.zfill(6)
    if not codes.str.fullmatch(r'[0-9]{6}').all():
        raise ValueError("Invalid Eastmoney security code")
    def qualified(code):
        if code.startswith(('4', '8', '920')):
            return code + '.BJ'
        if code.startswith(('0', '2', '3')):
            return code + '.SZ'
        if code.startswith(('6', '900')):
            return code + '.SH'
        raise ValueError("Unrecognised Eastmoney market")
    mapped = pd.DataFrame({
        'SECUCODE': codes.map(qualified),
        'SECURITY_CODE': codes,
        'SECURITY_NAME_ABBR': df['名称'],
        'RATING_ORG_NUM': df['研报数'],
        'RATING_BUY_NUM': df['机构投资评级(近六个月)-买入'],
        'RATING_ADD_NUM': df['机构投资评级(近六个月)-增持'],
        'RATING_NEUTRAL_NUM': df['机构投资评级(近六个月)-中性'],
        'RATING_REDUCE_NUM': df['机构投资评级(近六个月)-减持'],
        'RATING_SALE_NUM': df['机构投资评级(近六个月)-卖出'],
    })
    for i, year in enumerate(years, 1):
        mapped[f'YEAR{i}'] = year
        mapped[f'YEAR_MARK{i}'] = 'A' if year < this_year else 'E'
        mapped[f'EPS{i}'] = df[f'{year}预测每股收益']
    # 东财给一部分股票返回两行：映射用到的列都一样、没用到的列不同，所以按映射后的 21 列去重（按原始行去重去不掉）
    return mapped.drop_duplicates()


def _atomic_write_csv(df, path):
    """CSV 原子写:先写同目录隐藏 tmp,写完 os.replace,失败不留半截文件。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    df.to_csv(tmp, index=False)
    os.replace(tmp, path)


def _atomic_write_json(obj, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Refresh analyst consensus data from akshare (weekly)")
    ap.add_argument("--only-consensus", action="store_true",
                    help="只刷 analyst_consensus(+当日快照)并只更新 registry 里该项，"
                         "跳过 consensus_detail(100 次 THS 请求)与 consensus_proxy，供 fmdata 配方日常调用")
    args = ap.parse_args(argv)

    # akshare / fmdata 延迟到 main 里才 import:import 本模块零副作用
    import akshare as ak
    from fmdata.recipe_fetcher import _get_qg_proxy, _set_requests_proxy

    now_cn = datetime.now(ZoneInfo("Asia/Shanghai"))
    today = now_cn.strftime("%Y-%m-%d")
    today_compact = now_cn.strftime("%Y%m%d")

    # The weekly detail job can precede the early governance batch by an hour.
    # Only reuse its identical, recent snapshot. Do not suppress the evening check.
    if args.only_consensus and not json.loads(os.environ.get("FMDATA_PARAMS") or "{}").get("force"):
        current = STORE / "fundamentals" / "analyst_consensus.csv"
        snapshot = SNAP_DIR / f"snapshot_{today_compact}.csv"
        if (current.is_file() and snapshot.is_file() and not current.is_symlink()
                and not snapshot.is_symlink() and 0 <= now_cn.timestamp() - snapshot.stat().st_mtime < 7200
                and current.stat().st_size and current.read_bytes() == snapshot.read_bytes()):
            checked = pd.read_csv(current, dtype=str)
            if (not checked.empty and {"SECUCODE", "RATING_ORG_NUM"} <= set(checked)
                    and checked.SECUCODE.notna().all() and not checked.SECUCODE.duplicated().any()
                    and json.loads(REG_PATH.read_text())["datasets"]["analyst_consensus"]["rows"] == len(checked)):
                print("Verified recent consensus delivery. No new request.")
                return 0

    # ── 0. QG 代理池 (CLAUDE.md 铁律: akshare 禁止裸连东财/同花顺) ──
    _qg_proxy_url = _get_qg_proxy()
    if not _qg_proxy_url:
        print("ERROR: QG proxy pool unavailable; refusing to call akshare without proxy (裸连被禁止)")
        return 1
    _set_requests_proxy(_qg_proxy_url)
    print("Using QG proxy for akshare calls")

    # ── 1. analyst_consensus (EM - all stocks batch) ──────────
    print("Fetching analyst_consensus (EM)...")
    df = ak.stock_profit_forecast_em(symbol="")
    mapped = map_profit_forecast(df, now_cn.year)
    if mapped.empty or mapped.SECUCODE.isna().any() or mapped.SECUCODE.duplicated().any():
        raise ValueError("Unverified consensus coverage")
    _atomic_write_csv(mapped, STORE / "fundamentals" / "analyst_consensus.csv")
    # Save weekly snapshot for historical accumulation
    _atomic_write_csv(mapped, SNAP_DIR / f"snapshot_{today_compact}.csv")
    print(f"  analyst_consensus: {len(mapped)} stocks (snapshot saved)")

    if args.only_consensus:
        # ── 4. 仅原子更新 registry 里 analyst_consensus 的 rows/last_updated ──
        with open(REG_PATH) as f:
            reg = json.load(f)
        reg["datasets"]["analyst_consensus"]["rows"] = len(mapped)
        reg["datasets"]["analyst_consensus"]["last_updated"] = today
        _atomic_write_json(reg, REG_PATH)
        print(f"Done (--only-consensus). analyst_consensus refreshed at {today}.")
        return 0

    # ── 2. consensus_detail (THS - top 100) ───────────────────
    print("Fetching consensus_detail (THS top 100)...")
    top100 = mapped.nlargest(100, 'RATING_ORG_NUM')
    results = []
    for _, row in top100.iterrows():
        code = str(row['SECUCODE']).split('.')[0]
        try:
            df2 = ak.stock_profit_forecast_ths(symbol=code, indicator='业绩预测详表-详细指标预测')
            df2['SECURITY_CODE'] = code
            df2['SECURITY_NAME'] = row['SECURITY_NAME_ABBR']
            results.append(df2)
        except Exception:
            pass
        time.sleep(0.2)
    if results:
        combined = pd.concat(results, ignore_index=True)
        _atomic_write_csv(combined, STORE / "fundamentals" / "consensus_detail.csv")
        print(f"  consensus_detail: {len(results)} stocks, {len(combined)} rows")

    # akshare 段结束: 摘掉代理, 后续本地 fmdata(127.0.0.1) 调用不得走代理
    _set_requests_proxy(None)

    # ── 3. consensus_proxy (mixed proxy v2) ───────────────────
    print("Building consensus_proxy (mixed v2)...")
    consensus = mapped.copy()
    consensus['SECURITY_CODE'] = consensus['SECURITY_CODE'].astype(str).str.zfill(6)
    consensus['eps_growth_1y'] = np.where(
        consensus['EPS1'].notna() & (consensus['EPS1'] != 0),
        (consensus['EPS2'] - consensus['EPS1']) / consensus['EPS1'].abs(), np.nan)
    consensus['eps_growth_1y'] = consensus['eps_growth_1y'].clip(-2.0, 3.0)

    # Industry map (stock → SW industry)
    with urllib.request.urlopen(f"{FMURL}/data/stock_sw_industry_map") as r:
        stock_ind = pd.DataFrame(json.loads(r.read())['data'])
    sw_list = pd.read_csv(STORE / "reference/sw_industry_list.csv")
    ind_map = stock_ind.merge(sw_list[['index_code','industry_name']],
                              left_on='sw_l1', right_on='index_code', how='left')
    ind_map = ind_map.rename(columns={'stock_code': 'ts_code'})
    ind_map['code'] = ind_map['ts_code'].str.split('.').str[0]

    # Market cap
    daily_basic = pd.read_csv(STORE / "market/daily_basic.csv")
    daily_basic['code'] = daily_basic['ts_code'].str.split('.').str[0]
    latest_date = daily_basic['trade_date'].max()
    mktcap = daily_basic[daily_basic['trade_date'] == latest_date][['code','total_mv']].copy()
    mktcap['total_mv'] = pd.to_numeric(mktcap['total_mv'], errors='coerce')

    # Historical growth (from stock_fina)
    fina_dir = STORE / "fundamentals" / "stock_fina"
    all_fina = []
    for f in sorted(fina_dir.glob("fina_*.csv")):
        dff = pd.read_csv(f)
        dff['period'] = f.stem.replace("fina_", "")
        all_fina.append(dff)
    fina = pd.concat(all_fina, ignore_index=True)
    fina['code'] = fina['ts_code'].str.split('.').str[0]
    recent_periods = sorted(fina['period'].unique())[-4:]
    recent = fina[fina['period'].isin(recent_periods)]
    hist_growth = recent.groupby('code').agg(
        netprofit_yoy_latest=('netprofit_yoy', lambda x: x.dropna().iloc[-1] if len(x.dropna()) > 0 else np.nan),
        roe_latest=('roe', lambda x: x.dropna().iloc[-1] if len(x.dropna()) > 0 else np.nan),
    ).reset_index()
    hist_growth['netprofit_yoy_latest'] = hist_growth['netprofit_yoy_latest'].clip(-200, 300)

    # Merge consensus with industry + mktcap
    cons = consensus.merge(ind_map[['code','industry_name']],
                           left_on='SECURITY_CODE', right_on='code', how='left')
    cons = cons.merge(mktcap, left_on='SECURITY_CODE', right_on='code',
                      how='left', suffixes=('','_mc'))

    # Component 1: Industry mktcap-weighted growth
    def mktcap_w(g):
        v = g.dropna(subset=['eps_growth_1y','total_mv'])
        if len(v) == 0: return np.nan
        w = v['total_mv']
        return np.average(v['eps_growth_1y'], weights=w) if w.sum() > 0 else v['eps_growth_1y'].median()

    ind_stats = cons.groupby('industry_name').apply(lambda g: pd.Series({
        'ind_mktcap_growth': mktcap_w(g),
        'ind_median_growth': g['eps_growth_1y'].dropna().median(),
        'ind_count': g['eps_growth_1y'].notna().sum(),
        'ind_buy_ratio': g['RATING_BUY_NUM'].sum() / max(g['RATING_ORG_NUM'].sum(), 1),
    })).reset_index()

    # Component 2: Leader growth (top 3 mktcap, median)
    ind_leader = cons.groupby('industry_name').apply(
        lambda g: pd.Series({'ind_leader_growth':
            g.nlargest(3,'total_mv')['eps_growth_1y'].dropna().median()
            if g.nlargest(3,'total_mv')['eps_growth_1y'].notna().any() else np.nan})
    ).reset_index()

    ind_proxy = ind_stats.merge(ind_leader, on='industry_name', how='left')

    # Build final
    all_stocks = ind_map[['code','industry_name','ts_code']].rename(columns={'code':'SECURITY_CODE'})
    result = all_stocks.merge(
        consensus[['SECURITY_CODE','EPS1','EPS2','EPS3','EPS4','eps_growth_1y','RATING_ORG_NUM']],
        on='SECURITY_CODE', how='left')
    result = result.merge(ind_proxy, on='industry_name', how='left')
    result = result.merge(hist_growth[['code','netprofit_yoy_latest','roe_latest']],
                          left_on='SECURITY_CODE', right_on='code', how='left', suffixes=('','_h'))
    result['has_consensus'] = result['EPS2'].notna()

    # Mixed proxy: 40% ind_mktcap + 30% hist + 30% leader (or 55/45 if no hist)
    mask = ~result['has_consensus']
    hh = mask & result['netprofit_yoy_latest'].notna()
    nh = mask & result['netprofit_yoy_latest'].isna()
    result.loc[hh, 'eps_growth_mixed'] = (
        0.40 * result.loc[hh, 'ind_mktcap_growth'].fillna(0) +
        0.30 * result.loc[hh, 'netprofit_yoy_latest'].fillna(0) / 100 +
        0.30 * result.loc[hh, 'ind_leader_growth'].fillna(0))
    result.loc[nh, 'eps_growth_mixed'] = (
        0.55 * result.loc[nh, 'ind_mktcap_growth'].fillna(0) +
        0.45 * result.loc[nh, 'ind_leader_growth'].fillna(0))
    result.loc[~mask, 'eps_growth_mixed'] = result.loc[~mask, 'eps_growth_1y']

    out = result[['SECURITY_CODE','ts_code','industry_name','has_consensus',
                  'EPS1','EPS2','EPS3','EPS4','eps_growth_1y',
                  'eps_growth_mixed',
                  'ind_mktcap_growth','netprofit_yoy_latest','ind_leader_growth',
                  'ind_count','ind_buy_ratio','roe_latest']].copy()
    _atomic_write_csv(out, STORE / "fundamentals/consensus_proxy.csv")
    print(f"  consensus_proxy: {len(out)} stocks ({out['has_consensus'].sum()} direct, {(~out['has_consensus']).sum()} proxy)")

    # ── 4. Update registry ────────────────────────────────────
    with open(REG_PATH) as f:
        reg = json.load(f)
    reg["datasets"]["analyst_consensus"]["rows"] = len(mapped)
    reg["datasets"]["analyst_consensus"]["last_updated"] = today
    reg["datasets"]["consensus_proxy"]["rows"] = len(out)
    reg["datasets"]["consensus_proxy"]["last_updated"] = today
    if results:
        reg["datasets"]["consensus_detail"]["rows"] = len(combined)
        reg["datasets"]["consensus_detail"]["last_updated"] = today
    _atomic_write_json(reg, REG_PATH)

    print(f"Done. All datasets refreshed at {today}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
