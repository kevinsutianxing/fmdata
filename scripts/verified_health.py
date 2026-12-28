"""Daily, read-only reconciliation. Only --live writes state or sends exceptions."""
from pathlib import Path
import collections
import csv
import datetime as dt
import json
import subprocess
import sys
import time
import urllib.request
from fmdata.config import STORE_DIR
from fmdata.registry import list_datasets
from fmdata.safe_io import publishing

HOME = Path.home()
WATCH = HOME/'claude-workspace/scripts'
STATE = HOME/'.local/state/fmdata-health'
FACTORS = HOME/'.openclaw/logs/fmdata-factor-quality.json'
KEYS = {k:('ts_code','trade_date') for k in ('daily_matrix','daily_basic','daily_basic_hist',
    'hs300_daily','sw_daily','tencent_hk_daily','tencent_hk_daily_09988')}
KEYS.update({f'index_weight_{k}_full':('con_code','trade_date') for k in ('000300','000905','000852')})
KEYS.update(actual_financials=('SECURITY_CODE','REPORTDATE'),fred_risk_series=('series_id','date'))
KEYS.update(spot_snapshot=('ts_code',),stock_list=('ts_code',),
    stock_fundamentals_pit=('stock_code','report_period','available_date'),
    soochow_qdii_status=('基金代码','data_date'),macro_lpr=('日期',),shibor_lpr=('date',),
    crude_oil_wti=('date',),citic_ai_bonds=('isin','asof'),etf_daily=('code','trade_date'))
KEYS.update(sw_index_daily=("ts_code","trade_date"), sw_futures_daily=("ts_code","trade_date"))
FIELDS = dict(daily_matrix=('open','high','low','close'), daily_basic=('close',),
    stock_fundamentals_pit=('effective_date','revision_safe'),spot_snapshot=('quote_time','close'),
    soochow_qdii_status=('申购状态',),shibor_lpr=('1y','5y'),macro_lpr=('1年期LPR','5年期以上LPR'),
    crude_oil_wti=('value',))


def get(path):
    with urllib.request.urlopen('http://127.0.0.1:1934'+path, timeout=45) as h:
        return json.load(h)


def verify(path, keys, fields):
    seen = set()
    problems = collections.Counter()
    latest = ''
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows=csv.DictReader(stream, strict=True)
        if not set(keys+fields).issubset(rows.fieldnames or []):
            return {'missing_column':1}, ''
        for r in rows:
            if None in r or any(v is None for v in r.values()):
                problems["width"]+=1
                continue
            key = tuple(r[k].strip() for k in keys)
            if not all(key): problems["null_key"]+=1
            if "SECUCODE" in r and (r.get("SECURITY_CODE") or "").startswith("92") and r["SECUCODE"] != r["SECURITY_CODE"]+".BJ":
                problems["exchange_mismatch"]+=1
            if key in seen: problems["duplicate"]+=1
            seen.add(key)
            latest = max(latest,key[-1])
            if any(v.strip().lower() in {'inf','+inf','-inf','infinity','-infinity'} for v in r.values()):
                problems["infinite"]+=1
            if 'available_date' in keys and (r['available_date'] < r['report_period'] or r['available_date'] < r['effective_date']):
                problems["pit_order"]+=1
    if not seen: problems["empty"]+=1
    return dict(problems), latest


def sources(dates):
    import contextlib,io
    sys.path.insert(0,str(WATCH))
    result={}
    with contextlib.redirect_stdout(io.StringIO()),contextlib.redirect_stderr(io.StringIO()):
        try:
            import fmdata_spot_check as spot
            since=(dt.date.today()-dt.timedelta(days=35)).isoformat()
            result['crude_oil_wti']=max(spot.fred_live(['DCOILWTICO'],since)['DCOILWTICO'])
        except Exception: pass
        try:
            from scripts.fetch_soochow_mcp import MCP,load_env
            mc=MCP(load_env())
            d=mc.call('get_overview',{}).get('数据统计日期')
            if d and str(d).isdigit(): result['soochow_qdii_status']=str(d)
        except Exception: pass
        try:
            meta=STORE_DIR/list_datasets()['citic_ai_bonds']['file']
            raw=meta.with_name('citic_ai_chain_raw.json')
            if time.time()-raw.stat().st_mtime<48*3600:
                result['citic_ai_bonds']=max(str(x['asof']) for x in json.loads(raw.read_text())['bonds'])
        except Exception: pass
        try:
            from fmdata.fetcher import TushareFetcher
            data=TushareFetcher()._call('shibor_lpr',None)
            result['shibor_lpr']=str(data['date'].max())[:10]
        except Exception: pass
    return {n:dict(local=dates.get(n,''), upstream=result.get(n,'').replace('-',''))
            for n in ('crude_oil_wti','soochow_qdii_status','citic_ai_bonds','shibor_lpr')}


def verify_routes(reg, local):
    """Repeatable agent contract checks. Alert with counts/categories only."""
    from math import isclose, isfinite
    from urllib.parse import urlencode
    findings = {}
    for index, count in (("000300",300), ("000905",500), ("000852",1000)):
        name = "index_weight_"+index+"_full"
        try:
            with (STORE_DIR/reg[name]["file"]).open(encoding="utf-8-sig",newline="") as src:
                weights = [float(r["weight"]) for r in csv.DictReader(src)
                           if r["trade_date"] == local[name]]
            live = get("/market/index-weights?index="+index)
            if live.get("trade_date") != local[name] or live.get("rows") != count:
                findings["weights."+index] = "stale_index_route"
            if (len(weights)!=count or not all(isfinite(v) and v>=0 for v in weights)
                    or not isclose(sum(weights),100,abs_tol=1)):
                findings["weights."+index] = "invalid_latest_snapshot"
        except (OSError,ValueError,KeyError,csv.Error):
            findings["weights."+index] = "unavailable"
    for term, target in (("LPR","/macro/lpr"),("资产负债表","/research/actuals/{code}"),
                         ("沪深300最新权重","/market/index-weights"), ("营业收入","/research/actuals/{code}"),
                         ("收盘价","/market/stock-daily")):
        try:
            first = get("/search?"+urlencode(dict(q=term)))["results"][0]
            if first["endpoint"] != target or first.get("historical_only"):
                findings["route."+term] = "wrong_default"
        except Exception as exc:
            findings["route."+term] = type(exc).__name__
    for i, code in enumerate(("300750.SZ","600519.SH","000001.SZ")):
        try:
            data = get("/research/stock/"+code+"?sections=financials,price_volume,valuation")
            fin, price, val = [data[k] for k in ("financials","price_volume","valuation")]
            checks = ["basic_eps", "n_income_attr_p", "total_liab"]
            if i < 2:
                checks.append("fcff")
            metrics = get("/research/actuals/"+code+"?fields="+",".join(checks))
            by_name = {"basic_eps":"利润表","n_income_attr_p":"利润表",
                       "total_liab":"资产负债表","fcff":"现金流量表"}
            for key in checks:
                m = metrics["metrics"][key]
                row = fin[by_name[key]][0]
                if (not metrics.get("period") or str(row["end_date"]) != metrics["period"].replace("-","")
                        or m["recommended_value"] is None or m["recommended_value"] != row.get(key)):
                    findings[f"statement.{i}.{key}"] = "missing_or_inconsistent"
            close = price["close_check"]
            if close["recommended_value"] is None or val.get("conflicts") or val.get("stale"):
                findings[f"eod.{i}"] = "unusable"
            elif close["as_of"] == val["data_cutoff"] and not isclose(
                    close["recommended_value"], val["recommended"]["close"], abs_tol=0.0001):
                findings[f"eod.{i}"] = "same_day_price_conflict"
        except Exception as exc:
            findings[f"agent.{i}"] = type(exc).__name__
    return findings


def inspect(factors=FACTORS):
    problems={}
    local={}
    reg=list_datasets()
    for name,keys in KEYS.items():
        try:
            issues,last=verify(STORE_DIR/reg[name]['file'],keys,FIELDS.get(name,()))
            if issues: problems[name]=issues
            local[name]=last.replace('-','')
        except Exception as exc: problems[name]=type(exc).__name__
    problems.update(verify_routes(reg, local))
    from fmdata.source_audit import audit_market
    problems.update(audit_market(STORE_DIR, reg, dt.datetime.now(dt.timezone.utc)))
    catalog=get('/catalog?include=all')['datasets']
    status=get('/status')
    used={n:v for n,v in catalog.items() if v['lifecycle'] in ('active','external')}
    for n,v in used.items():
        d=status.get(n,{})
        if not d.get('exists') or not v.get('available') or not d.get('rows') or d.get('rows')!=v['rows']:
            problems['registry.'+n]='unverified'
    health=get('/health/data')
    for key in ('file_missing_count','empty_count'):
        if health[key]:problems[key]=health[key]
    stamps=sources(local)
    for n,x in stamps.items():
        if not x['upstream']:problems['probe.'+n]='unavailable'
        elif x['upstream']>x['local']:problems['lag.'+n]='upstream_newer'
    for item in health['stale_datasets']:
        name=item['name']
        pair=stamps.get(name,{})
        problems['freshness.'+name]=('upstream_unchanged' if pair.get('local') and pair.get('local')==pair.get('upstream')
                                     else item['reason'].split(' ')[0])
    if local.get('macro_lpr','')>local.get('shibor_lpr',''):
        alias=get('/macro/lpr')
        if not alias.get('supplemented_dates') or max(alias['supplemented_dates'])!=local['macro_lpr']:
            problems['lpr_alias']='missing'
    f=json.loads(factors.read_text())
    if time.time()-factors.stat().st_mtime > 20*3600 or not f.get('n_files') or f.get('n_bad') or 'quality' not in f:
        problems['factor_scan']='incomplete'
    for typ in ('inf','quality'):
        for name,detail in f.get(typ,{}).items():problems[typ+'.'+name]=detail
    quality = HOME/".local/state/fmguard/quality/summary.json"
    report = {}
    if quality.exists():
        from fmdata.factor_checks import summarize
        try:
            report = summarize(quality, reg, STORE_DIR, dt.date.today())
            for k in ("snapshot_absent", "unresolved", "no_query_contract"):
                if report["counts"].get(k):
                    problems["catalog."+k] = report["counts"][k]
        except (OSError, ValueError, KeyError, TypeError, csv.Error):
            problems["catalog.check"] = "unverified"
    return dict(at=int(time.time()),issues=problems,sources=stamps,factor_review=report,
                datasets=len(used),keys=len(KEYS),factors=f['n_files'])


def publish(data):
    STATE.mkdir(mode=0o700,parents=True,exist_ok=True)
    path=STATE/'latest.json'
    prev=json.loads(path.read_text()) if path.exists() else {}
    issues=data['issues']
    urgent = {k:v for k,v in issues.items() if v != 'upstream_unchanged' and not k.startswith(('inf.', 'catalog.'))}
    if issues!=prev.get('issues',{}) or prev.get('delivery_failed') or (urgent and data['at']-prev.get('sent_at',0)>=86400):
        names=list(sorted(issues))
        body='FMData 巡检发现 '+str(len(names))+' 项需核对，详见本机巡检记录。' if names else 'FMData 上次巡检异常已恢复。'
        if names and not urgent:
            body='FMData 数据观察，以下条目仍有限制。'
        if names:
            aligned = [n.split('.',1)[1] for n in names
                       if n.startswith('freshness.') and issues[n]=='upstream_unchanged']
            nonfinite = [n for n in names if n.startswith('inf.')]
            other = [n for n in names if n not in nonfinite and n not in ['freshness.'+a for a in aligned]]
            if aligned:
                body+=' 上游观察日未推进，本地与来源一致。'+ '、'.join(
                    n+' '+data['sources'][n]['upstream'] for n in aligned)
            if nonfinite:
                body+=f' {len(nonfinite)} 个原始因子文件含无穷值，使用前请剔除。'
            if other:
                body+=' 其他异常包括 '+'、'.join(other[:10])[:260]
        result=subprocess.run([str(WATCH/'fm_watch_alert.sh'),'FMData 数据质量',body,'warning' if urgent else 'info'],
                              timeout=60,capture_output=True)
        data['delivery_failed']=bool(result.returncode)
        data['sent_at']=data['at']
    else:
        data['sent_at']=prev.get('sent_at',0)
    with publishing(path,private=True) as stream:
        json.dump(data,stream,ensure_ascii=False)
    return int(bool(data.get('delivery_failed') or 'checker' in issues))


if __name__=='__main__':
    try:
        report=inspect()
    except Exception as e:
        report=dict(at=int(time.time()),issues={'checker':type(e).__name__})
    print({k:v for k,v in report.items() if k not in ('issues','sources','factor_review')},'issues',len(report['issues']))
    if '--live' in sys.argv:
        raise SystemExit(publish(report))
    print(sorted(report['issues'])[:25])
