#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
fetch_reit_dev_invest.py — 房地产开发投资月度序列(妙想MCP/EDB官方口径源)
链路: mxapi.eastmoney.com/mxds/mcp -> mx_macro_data -> 解析EDB表格 -> 覆盖写 store/macro/reit_dev_invest.csv
key: ~/.fmdata_mx_key (同 fetch_szse_etf_pcf.py 模式)
输出CSV列: month, invest_cum_yi(累计值亿元), invest_cum_yoy(累计同比%)
注意: 妙想返回列为新到旧; 指标名匹配 '累计同比'→yoy, 其余'投资完成额'→cum(当月值亿元)
"""
import sys, os, json, uuid, urllib.request
import pandas as pd

MCP_URL = 'https://mxapi.eastmoney.com/mxds/mcp'
KEY_FILE = os.path.expanduser('~/.fmdata_mx_key')
OUT_CSV = '/home/ubuntu/fmdata/store/macro/reit_dev_invest.csv'

QUERY = ("2023年1月至2026年12月 按月 房地产开发投资完成额本年累计值 "
         "房地产开发投资完成额累计同比")
QUERY_YOY = "2023年1月至2026年12月 按月 房地产开发投资完成额累计同比"


def mcp_call(tool, arguments, timeout=120):
    key = open(KEY_FILE).read().strip()
    hdr = {'Content-Type': 'application/json',
           'Accept': 'application/json, text/event-stream',
           'em_api_key': key}
    msgs = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize",
         "params": {"protocolVersion": "2024-11-05", "capabilities": {},
                    "clientInfo": {"name": "fmdata-reit", "version": "1.0"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
         "params": {"name": tool, "arguments": arguments}},
    ]
    texts = []
    for m in msgs:
        req = urllib.request.Request(MCP_URL, data=json.dumps(m).encode(), headers=hdr)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode('utf-8', errors='replace')
        for line in raw.split('\n'):
            if line.startswith('data:'):
                payload = line[5:].strip()
                if payload and payload != '[DONE]':
                    try:
                        j = json.loads(payload)
                    except Exception:
                        continue
                    if j.get('id') == 2:
                        for c in j.get('result', {}).get('content', []):
                            if c.get('type') == 'text':
                                texts.append(c.get('text', ''))
    if not texts:
        try:
            j = json.loads(raw)
            if j.get('id') == 2:
                for c in j.get('result', {}).get('content', []):
                    if c.get('type') == 'text':
                        texts.append(c.get('text', ''))
        except Exception:
            pass
    return '\n'.join(texts) or None


def parse_num(s):
    """'3851亿'->3851, '9.68万亿'->96800, '9.68'->9.68, '-','--'->None"""
    if s is None:
        return None
    s = str(s).replace(',', '').strip()
    mult = 1.0
    if s.endswith('万亿'):
        mult, s = 10000.0, s[:-2]
    elif s.endswith('亿'):
        s = s[:-1]
    if s in ('', '-', '--'):
        return None
    try:
        return float(s) * mult
    except ValueError:
        return None


def harvest(text):
    """从一次响应里收 rows"""
    out = []
    try:
        outer = json.loads(text)
        data = outer.get('data', outer)
    except Exception:
        return out
    for sheet in (data if isinstance(data, list) else [data]):
        cols = sheet.get('columns', [])
        items = sheet.get('items', [])
        if not cols or not items:
            continue
        for item in items:
            name = str(item[0])
            if '同比' in name:
                kind = 'yoy'
            elif '投资完成额' in name or '完成额' in name:
                kind = 'cum'
            else:
                continue
            for dc, val in zip(cols[2:], item[2:]):
                out.append({'month': str(dc), 'kind': kind, 'val': parse_num(val)})
    return out


def main():
    text = mcp_call('mx_macro_data', {'query': QUERY})
    text2 = mcp_call('mx_macro_data', {'query': QUERY_YOY})
    if not text and not text2:
        print('FAIL: no mcp response')
        sys.exit(1)
    rows = harvest(text) + harvest(text2)

    # 调试: 显示两次响应各自抓到的指标名
    for tag, t in (('Q1', text), ('Q2-yoy', text2)):
        if not t:
            print(tag, 'EMPTY RESPONSE')
            continue
        try:
            d0 = json.loads(t).get('data', json.loads(t))
            sheets = d0 if isinstance(d0, list) else [d0]
            for s in sheets:
                print(tag, 'sheet:', s.get('sheetName'), '| items:',
                      [str(it[0])[:30] for it in s.get('items', [])][:4])
        except Exception as e:
            print(tag, 'parse-err', str(e)[:60])

    if not rows:
        print('FAIL: no rows parsed')
        sys.exit(1)

    df = pd.DataFrame(rows)
    wide = df.pivot_table(index='month', columns='kind', values='val',
                          aggfunc='first').reset_index()
    wide = wide.rename(columns={'cum': 'invest_yi', 'yoy': 'invest_cum_yoy'})
    keep = [c for c in ('month', 'invest_yi', 'invest_cum_yoy') if c in wide.columns]
    wide = wide[keep]
    wide = wide[wide['month'].str.match(r'^\d{4}-\d{2}$')]
    wide = wide.sort_values('month')

    # 自算单月同比: invest_yi / 去年同月 - 1 (仅当去年同月有值)
    if 'invest_yi' in wide.columns:
        m = wide.set_index('month')['invest_yi']
        def yoy_self(row):
            y, mo = row['month'].split('-')
            pm = f"{int(y)-1}-{mo}"
            base = m.get(pm)
            if base and base > 0 and row['invest_yi'] is not None:
                return round((row['invest_yi'] / base - 1) * 100, 2)
            return None
        wide['invest_yoy_self'] = wide.apply(yoy_self, axis=1)
        keep = [c for c in ('month', 'invest_yi', 'invest_yoy_self', 'invest_cum_yoy')
                if c in wide.columns]
        wide = wide[keep]
    wide.to_csv(OUT_CSV, index=False, encoding='utf-8')
    print('OK rows:', len(wide), 'cols:', keep)
    print(wide.tail(13).to_string(index=False))


if __name__ == '__main__':
    main()
