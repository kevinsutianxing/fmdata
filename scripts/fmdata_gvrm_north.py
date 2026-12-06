"""Read northbound activity through fmdata's StockBuddy bridge on SZ81.

Live snapshot only; never a point-in-time backtest series. This read-only
client does not overwrite the shared westock_query dataset.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import csv
import os
from pathlib import Path
import math
import re
import sys


def normalize(ranking: dict, holdings: dict | None = None) -> dict:
    data = ranking.get("data") or {}
    if not ranking.get("ok") or data.get("listCode") != "north_top10_statis_daily":
        raise ValueError("unexpected ranking source")
    grouped: dict[str, list[dict]] = {}
    for row in data.get("stocks") or []:
        date, code = str(row.get("EndDate", "")), str(row.get("code", ""))
        rank, amount = row.get("Rank"), row.get("TotalTrade")
        if (not re.fullmatch(r"\d{8}", date) or not re.fullmatch(r"(?:sh|sz)\d{6}", code)
                or isinstance(rank, bool) or not isinstance(rank, int) or not 1 <= rank <= 20
                or isinstance(amount, bool) or not isinstance(amount, (int, float))
                or not math.isfinite(amount) or amount <= 0):
            raise ValueError("invalid ranking record")
        datetime.strptime(date, "%Y%m%d")
        grouped.setdefault(date, []).append({"code": code, "name": str(row.get("name") or code),
                                               "rank": rank, "turnover_yuan": float(amount)})
    days = []
    for date, rows in sorted(grouped.items()):
        if len(rows) != 20 or {r["rank"] for r in rows} != set(range(1, 21)) or len({r["code"] for r in rows}) != 20:
            continue
        rows.sort(key=lambda r: r["rank"])
        days.append({"date": f"{date[:4]}-{date[4:6]}-{date[6:]}",
                     "top20_turnover_yuan": sum(r["turnover_yuan"] for r in rows), "top": rows[:3]})
    if not days:
        raise ValueError("no complete daily top-20 records")
    quarters = []
    for row in days[-1]["top"]:
        item = ((holdings or {}).get("data") or {}).get(row["code"]) or {}
        stock = ((item.get("cur") or {}).get("stock") or {})
        end = str(stock.get("EndDate", ""))
        shares, change = stock.get("HoldingShares"), stock.get("SharesChgQ")
        if (stock.get("code") == row["code"] and re.fullmatch(r"\d{8}", end)
                and end <= days[-1]["date"].replace("-", "")
                and isinstance(shares, (int, float)) and isinstance(change, (int, float))
                and math.isfinite(shares) and math.isfinite(change)):
            quarters.append({"code": row["code"], "name": row["name"],
                "end_date": f"{end[:4]}-{end[4:6]}-{end[6:]}", "shares": shares, "shares_change_q": change})
    return {"source": "fmdata.westock.tool_ranking.north_active_d", "classification": "live_snapshot_not_pit",
            "captured_at": datetime.now(timezone.utc).isoformat(), "days": days, "quarterly_holdings": quarters}


def main() -> None:
    from dotenv import load_dotenv
    load_dotenv('/data/fmdata/.env')
    from fmdata.recipe_fetcher import _WestockMcpClient
    client = _WestockMcpClient()
    ranking = json.loads(client.call("tool_ranking", {"metric": "north_active_d"}, timeout=45)[0])
    base = normalize(ranking)
    codes = ','.join(row['code'] for row in base['days'][-1]['top'])
    try:
        holdings = json.loads(client.call("data_north_holding", {"codes": codes}, timeout=45)[0])
    except Exception:
        holdings = {}
    result = normalize(ranking, holdings)
    output = Path('/data/fmdata/store/market/gvrm_north_activity.csv')
    output.parent.mkdir(parents=True, exist_ok=True)
    temp = output.with_name(f'.{output.name}.{os.getpid()}.tmp')
    try:
        with temp.open('w', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['date', 'payload'])
            writer.writeheader()
            writer.writerow({'date': result['days'][-1]['date'],
                             'payload': json.dumps(result, ensure_ascii=False, allow_nan=False)})
        os.replace(temp, output)
    finally:
        temp.unlink(missing_ok=True)
    print(f"published {len(result['days'])} complete daily rankings")


if __name__ == '__main__':
    import fcntl
    lock = open('/tmp/' + Path(__file__).stem + '.lock', 'w')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        main()
    except Exception as exc:
        print(f"fmdata north activity unavailable: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1) from exc
