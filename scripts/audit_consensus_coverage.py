"""Read-only same-day cross-check against the projected Parquet source, with optional local HTTP probes."""

import argparse
import json
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from datetime import date

import pyarrow.dataset as ds

from fmdata import consensus as c
from fmdata.eps_review import listed_eps
from fmdata import consensus_query as q


def source(day):
    path = c.gf.GFCLAW_ROOT / c.ROLL / ("period=" + str(day)[:7])
    table = ds.dataset(str(path), format="parquet").to_table(
        columns=["ticker_id", *c.COLUMNS[c.ROLL].split()],
        filter=(ds.field("sample_day") == day)
        & ds.field("rolling_type_tag").isin(["FTTM", "FY1", "FY2", "FY3"]),
        use_threads=False,
    )
    grouped = defaultdict(list)
    for row in table.to_pylist():
        grouped[row["ticker_id"]].append(row)
    return grouped


def compare(raw, output, day, counts, http=False):
    for row in raw:
        tag = row["rolling_type_tag"]
        if str(row["source_updated_at"])[:10] > str(day):
            counts["later"] += 1
            continue
        if all(
            row.get(k) is None
            for k in ["eps_value", "net_profit_value", "revenue_value"]
        ):
            counts["blank"] += 1
            continue
        key = (
            "FTTM"
            if tag == "FTTM"
            else int(str(row["benchmark_horizon_day"])[:4]) + int(tag[-1])
        )
        item = output.get(key) or {}
        counts["expected"] += 1
        for attr, raw_key in [
            ("eps", "eps_value"),
            ("net_profit_cny", "net_profit_value"),
            ("revenue_cny", "revenue_value"),
        ]:
            if row[raw_key] is not None and c.number(row[raw_key]) is None:
                counts["invalid"] += 1
                continue
            if row[raw_key] is None:
                counts["null_field"] += 1
                continue
            obs = item.get(attr)
            nested = http and key != "FTTM"
            value = (obs or {}).get("value") if nested else obs
            stamp = (obs or {}).get("as_of") if nested else item.get("as_of")
            counts["checked"] += 1
            expected = (
                listed_eps(
                    row.get("ticker_id"),
                    row[raw_key],
                    row.get("base_share_consensus_qty"),
                )
                if attr == "eps"
                else row[raw_key]
            )
            if value is None:
                counts["missing"] += 1
            elif (
                c.number(value) is None
                or abs(value - expected) > 1e-6
                or stamp != str(day)
                or (obs if nested else item).get("source") != c.ROLL
            ):
                counts["different"] += 1


def main():
    p = argparse.ArgumentParser()
    p.add_argument("dates", nargs="+", type=date.fromisoformat)
    p.add_argument("--http", action="store_true")
    args = p.parse_args()
    total = Counter()
    for day in args.dates:
        grouped = source(day)
        counts = Counter(stocks=len(grouped))
        if args.http:
            sample = sorted(grouped)[:: max(1, len(grouped) // 30)][:30]
            sample += sorted(
                {
                    "300750.SZ",
                    "600519.SH",
                    "300608.SZ",
                    "000166.SZ",
                    "300308.SZ",
                    "688836.SH",
                    "920268.BJ",
                    "002594.SZ",
                    "000001.SZ",
                }
                - set(sample)
            )
            params = urllib.parse.urlencode(
                {"codes": ",".join(sample), "as_of": str(day)}
            )
            with urllib.request.urlopen(
                "http://127.0.0.1:1934/research/consensus/batch?" + params, timeout=55
            ) as f:
                items = json.load(f)["results"]
            assert [x["code"] for x in items] == sample
            for x in items:
                counts["requests"] += 1
                if x["status"] in {"delisted", "not_listed"}:
                    counts[x["status"]] += 1
                    continue
                counts["errors"] += len(x["source_errors"])
                out = {a["year"]: a for a in x["annual"]}
                out["FTTM"] = x.get("fttm")
                compare(grouped[x["code"]], out, day, counts, True)
        else:
            for rows in grouped.values():
                compare(rows, c.annual(rows, day), day, counts)
        total.update(counts)
        print(str(day), dict(counts), flush=True)
    print("total", dict(total))
    if not args.http:
        m = q.master()
        stocks = q.sr._read_small("stock_list")
        bad = 0
        for ts, name in zip(stocks.ts_code, stocks.name, strict=True):
            try:
                bad += int(q.symbols("查" + q.norm(name) + "的滚动一致预期", m) != [ts])
            except ValueError:
                bad += 1
        print("name checks", len(stocks), "failures", bad)
        assert not bad
    assert total["checked"] and not (
        total["invalid"] or total["missing"] or total["different"] or total["errors"]
    )


if __name__ == "__main__":
    main()
