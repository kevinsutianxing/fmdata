"""Resolve unmatched catalog entries against actual storage contracts."""

import csv
from pathlib import Path
from collections import Counter


def catalog_check(catalog, missing, registry, store):
    with Path(catalog).open(encoding="utf-8-sig", newline="") as stream:
        entries = {row["factor_id"]: row for row in csv.DictReader(stream)}
    headers, groups, routes = {}, Counter(), {}
    for fid in missing:
        meta = entries.get(fid, {})
        name = fid.partition(".")[2]
        kind = "unresolved"
        if fid.startswith("sw2.") and "__" in name:
            table = "sw_" + name.split("__")[0].lower()
            if table in {
                "sw_market_sentiment",
                "sw_sentiment_timing_daily",
                "sw_sentiment_timing_weekly",
            }:
                if table not in headers:
                    headers[table] = set()
                    path = Path(store) / registry.get(table, {}).get("file", "")
                    if path.is_file() and path.resolve().is_relative_to(
                        Path(store).resolve()
                    ):
                        with path.open(encoding="utf-8-sig", newline="") as stream:
                            reader = csv.DictReader(stream)
                            headers[table] = {
                                k
                                for row in reader
                                for k, v in row.items()
                                if v
                                and v.strip().lower()
                                not in ("", "nan", "null", "inf", "-inf")
                            }
                if name in headers[table] and "trade_date" in headers[table]:
                    kind = "timeseries"
                    routes[fid] = {"endpoint": "/data/" + table, "column": name}
        elif meta.get("source") == "cjpy" and meta.get("frequency") == "server":
            kind = "on_demand" if meta.get("format") == "query" else "no_query_contract"
        elif meta.get("source") == "htsc" and meta.get("format") == "snapshot":
            if not (Path(store) / "factors" / "htsc" / (name + ".parquet")).is_file():
                kind = "snapshot_absent"
        groups[kind] += 1
    return {"counts": dict(groups), "series": routes}


def summarize(path, registry, store, today):
    import json

    summary = json.loads(Path(path).read_text())
    report = catalog_check(
        Path(store) / "factors/factor_catalog.csv",
        summary["catalog"]["unmatched"],
        registry,
        store,
    )
    report["generated_at"] = summary.get("generated_at")
    report["outside_catalog"] = len(summary["catalog"]["data_not_in_catalog"])
    month = today.year * 12 + today.month
    report["recent_drops"] = []
    for row in summary["issues"]:
        stamp = str(row.get("period", "")).replace("-", "")[:6]
        if (
            row.get("code") != "COVERAGE_COLLAPSE"
            or len(stamp) != 6
            or not stamp.isdigit()
        ):
            continue
        if 0 <= month - int(stamp[:4]) * 12 - int(stamp[4:]) <= 1:
            report["recent_drops"].append(
                {k: row.get(k) for k in ("factor_id", "period", "ptype")}
            )
    return report
