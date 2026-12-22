"""Calendar-year A-share consensus. Never blend periods, ratios, proxy estimates or vintages."""

from __future__ import annotations

import math
import re
import threading
from datetime import date, timedelta

import pyarrow.dataset as ds

from fmdata import gfclaw_store as gf
from fmdata.eps_review import listed_eps, review, confirm, report_reference

ROLL = "ana_consensus_rolling_daily"
SNAP = "ana_consensus_snap"
EVENT = "ana_earning_forecast_event"
EM = "analyst_consensus"
THS = "consensus_detail"
MAX_DAYS = {ROLL: 7, EM: 14, THS: 14, SNAP: 30}
SPREAD = 0.05
# Keep concurrent scans under the service's 1.6 GiB cgroup limit.
_SCANS = threading.BoundedSemaphore(2)
COLUMNS = {
    ROLL: "sample_day benchmark_horizon_day source_updated_at rolling_type_tag eps_value net_profit_value revenue_value base_share_consensus_qty",
    SNAP: "sample_day horizon_day source_updated_at forecast_cycle_type institution_count eps_institution_count eps_mean eps_median eps_min eps_max eps_dispersion",
    EVENT: "forecast_day ingest_day horizon_day source_updated_at collected_at forecast_record_id research_org_label analyst_label consensus_eligible_flag eps_basic_forecast eps_calculated valid_until_day net_profit_forecast_amt research_org_id",
}


def day(value):
    try:
        return date.fromisoformat(str(value)[:10])
    except (ValueError, TypeError):
        return None


def number(value):
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (ValueError, TypeError, OverflowError):
        return None


def amount(value):
    m = re.fullmatch(
        r"([-+]?\d+(?:\.\d+)?)(亿|万)?元?", str(value).replace(",", "").strip()
    )
    if not m:
        return None
    return number(float(m[1]) * {"亿": 1e8, "万": 1e4, None: 1}[m[2]])


def months(start, end):
    cur = start.replace(day=1)
    while cur <= end:
        yield cur.strftime("%Y-%m")
        cur = (cur.replace(day=28) + timedelta(days=4)).replace(day=1)


class PartitionRows(list):
    """Partial coverage must not erase every other month in the window."""

    def __init__(self):
        super().__init__()
        self.missing = []


def load(name, ticker, start, end, historical):
    """Bound the scan, with explicit projection, update-time gate and no in-flight PIT partitions."""
    field = "ingest_day" if name == EVENT else "sample_day"
    root = gf.GFCLAW_ROOT / name
    if not root.is_dir():
        raise FileNotFoundError(name)
    import datetime as dt
    from zoneinfo import ZoneInfo

    current = dt.datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m")
    many = isinstance(ticker, (list, tuple))
    ids = ds.field("ticker_id")
    condition = (
        (ids.isin(ticker) if many else ids == ticker)
        & (ds.field(field) >= start)
        & (ds.field(field) <= end)
    )
    rows = PartitionRows()
    with _SCANS:
        for month in months(start, end):
            if historical and month >= current:
                continue
            part = root / ("period=" + month)
            paths = sorted(
                str(p) for p in part.glob("*.parquet") if not p.name.startswith("_")
            )
            if not paths:
                if month == current:
                    continue
                rows.missing.append(month)
                continue
            dataset = ds.dataset(paths, format="parquet")
            schema = dataset.schema.names
            batches = dataset.to_batches(
                filter=condition,
                columns=[
                    k
                    for k in COLUMNS[name].split()
                    if k
                    not in (
                        "base_share_consensus_qty",
                        "research_org_id",
                        "net_profit_forecast_amt",
                    )
                    or k in schema
                ]
                + ["ticker_id"],
                batch_size=8192,
                batch_readahead=1,
                fragment_readahead=1,
                use_threads=False,
            )
            for batch in batches:
                if batch.num_rows:
                    rows.extend(batch.to_pylist())
    return rows


def visible(row, asof, field="sample_day"):
    when, updated = day(row.get(field)), day(row.get("source_updated_at"))
    return bool(when and updated and when <= asof and updated <= asof)


def latest_by(rows, key, stamp):
    out = {}
    for row in rows:
        k = key(row)
        if k not in out or stamp(row) > stamp(out[k]):
            out[k] = row
    return out


def blank(row):
    return all(
        number(row.get(f)) is None
        for f in ("eps_value", "net_profit_value", "revenue_value")
    )


def annual(rows, cutoff, *, known_by=None):
    result = {}
    valid = []
    for r in rows:
        if (
            not visible(r, known_by or cutoff)
            or day(r["sample_day"]) > cutoff
            or (cutoff - day(r["sample_day"])).days > MAX_DAYS[ROLL]
        ):
            continue
        base = day(r.get("benchmark_horizon_day"))
        tag = r.get("rolling_type_tag")
        if (
            not base
            or base > day(r["sample_day"])
            or (base.month, base.day) != (12, 31)
        ):
            continue
        if tag not in ("FY1", "FY2", "FY3", "FTTM"):
            continue
        year = base.year + int(tag[-1]) if tag != "FTTM" else "FTTM"
        if year != "FTTM" and not cutoff.year - 1 <= year <= cutoff.year + 3:
            continue
        valid.append((year, r))
    dated = latest_by(
        valid,
        lambda pair: (pair[0], str(pair[1]["sample_day"])),
        lambda pair: str(pair[1]["source_updated_at"]),
    )
    for year, record in latest_by(
        (v for v in dated.values() if not blank(v[1])),
        lambda pair: pair[0],
        lambda pair: str(pair[1]["sample_day"]),
    ).items():
        r = record[1]
        result[year] = {
            "eps": number(r.get("eps_value")),
            "net_profit_cny": number(r.get("net_profit_value")),
            "revenue_cny": number(r.get("revenue_value")),
            "source": ROLL,
            "as_of": str(r["sample_day"]),
            "source_updated_at": str(r["source_updated_at"]),
            "basis": r["rolling_type_tag"],
            "base_period": str(r["benchmark_horizon_day"]),
        }
        obs = result[year]
        adj = listed_eps(
            r.get("ticker_id"), obs["eps"], r.get("base_share_consensus_qty")
        )
        if adj != obs["eps"]:
            obs.update(
                raw_eps_per_share=obs["eps"],
                eps=adj,
                eps_unit="CNY/CDR",
                cdr_per_share=10,
            )
    return result


def snapshots(rows, asof):
    valid = [
        r
        for r in rows
        if visible(r, asof)
        and day(r.get("horizon_day"))
        and str(r["horizon_day"]).endswith("-12-31")
        and r.get("forecast_cycle_type") is not None
        and 0 <= (asof - day(r["sample_day"])).days <= MAX_DAYS[SNAP]
    ]
    groups = latest_by(
        valid,
        lambda r: (r["horizon_day"], r["forecast_cycle_type"]),
        lambda r: (str(r["sample_day"]), str(r["source_updated_at"])),
    )
    result = []
    for r in groups.values():
        count = number(r.get("eps_institution_count"))
        if count is None:
            count = number(r.get("institution_count"))
        cycle_num = number(r["forecast_cycle_type"])
        cycle_int = int(cycle_num) if cycle_num is not None else None
        cycle_days, cycle_code, cycle_label = {
            263001000: (30, "30d", "近30天"),
            263002000: (90, "90d", "近90天"),
            263003000: (180, "180d", "近180天"),
            263004000: (180, "post_event_180d", "大事后180天"),
        }.get(cycle_int, (None, None, None))
        result.append(
            {
                "source": SNAP,
                "year": day(r["horizon_day"]).year,
                "as_of": str(r["sample_day"]),
                "cycle": cycle_num,
                "cycle_days": cycle_days,
                "cycle_code": cycle_code,
                "cycle_label": cycle_label,
                "is_primary_cycle": cycle_int == 263003000,
                "institutions": number(r.get("institution_count")),
                "eps_institutions": number(r.get("eps_institution_count")),
                "coverage": count,
                **{
                    k: number(r.get(k))
                    for k in (
                        "eps_mean",
                        "eps_median",
                        "eps_min",
                        "eps_max",
                        "eps_dispersion",
                    )
                },
            }
        )
    return sorted(result, key=lambda r: (r["year"], -(r["coverage"] or 0), r["as_of"]))


def reports(rows, asof, limit=12):
    eligible = [
        r
        for r in rows
        if visible(r, asof, "ingest_day")
        and r.get("forecast_record_id")
        and day(r.get("forecast_day"))
        and day(r["forecast_day"]) <= asof
        and day(r.get("collected_at"))
        and day(r["collected_at"]) <= asof
    ]
    by_id = latest_by(
        eligible,
        lambda r: r["forecast_record_id"],
        lambda r: str(r["source_updated_at"]),
    )
    out = []
    for r in sorted(by_id.values(), key=lambda r: str(r["forecast_day"]), reverse=True):
        if number(r.get("consensus_eligible_flag")) != 1 or not day(
            r.get("horizon_day")
        ):
            continue
        until = day(r.get("valid_until_day"))
        if until and until < asof:
            continue
        out.append(
            {
                "source": EVENT,
                "org": r.get("research_org_label"),
                "org_id": str(r.get("research_org_id") or ""),
                "profit_wan": number(r.get("net_profit_forecast_amt")),
                "analyst": r.get("analyst_label"),
                "forecast_day": str(r["forecast_day"]),
                "horizon_day": str(r["horizon_day"]),
                "source_updated_at": str(r["source_updated_at"]),
                "ingest_day": str(r["ingest_day"]),
                "eps_basic": number(r.get("eps_basic_forecast")),
                "eps_calculated": number(r.get("eps_calculated")),
            }
        )
    return out[:limit]


def group_reports(events):
    grouped = {}
    for e in events:
        key = (e["forecast_day"], e.get("org") or "", e.get("analyst") or "")
        entry = grouped.setdefault(
            key,
            {
                "source": e["source"],
                "org": e.get("org"),
                "analyst": e.get("analyst"),
                "forecast_day": e["forecast_day"],
                "source_updated_at": e["source_updated_at"],
                "ingest_day": e["ingest_day"],
                "forecasts": {},
            },
        )
        yr = str(e["horizon_day"])[:4]
        entry["forecasts"][yr] = {
            "eps_basic": e.get("eps_basic"),
            "eps_calculated": e.get("eps_calculated"),
        }
    return list(grouped.values())


def alternative(data, meta, source, asof, historical):
    if historical or meta.get("stale") or not isinstance(data, list):
        return {}
    cutoff = day(meta.get("data_cutoff"))
    if not cutoff or not 0 <= (asof - cutoff).days <= MAX_DAYS[source]:
        return {}
    base = dict(
        source=source,
        as_of=str(cutoff),
        basis="annual_mean",
        cutoff_source=meta.get("cutoff_source", "column"),
    )
    out = {}
    if source == EM:
        if len(data) != 1:  # ambiguous observations are not a consensus
            return {}
        row = data[0]
        for i in range(1, 5):
            year = number(row.get(f"YEAR{i}"))
            eps = number(row.get(f"EPS{i}"))
            if year and eps is not None and row.get(f"YEAR_MARK{i}") == "E":
                out[int(year)] = dict(
                    base, eps=eps, report_count=number(row.get("RATING_ORG_NUM"))
                )
    else:
        for row in data:
            metric = {
                "净利润(元)": "net_profit_cny",
                "营业收入(元)": "revenue_cny",
                "每股收益(元)": "eps",
            }.get(row.get("预测指标"))
            if not metric:
                continue
            for field, raw in row.items():
                m = re.fullmatch(r"预测(\d{4})-平均", field)
                value = amount(raw) if m else None
                if value is not None:
                    out.setdefault(int(m[1]), dict(base))[metric] = value
    return out


def choose(candidates, year, metric, warnings):
    values = [
        dict(
            value=c[metric],
            **{
                k: v
                for k, v in c.items()
                if k not in ("eps", "net_profit_cny", "revenue_cny")
            },
        )
        for c in candidates
        if c.get(metric) is not None
    ]
    if not values:
        return None
    selected = values[0]
    for other in values[1:]:
        base = selected["value"]
        delta = abs(other["value"] - base)
        ratio = delta / abs(base) if base else None
        if delta and (ratio is None or ratio >= SPREAD):
            warnings.append(
                dict(
                    year=year,
                    metric=metric,
                    source=selected["source"],
                    other=other["source"],
                    relative_gap=round(ratio, 6) if ratio is not None else None,
                )
            )
    if metric != "eps":
        for v in values:
            for k in ("raw_eps_per_share", "eps_unit", "cdr_per_share"):
                v.pop(k, None)
    return {**selected, "comparisons": values[1:]}


def resolve(ticker, asof, historical, legacy, *, frozen=None, pool=None):
    from fmdata.revisions import WINDOWS, rolling_changes

    if frozen is None:
        frozen = historical
    errors = {}

    def pull(name, days):
        try:
            if pool is not None and name in pool:
                return pool[name]
            rows = load(name, ticker, asof - timedelta(days=days), asof, frozen)
            if getattr(rows, "missing", None):
                errors[name] = "missing partitions: " + ",".join(rows.missing)
            return rows
        except Exception as exc:
            errors[name] = type(exc).__name__
            return []

    rolling = pull(ROLL, 104)
    main = annual(rolling, asof)
    fttm = main.pop("FTTM", None)
    empty_dates = sorted(
        {
            str(r["sample_day"])
            for r in rolling
            if r.get("rolling_type_tag") == "FTTM"
            and visible(r, asof)
            and (asof - day(r["sample_day"])).days <= MAX_DAYS[ROLL]
            and blank(r)
            and (not fttm or str(r["sample_day"]) > fttm["as_of"])
        }
    )
    snap = snapshots(pull(SNAP, 30), asof)
    all_events = reports(pull(EVENT, 179), asof, limit=None)
    events = [e for e in all_events if (asof - day(e["ingest_day"])).days <= 90][:12]
    shares = None
    basis_day = None
    if not historical and not frozen and main:
        from fmdata.stock_research import _read_small

        try:
            daily = _read_small("daily_basic")
            matched = daily.loc[daily["ts_code"] == ticker]
            if len(matched) == 1:
                basis_day = day(matched.iloc[0]["trade_date"])
                if basis_day and 0 <= (asof - basis_day).days <= 7:
                    shares = number(matched.iloc[0]["total_share"])
        except (OSError, KeyError, ValueError, TypeError):
            shares = None
    meta = legacy["group_freshness"]
    em = alternative(
        legacy.get("机构评级"), meta.get("机构评级", {}), EM, asof, historical
    )
    ths = alternative(
        legacy.get("一致预期明细"), meta.get("一致预期明细", {}), THS, asof, historical
    )
    years = set(main) | set(em) | set(ths)
    excluded = sum(not visible(r, asof) for r in rolling)
    unavailable = []
    coverage = {
        ROLL: len(main),
        EM: len(em),
        THS: len(ths),
        SNAP: len(snap),
        EVENT: len(events),
    }
    warnings, forecasts, changes = [], [], []
    for year in sorted(years):
        if not asof.year - 1 <= year <= asof.year + 3:
            continue
        candidates = [src[year] for src in (main, em, ths) if year in src]
        row = {"year": year}
        for metric in ("eps", "net_profit_cny", "revenue_cny"):
            row[metric] = choose(candidates, year, metric, warnings)
        if not any(row[k] for k in ("eps", "net_profit_cny", "revenue_cny")):
            continue
        row["eps_review"] = review(row["eps"], all_events, year, asof, shares, SPREAD)
        if row["eps_review"] and "report_check" in row["eps_review"]:
            row["eps_review"]["share_date"] = str(basis_day) if shares else None
            reference = report_reference(ticker, year, asof, shares) if shares else None
            confirm(row["eps_review"], reference, SPREAD)
        forecasts.append(row)
        selected = row["eps"]
        if not selected or selected["source"] != ROLL:
            continue
        for days in WINDOWS:
            when = day(selected["as_of"]) - timedelta(days=days)
            old = annual(rolling, when).get(year)
            if not old or old["eps"] is None:
                unavailable.append(
                    dict(
                        year=year,
                        window_days=days,
                        target_date=str(when),
                        reason="no fresh same-year EPS observable by target date",
                    )
                )
                continue
            diff = selected["value"] - old["eps"]
            eps_pct = round(100 * diff / old["eps"], 4) if old["eps"] > 0 else None
            rec = dict(
                source=ROLL,
                year=year,
                window_days=days,
                from_date=old["as_of"],
                to_date=selected["as_of"],
                from_eps=old["eps"],
                to_eps=selected["value"],
                change=round(diff, 6),
                change_pct=eps_pct,
            )
            sel_np = row.get("net_profit_cny")
            if (
                sel_np
                and sel_np["source"] == ROLL
                and sel_np["as_of"] == selected["as_of"]
                and old.get("net_profit_cny") is not None
            ):
                np_pct = (
                    round(
                        100 * (sel_np["value"] - old["net_profit_cny"]) / old["net_profit_cny"],
                        4,
                    )
                    if old["net_profit_cny"] > 0
                    else None
                )
                rec.update(
                    from_net_profit_cny=old["net_profit_cny"],
                    to_net_profit_cny=sel_np["value"],
                    net_profit_change_pct=np_pct,
                )
                if eps_pct is not None and np_pct is not None:
                    rec["share_dilution_flag"] = abs(eps_pct - np_pct) >= 2.0
            changes.append(rec)
    live = [
        row[m]
        for row in forecasts
        for m in ("eps", "net_profit_cny", "revenue_cny")
        if row[m]
    ]
    if fttm:
        live.append(fttm)
    return dict(
        revision_gaps=unavailable,
        rolling_revisions=rolling_changes(
            rolling, fttm, asof, show_restated=not frozen
        ),
        empty_fttm_dates=empty_dates,
        frozen_only=frozen,
        excluded_late_or_undated_rows=excluded,
        coverage=coverage,
        annual=forecasts,
        fttm=fttm,
        dispersion=snap,
        latest_reports=events,
        latest_reports_grouped=group_reports(events),
        latest_report_count=len(group_reports(events)),
        fallback_days=(asof - day(fttm["as_of"])).days if fttm else None,
        revisions=changes,
        divergence=warnings,
        divergence_threshold=SPREAD,
        source_errors=errors,
        primary_sources=sorted({v["source"] for v in live}),
        has_estimates=bool(live),
        oldest_selected=min((x["as_of"] for x in live), default=None),
        newest_selected=max((x["as_of"] for x in live), default=None),
        freshness_days=MAX_DAYS,
        mode="historical_frozen"
        if frozen
        else ("research" if historical else "current"),
        units={
            **(
                {
                    "latest_reports.eps": "source_native",
                    "dispersion.eps": "source_native",
                }
                if ticker == "689009.SH"
                else {}
            ),
            "eps": "CNY/CDR" if ticker == "689009.SH" else "CNY/share",
            "net_profit_cny": "CNY",
            "revenue_cny": "CNY",
        },
        historical_scope="按日末过滤预测日期和源更新时间，仅冻结模式排除当月未冻结分区。未重建历史入库版本，不能证明当时已入库。",
    )


def attach(ticker, asof, historical, out, **options):
    for rating in out.get("机构评级") or []:
        if (
            isinstance(rating, dict)
            and ticker.endswith(".BJ")
            and rating.get("SECUCODE") == ticker[:6] + ".SH"
        ):
            rating["SECUCODE"] = ticker
    data = resolve(ticker, asof, historical, out, **options)
    out.update(data)
    meta = out["group_freshness"]
    if not historical:
        eps = {
            str(row["year"]) + "预测每股收益": row["eps"]["value"]
            for row in data["annual"]
            if row["eps"]
        }
        if eps:
            out["EPS预测"] = [{"代码": ticker.split(".")[0], **eps}]
            dates = [r["eps"]["as_of"] for r in data["annual"] if r["eps"]]
            meta["EPS预测"] = {
                "data_cutoff": min(dates).replace("-", ""),
                "stale": False,
                "lag_days": (asof - day(min(dates))).days,
                "source_by_year": {
                    str(r["year"]): r["eps"]["source"]
                    for r in data["annual"]
                    if r["eps"]
                },
            }
        else:
            out["EPS预测"] = []
            meta["EPS预测"] = {
                "stale": True,
                "stale_reason": "no fresh EPS; legacy static EPS excluded",
            }
    if data["revisions"]:
        changes = data["revisions"]
        target = min(x["year"] for x in changes)
        points = {x["from_date"]: x["from_eps"] for x in changes if x["year"] == target}
        points.update(
            {x["to_date"]: x["to_eps"] for x in changes if x["year"] == target}
        )
        last = max(points)
        meta["EPS预期修正轨迹"] = {
            "data_cutoff": last.replace("-", ""),
            "stale": False,
            "lag_days": (asof - day(last)).days,
        }
        out["EPS预期修正轨迹"] = {
            **meta["EPS预期修正轨迹"],
            "year": target,
            "quarters": [str(target) + "Q4"] * len(points),
            "sample_days": sorted(points),
            "eps_mean": [points[k] for k in sorted(points)],
            "latest_report_date": last,
            "eps_mean_3q_change": None,
            "note": "同一预测财年的滚动EPS，分年度7/30/60/90日变动见revisions",
        }
    else:
        out["EPS预期修正轨迹"] = {
            "status": "unavailable",
            "stale": True,
            "eps_mean": [],
        }
        meta["EPS预期修正轨迹"] = {
            "stale": True,
            "stale_reason": "no comparable same-year observations",
        }
    out["data_cutoff"] = (
        data["oldest_selected"] or (data["fttm"] or {}).get("as_of", "")
    ).replace("-", "") or None
    out["stale_groups"] = [k for k, v in meta.items() if v.get("stale")]
    out["stale"] = not data["has_estimates"]
    out["partial"] = bool(
        data["empty_fttm_dates"]
        or not data["annual"]
        or not data["fttm"]
        or any(
            data["fttm"][m] is None for m in ("eps", "net_profit_cny", "revenue_cny")
        )
        or any(r.get("gap") for r in data["rolling_revisions"])
        or data["source_errors"]
        or data["revision_gaps"]
        or any(
            not row[k]
            for row in data["annual"]
            for k in ("eps", "net_profit_cny", "revenue_cny")
        )
    )
    if out["stale"]:
        out["stale_reason"] = (
            "No usable annual or rolling estimates. Do not use a proxy or extrapolate."
        )
    out["source_datasets"] = [ROLL, SNAP, EVENT] + ([] if historical else [EM, THS])
    out["selection_policy"] = (
        "年度EPS优先广发，再看东财和同花顺。利润与收入优先广发，再看同花顺。快照分周期列示，代理值和停更表不参与选取。"
    )
    out["excluded_datasets"] = [
        "analyst_eps_forecast",
        "consensus_history",
        "consensus_proxy",
    ]
    out["status"] = (
        "ok"
        if data["has_estimates"]
        else ("error" if data["source_errors"] else "empty")
    )
    out["note"] = (
        "优先使用 annual，按字段展示来源和日期。机构评级及一致预期明细为对照，FTTM单列。"
    )
    return out
