"""Period-specific consolidated actuals. Never substitute forecasts or a neighbouring quarter."""

import math
from datetime import date
from fastapi import HTTPException
from . import stock_research as sr

INDICATORS = {
    "eps_basic": "eps",
    "eps_diluted": "diluted_eps",
    "q_eps": "q_eps",
    "roe": "roe",
    "roic": "roic",
    "roe_yoy": "roe_yoy",
    "bps": "bps",
    "weighted_avg_roe": "weighted_avg_roe",
    "revenue_yoy": "or_yoy",
    "net_profit_ded_yoy": "dt_netprofit_yoy",
    "eps_basic_yoy": "basic_eps_yoy",
}
GROUPS = {
    "利润表": (
        "revenue",
        "total_revenue",
        "operate_profit",
        "n_income",
        "n_income_attr_p",
        "net_profit_ded_nr",
        "basic_eps",
        "diluted_eps",
    ),
    "资产负债表": (
        "total_assets",
        "total_liab",
        "total_cur_assets",
        "total_cur_liab",
        "inventories",
        "accounts_receiv",
    ),
    "现金流量表": ("fcff", "n_cashflow_act", "n_cashflow_inv_act", "end_bal_cash"),
    "财务指标": ("roe", "weighted_avg_roe", "roic", "q_eps", "bps"),
}
FIELDS = {k: group for group, names in GROUPS.items() for k in names}
DEFAULT = "basic_eps,n_income_attr_p,total_revenue,total_assets,total_liab,n_cashflow_act,fcff"


def numeric(v):
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError, OverflowError):
        return None


def reconcile_income(frame, indicators, other):
    """Only compare the same issuer, period, publication date and measure."""
    result, checks = frame.copy(), {}
    if not result.index.is_unique:
        result = result.reset_index(drop=True)
    for key, alt, col, source, tol in (
        ("basic_eps", indicators, "eps", "gfclaw:fdm_indicator_core", 0.0001),
        ("diluted_eps", indicators, "diluted_eps", "gfclaw:fdm_indicator_core", 0.0001),
        ("n_income_attr_p", other, "归母净利润_元", "income_full", 1.0),
    ):
        if alt.empty or not {col, "end_date", "ann_date", "ts_code"}.issubset(
            alt.columns
        ):
            continue
        by_filing = {}
        for r in alt.to_dict("records"):
            k = (r["ts_code"], sr._norm_ymd(r["end_date"]), sr._norm_ymd(r["ann_date"]))
            v = numeric(r[col])
            if v is not None:
                by_filing.setdefault(k, set()).add(v)
        for i, r in result.iterrows():
            period, announced = sr._norm_ymd(r["end_date"]), sr._norm_ymd(r["ann_date"])
            options = by_filing.get((r["ts_code"], period, announced))
            if not period or not announced or not options:
                continue
            main = numeric(r.get(key))
            value = next(iter(options))
            conflict = len(options) != 1 or (
                main is not None
                and not math.isclose(main, value, rel_tol=1e-6, abs_tol=tol)
            )
            fill = main is None and not conflict
            if fill:
                result.at[i, key] = value
            checks[period + "." + key] = dict(
                source=source if fill else "gfclaw:fdm_income_core",
                compared_with=source,
                alternatives=sorted(options),
                filled=fill,
                conflict=conflict,
                available_date=announced,
            )
    return result, checks


def field_meta(key):
    if key in ("basic_eps", "diluted_eps", "q_eps", "bps"):
        unit = "CNY/share"
    elif key in ("roe", "roic", "weighted_avg_roe"):
        unit = "%"
    else:
        unit = "CNY"
    basis = (
        "point_in_time"
        if FIELDS[key] == "资产负债表" or key in ("bps", "end_bal_cash")
        else "single_quarter"
        if key == "q_eps"
        else "fiscal_ytd"
    )
    return dict(unit=unit, basis=basis)


def query(code, fields=DEFAULT, period=None, as_of=None, mode="research"):
    from . import consensus_query as q

    if mode not in ("research", "screening"):
        q.bad(
            "财报不具备严格历史版本证明，禁止 PIT 查询；请改用有可得日和修订证明的历史数据集"
        )
    names = [s.strip() for s in fields.split(",")]
    if len(set(names)) != len(names) or any(k not in FIELDS for k in names):
        raise HTTPException(
            422,
            detail=dict(error="invalid_or_duplicate_metric", allowed=sorted(FIELDS)),
        )
    cutoff = q.bounds(as_of, None, mode)[1]
    target = None
    if period is not None:
        p = q.parse_day(period)
        if p > cutoff or (p.month, p.day) not in ((3, 31), (6, 30), (9, 30), (12, 31)):
            q.bad("period 必须是截至查询日已结束的报告期末 YYYY-MM-DD")
        target = p.strftime("%Y%m%d")
    ts = q.identify(code, q.master())
    rec, _ = sr._lookup_stock_master(ts)
    if not rec or sr._listing_gate(rec, str(cutoff)):
        q.bad("标的不在可查询上市区间")
    raw = sr._sec_financials(ts, ts[:6], str(cutoff), periods=24)
    by_group = {}
    for group in {FIELDS[k] for k in names}:
        rows = raw.get(group)
        if not isinstance(rows, list):
            continue
        for row in rows:
            end = sr._norm_ymd(row.get("end_date"))
            if end and end[4:] in {"0331", "0630", "0930", "1231"}:
                by_group[group, end] = row
    if target is None:
        target = max((k[1] for k in by_group), default=None)
    output = {}
    for key in names:
        group = FIELDS[key]
        row = by_group.get((group, target), {})
        meta = raw.get("group_freshness", {}).get(group, {})
        check = raw.get("field_decisions", {}).get(f"{target}.{key}", {})
        source = check.get("source", meta.get("source"))
        val = numeric(row.get(key))
        reason = raw.get("source_issues", {}).get(group)
        if not row:
            reason = reason or (
                "no_matching_period" if meta.get("rows") else "no_eligible_statement"
            )
        elif check.get("conflict"):
            reason = "conflicting_values"
        elif val is None:
            reason = reason or "field_unavailable"
        elif not source or not (source.startswith("gfclaw:") or check.get("filled")):
            reason = "unverified_source"
        elif period is None and meta.get("stale"):
            reason = "stale_latest"
        output[key] = dict(
            recommended_value=None if reason else val,
            observed_value=val,
            source=source if row else None,
            available_date=sr._norm_ymd(row.get("ann_date")),
            missing_reason=reason,
            check=check or None,
            **field_meta(key),
        )
    missing = [k for k, x in output.items() if x["recommended_value"] is None]
    return dict(
        code=ts,
        kind="reported_actual",
        mode=mode,
        as_of=str(cutoff),
        period=date.fromisoformat(target).isoformat() if target else None,
        scope="consolidated",
        usable_for_backtest=False,
        lookback_years=5,
        status="ok"
        if not missing
        else "partial"
        if len(missing) < len(output)
        else "unavailable",
        missing_fields=missing,
        metrics=output,
    )
