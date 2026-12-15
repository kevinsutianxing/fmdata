"""Unified 5-tier dataset lifecycle classification for fmdata."""
from __future__ import annotations

import re
from typing import Any

LIFECYCLE_TIERS = ("active", "external", "frozen", "deprecated", "archived")

_CODE_PURE = re.compile(r"^\d{6}$")
_STATEMENT_BY_CODE = re.compile(r"^(income|balancesheet|cashflow|fina_indicator|comps_db)_\d{6}$")
_DATED_SNAPSHOT = re.compile(r"^[a-z0-9_]+_\d{8}$", re.IGNORECASE)
_MONTHLY_SNAPSHOT = re.compile(r"^[a-z0-9_]+_\d{6}$", re.IGNORECASE)
_TEMP_PREFIXES = ("_tmp_", "tmp_", "probe_", "_p_", "test_")
_TEMP_SUFFIXES = ("_test", "_probe")
_ARCHIVED_PREFIXES = ("distress_",)
_FROZEN_PREFIXES = ("equity_etf_",)
_FROZEN_NAMES = {"etf_master", "etf_monthly_aum"}

EXTERNAL_SOURCES = {"soochow_mcp", "htsc_mcp"}
_EXTERNAL_PREFIXES = ("citic_ai_",)
EXTERNAL_NO_FETCH_NAMES = {"moomoo_iv_history"}
EXTERNAL_NAMES = {
    "sw_tech_screen",
    "ashare_index_brief",
    "us_equity_kline_em",
    "cboe_iv_surface",
    "moomoo_iv_history",
    "gfclaw_warehouse",
    "consensus_factors",
    "cboe_historical",
    "dxy_index",
    "trading_calendar",
    "sw_market_sentiment",
    "sw_sentiment_timing_daily",
    "sw_sentiment_timing_weekly",
    "citic_ai_bonds",
    "citic_ai_credit",
    "citic_ai_series_long",
    "citic_ai_series_meta",
}

FREQ_MAX_AGE_DAYS = {
    "daily": 7,
    "weekly": 16,
    "monthly": 45,
    "quarterly": 120,
}
DEFAULT_EXTERNAL_MAX_AGE_DAYS = 30


def resolve_lifecycle(name: str, ds: dict[str, Any] | None = None, recipe: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return normalized lifecycle metadata for a dataset.

    Tiers:
      - active:     scheduled production dataset monitored for freshness
      - external:   produced outside /fetch (e.g. HK43 cron / dedicated cron)
      - frozen:     static/manual/research-frozen snapshot (integrity only)
      - deprecated: superseded or upstream discontinued (carries replaced_by)
      - archived:   historical dated slices, per-stock samples, legacy exports, probes
    """
    ds = ds or {}
    recipe = recipe or (ds.get("recipe") if isinstance(ds.get("recipe"), dict) else {}) or {}

    explicit = str(recipe.get("lifecycle") or ds.get("lifecycle") or "").strip().lower()
    replaced_by = recipe.get("replaced_by") or ds.get("replaced_by")
    reason = recipe.get("deprecated_reason") or recipe.get("retired") or ds.get("deprecated_reason")

    if explicit in LIFECYCLE_TIERS:
        tier = explicit
    elif recipe.get("retired") or replaced_by or recipe.get("deprecated_reason"):
        tier = "deprecated"
    elif (
        name.startswith(_TEMP_PREFIXES)
        or name.endswith(_TEMP_SUFFIXES)
        or name.startswith(_ARCHIVED_PREFIXES)
        or _CODE_PURE.match(name)
        or _STATEMENT_BY_CODE.match(name)
        or _DATED_SNAPSHOT.match(name)
        or _MONTHLY_SNAPSHOT.match(name)
        or str(ds.get("file") or "").startswith("research_export/")
    ):
        tier = "archived"
    elif (
        name in EXTERNAL_NAMES
        or name.startswith(_EXTERNAL_PREFIXES)
        or str(recipe.get("source") or ds.get("source") or "") in EXTERNAL_SOURCES
    ):
        tier = "external"
    elif (
        recipe.get("manual_only")
        or str(recipe.get("source") or ds.get("source") or "") == "static"
        or str(recipe.get("update_freq") or ds.get("update_freq") or "").lower() in ("manual", "static", "monthly_manual", "frozen")
        or name.startswith(_FROZEN_PREFIXES)
        or name in _FROZEN_NAMES
    ):
        tier = "frozen"
    elif recipe or str(ds.get("update_freq") or "").lower() in ("daily", "weekly", "monthly", "quarterly"):
        tier = "active"
    else:
        tier = "archived"

    meta: dict[str, Any] = {"lifecycle": tier}
    if replaced_by:
        meta["replaced_by"] = str(replaced_by)
    if reason:
        meta["reason"] = str(reason)
    if recipe.get("external_producer"):
        meta["external_producer"] = str(recipe["external_producer"])
    return meta


def can_fetch_on_demand(
    name: str,
    recipe: dict[str, Any] | None = None,
    ds: dict[str, Any] | None = None,
) -> tuple[bool, str, int]:
    """Check whether explicit on-demand ``POST /fetch/{name}`` is allowed.

    Blocks retired/deprecated recipes (410) and non-local/non-fetchable external or
    manual-only sources such as moomoo_iv_history, soochow_mcp, htsc_mcp, and static
    external feeds like citic_ai_* (409), while preserving on-demand fetch capability
    for allowlisted external cron recipes (e.g. cboe_historical, gfclaw_warehouse).
    """
    if not recipe:
        return False, f"no recipe for '{name}'", 404
    if recipe.get("retired"):
        return False, f"RETIRED: {recipe['retired']}", 410
    lc = resolve_lifecycle(name, ds, recipe)
    if lc["lifecycle"] == "deprecated":
        return False, f"DEPRECATED: {lc.get('reason') or name}", 410
    if recipe.get("manual_only"):
        return False, str(recipe["manual_only"]), 409
    source = str(recipe.get("source") or (ds or {}).get("source") or "").strip().lower()
    if source in EXTERNAL_SOURCES:
        return False, f"external source '{source}' is refreshed by dedicated cron; do not trigger /fetch", 409
    if name in EXTERNAL_NO_FETCH_NAMES:
        return False, f"{name} is produced externally and synced to local store; do not trigger local /fetch", 409
    if source == "static":
        return False, f"static dataset '{name}' cannot be refreshed via /fetch", 409
    return True, "", 200


def should_auto_fetch(
    name: str,
    recipe: dict[str, Any] | None = None,
    ds: dict[str, Any] | None = None,
) -> bool:
    """Return True iff batch auto-refresh (e.g. ``fetch_stale``) should touch this dataset."""
    if not recipe:
        return False
    ok, _, _ = can_fetch_on_demand(name, recipe, ds)
    if not ok:
        return False
    lc = resolve_lifecycle(name, ds, recipe)
    if lc["lifecycle"] != "active":
        return False
    freq = str(recipe.get("update_freq") or (ds or {}).get("update_freq") or "").strip().lower()
    if freq in ("on_demand", "ondemand", "manual", "static", "monthly_manual", "frozen"):
        return False
    return True


def max_age_days_for(
    tier: str,
    recipe: dict[str, Any] | None = None,
    ds: dict[str, Any] | None = None,
) -> float | None:
    """Resolve freshness SLA (days) for active/external monitoring in /health/data."""
    raw = (recipe or {}).get("max_age_days")
    if raw is None and isinstance(ds, dict):
        raw = ds.get("max_age_days")
    if raw is not None:
        try:
            return float(raw)
        except (TypeError, ValueError):
            pass
    freq = str((recipe or {}).get("update_freq") or (ds or {}).get("update_freq") or "").strip().lower()
    if freq in FREQ_MAX_AGE_DAYS:
        return float(FREQ_MAX_AGE_DAYS[freq])
    if tier == "external":
        return float(DEFAULT_EXTERNAL_MAX_AGE_DAYS)
    if tier == "active" and freq not in ("on_demand", "ondemand"):
        return float(DEFAULT_EXTERNAL_MAX_AGE_DAYS)
    return None
