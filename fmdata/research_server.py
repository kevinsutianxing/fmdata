"""Research API facade for fmdata.

The legacy fmdata application remains mounted at ``/`` for compatibility. New
research endpoints are authenticated, snapshot-first, and fail closed when
financial semantics are incomplete or conflicting.
"""

from __future__ import annotations

import hmac
import os
from datetime import date
from typing import Any

import pandas as pd
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from fmdata.research_snapshot import (
    SnapshotError,
    create_dataset_snapshot,
    load_snapshot_manifest,
    research_catalog,
    snapshot_file,
)
from fmdata.server import app as legacy_app

app = FastAPI(
    title="fmdata research API",
    version="1.0.0",
    description=(
        "Immutable, provenance-oriented financial data snapshots for research "
        "agents. Service output remains PENDING until an external gate validates it."
    ),
)


class SnapshotRequest(BaseModel):
    dataset: str = Field(min_length=1, max_length=128)
    as_of: date
    parameters: dict[str, Any] = Field(default_factory=dict)
    fields: list[str] = Field(default_factory=list)
    entity_ids: list[str] = Field(default_factory=list)
    start_date: date | None = None
    end_date: date | None = None
    expected_semantics: dict[str, Any] = Field(default_factory=dict)


class EntityResolveRequest(BaseModel):
    query: str = Field(min_length=1, max_length=128)
    as_of: date
    expected_name: str | None = Field(default=None, max_length=128)
    market_hint: str | None = Field(default=None, max_length=32)


def _configured_research_keys() -> list[str]:
    return [
        value
        for value in (
            os.environ.get("FMDATA_RESEARCH_KEY", ""),
            os.environ.get("FMDATA_ADMIN_KEY", ""),
        )
        if value
    ]


def require_research_key(
    x_research_key: str | None = Header(default=None, alias="X-Research-Key"),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> None:
    keys = _configured_research_keys()
    if not keys:
        raise HTTPException(
            status_code=503,
            detail={
                "error": "research_auth_not_configured",
                "message": "set FMDATA_RESEARCH_KEY or FMDATA_ADMIN_KEY",
            },
        )
    supplied = x_research_key or x_api_key or ""
    if not any(hmac.compare_digest(supplied, expected) for expected in keys):
        raise HTTPException(
            status_code=403,
            detail={"error": "forbidden", "message": "valid research key required"},
        )


def _model_dict(model: BaseModel) -> dict[str, Any]:
    if hasattr(model, "model_dump"):
        return model.model_dump(mode="json")
    return model.dict()


@app.get("/research/health")
def research_health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "fmdata",
        "contract": "research-snapshot-v1",
        "self_validation": False,
    }


@app.get("/research/catalog")
def get_research_catalog(
    _: None = Depends(require_research_key),
) -> dict[str, Any]:
    return research_catalog()


@app.post("/research/snapshots")
def create_research_snapshot(
    request: SnapshotRequest,
    _: None = Depends(require_research_key),
) -> dict[str, Any]:
    payload = _model_dict(request)
    try:
        manifest = create_dataset_snapshot(
            dataset=payload["dataset"],
            as_of=str(payload["as_of"]),
            parameters=payload.get("parameters"),
            fields=payload.get("fields"),
            entity_ids=payload.get("entity_ids"),
            start_date=str(payload["start_date"]) if payload.get("start_date") else None,
            end_date=str(payload["end_date"]) if payload.get("end_date") else None,
            expected_semantics=payload.get("expected_semantics"),
        )
    except SnapshotError as exc:
        raise HTTPException(
            status_code=422,
            detail={"status": "ERROR", "error": "snapshot_rejected", "message": str(exc)},
        ) from exc

    snapshot_id = manifest["snapshot_id"]
    response = dict(manifest)
    response["manifest_url"] = f"/research/snapshots/{snapshot_id}/manifest"
    response["data_url"] = f"/research/snapshots/{snapshot_id}/data"
    response["raw_data_url"] = f"/research/snapshots/{snapshot_id}/raw"
    return response


@app.get("/research/snapshots/{snapshot_id}/manifest")
def get_snapshot_manifest(
    snapshot_id: str,
    _: None = Depends(require_research_key),
) -> dict[str, Any]:
    try:
        return load_snapshot_manifest(snapshot_id)
    except SnapshotError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@app.get("/research/snapshots/{snapshot_id}/data")
def download_snapshot(
    snapshot_id: str,
    _: None = Depends(require_research_key),
):
    try:
        path = snapshot_file(snapshot_id, raw=False)
    except SnapshotError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return FileResponse(path, media_type="text/csv", filename=f"{snapshot_id}.csv")


@app.get("/research/snapshots/{snapshot_id}/raw")
def download_raw_snapshot(
    snapshot_id: str,
    _: None = Depends(require_research_key),
):
    try:
        path = snapshot_file(snapshot_id, raw=True)
    except SnapshotError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    return FileResponse(path, media_type="application/octet-stream", filename=path.name)


@app.post("/research/entities/resolve")
def resolve_financial_entity(
    request: EntityResolveRequest,
    _: None = Depends(require_research_key),
) -> dict[str, Any]:
    from fmdata.reference import stock_list

    payload = _model_dict(request)
    query = str(payload["query"]).strip()
    expected_name = payload.get("expected_name")
    as_of = str(payload["as_of"])

    frame = stock_list().copy()
    if frame.empty:
        return {
            "status": "ERROR",
            "query": query,
            "as_of": as_of,
            "message": "stock reference dataset is empty",
        }

    for column in ("ts_code", "symbol", "name"):
        if column in frame.columns:
            frame[column] = frame[column].astype(str)

    upper_query = query.upper()
    exact = pd.DataFrame()
    if "ts_code" in frame.columns:
        exact = frame[frame["ts_code"].str.upper() == upper_query]
    if exact.empty and "symbol" in frame.columns:
        symbol = query.split(".")[0]
        exact = frame[frame["symbol"].str.zfill(6) == symbol.zfill(6)]
    if exact.empty and "name" in frame.columns:
        exact = frame[frame["name"] == query]
    if exact.empty and "name" in frame.columns:
        exact = frame[frame["name"].str.contains(query, regex=False, na=False)]

    if exact.empty:
        return {
            "status": "NOT_FOUND",
            "query": query,
            "as_of": as_of,
            "candidates": [],
        }

    candidates = []
    for _, row in exact.head(20).iterrows():
        candidate = {
            "entity_id": f"cn-security:{row.get('ts_code', row.get('symbol', ''))}",
            "ts_code": row.get("ts_code"),
            "symbol": row.get("symbol"),
            "name": row.get("name"),
            "market": row.get("market"),
            "industry": row.get("industry"),
            "effective_start": row.get("list_date"),
            "effective_end": row.get("delist_date"),
        }
        candidates.append(candidate)

    if len(candidates) > 1:
        return {
            "status": "CONFLICTED",
            "query": query,
            "as_of": as_of,
            "candidates": candidates,
            "limitations": ["multiple reference matches; no best-guess mapping applied"],
        }

    selected = candidates[0]
    if expected_name and str(selected.get("name")) != str(expected_name):
        return {
            "status": "CONFLICTED",
            "query": query,
            "as_of": as_of,
            "selected": selected,
            "message": (
                f"code/name mismatch: expected {expected_name!r}, "
                f"reference says {selected.get('name')!r}"
            ),
        }

    limitations = [
        "current stock_list is built from list_status=L; delisted and historical symbol mappings are incomplete"
    ]
    return {
        "status": "PARTIAL",
        "query": query,
        "as_of": as_of,
        "selected": selected,
        "mapping_confidence": 1.0,
        "limitations": limitations,
        "validation_status": "PENDING",
    }


# ── 个股深度研究 fan-out (2026-09-21) ──────────────────────────────────
# 跨数据集单股全景: server 端按 code 过滤后返回, 调用方永不接触全表.
# 无 research key (与 /data 一致的开 localhost 姿态; 不新增暴露面).


def checked_query(request: Request):
    # FastAPI normally ignores unknown parameters, even misspelled PIT controls.
    from inspect import signature
    valid = set(signature(request.scope["endpoint"]).parameters)
    args = request.query_params
    if set(args) - valid or len(args.multi_items()) != len(set(args)):
        raise HTTPException(422, "unknown or duplicate query parameter")


@app.get("/research/actuals/{code}", dependencies=[Depends(checked_query)])
def financial_actuals(code: str, fields: str | None = None, period: str | None = None,
                      as_of: str | None = None, mode: str = "research"):
    """Reported consolidated metrics. Exact fiscal period, no estimate substitution."""
    from fmdata import actuals
    return actuals.query(code, actuals.DEFAULT if fields is None else fields, period, as_of, mode)


@app.get("/research/stock/{code}", dependencies=[Depends(checked_query)])
def stock_deep_research(
    code: str,
    sections: str | None = None,
    as_of: str | None = None,
    mode: str = "research",
) -> dict[str, Any]:
    import json

    import numpy as np

    from fmdata.stock_research import SECTION_ORDER, build_stock_report

    wanted = [s.strip() for s in sections.split(",") if s.strip()] if sections else None
    unknown = [s for s in (wanted or []) if s not in SECTION_ORDER]
    from fmdata import consensus_query as cq
    if unknown or (sections is not None and not wanted):
        raise HTTPException(
            status_code=422,
            detail={
                "error": "invalid_sections",
                "unknown": unknown,
                "allowed": list(SECTION_ORDER),
            },
        )
    if mode != "research" and wanted != ["consensus"]:
        cq.bad("此模式仅支持 sections=consensus，其他模块没有统一的回测或筛选依据")
    cutoff = cq.bounds(as_of, None, mode)[1]
    code = cq.identify(code, cq.master())
    report = build_stock_report(code, wanted, str(cutoff), mode=mode)
    report.update(query_mode=mode, usable_for_backtest=False)
    if report.get("status") in {"not_found", "error"}:
        raise HTTPException(status_code=404, detail=report)

    def _np_safe(obj):  # pandas/numpy 标量 → 原生类型, 防 Pydantic 序列化 500
        if isinstance(obj, np.integer):
            return int(obj)
        if isinstance(obj, np.floating):
            return float(obj) if np.isfinite(obj) else None
        return str(obj)

    return json.loads(json.dumps(report, ensure_ascii=False, default=_np_safe))


@app.get("/ask", dependencies=[Depends(checked_query)])
@app.get("/research/consensus/ask", dependencies=[Depends(checked_query)])
def ask_fmdata(q: str | None = None, mode: str | None = None, as_of: str | None = None,
               start: str | None = None) -> dict[str, Any]:
    """中文问句，例如「查宁德时代和比亚迪近30天滚动一致预期」。"""
    if q is None:
        from fastapi.responses import HTMLResponse
        from fmdata.ask_page import PAGE
        return HTMLResponse(PAGE)
    from fmdata.consensus_query import ask
    return ask(q, mode, as_of, start)


@app.get("/research/consensus/batch", dependencies=[Depends(checked_query)])
def consensus_batch(codes: str, as_of: str | None = None, start: str | None = None,
                    mode: str = "research") -> dict[str, Any]:
    """股票池一致预期。用逗号分隔名称或股票代码。"""
    from fmdata.consensus_query import basket
    return basket(codes, as_of, start, mode)


@app.get("/research/consensus/{code}/series", dependencies=[Depends(checked_query)])
def consensus_series(code: str, start: str | None = None, end: str | None = None,
                     mode: str = "research") -> dict[str, Any]:
    """指定起止日的逐日 FTTM。默认最近30个自然日。"""
    from datetime import timedelta
    from fmdata import consensus_query as cq
    cutoff = cq.bounds(end, start, mode)[1]
    first = start or str(cutoff - timedelta(days=29))
    return cq.lookup([cq.identify(code, cq.master())], str(cutoff), first, mode)[0]


@app.get("/research/consensus/{code}", dependencies=[Depends(checked_query)])
def stock_consensus(code: str, as_of: str | None = None, mode: str = "research",
                    include_legacy: bool = True) -> dict[str, Any]:
    """A股年度、FTTM 及预期修正，日常查询允许未冻结月份。回测显式用 mode=pit。"""
    from fmdata import consensus_query as cq
    return cq.lookup([cq.identify(code, cq.master())], as_of, mode=mode, full=True,
                     include_legacy=include_legacy)[0]


# ── gfclaw COS 数仓查询 (2026-11-15) ──────────────────────────────────
# 91 表 Parquet 数仓(本地 /data/gfclaw), 与 /data 同姿态: localhost 免 key。
# PIT: frozen_only=true 只读历史分区，仍需独立验证可得时间与版本。当前月
# 每日重刷禁入回测终值。清单 /gfclaw/tables, 字段中文含义随字典同步。


@app.get("/gfclaw/tables")
def gfclaw_tables(table: str | None = None) -> dict[str, Any]:
    from fmdata import gfclaw_store

    rows = gfclaw_store.tables_detail()
    if table:
        rows = [r for r in rows if r["table"] == table]
        if not rows:
            raise HTTPException(status_code=404, detail={"error": f"no such table: {table}"})
    return {
        "count": len(rows),
        "root": str(gfclaw_store.GFCLAW_ROOT),
        "query_hint": "/gfclaw/query?table=eq_quote_daily&start=2024-01-01&end=2024-02-01&frozen_only=true",
        "tables": rows,
    }


@app.get("/gfclaw/query", dependencies=[Depends(checked_query)])
def gfclaw_query(
    table: str,
    start: str | None = None,
    end: str | None = None,
    ticker_id: str | None = None,
    columns: str | None = None,
    frozen_only: bool = False,
    limit: int = 1000,
    date_col: str | None = None,
) -> dict[str, Any]:
    import json

    from fmdata import gfclaw_store

    if table == "ana_consensus_rolling_daily" and ticker_id:
        from fmdata.consensus_query import identify, master
        ticker_id = identify(ticker_id, master())
    if columns is not None and any(not c.strip() for c in columns.split(",")):
        raise HTTPException(422, "empty column")
    cols = [c.strip() for c in columns.split(",")] if columns else None
    try:
        result = gfclaw_store.query(
            table, columns=cols, start=start, end=end, ticker_id=ticker_id,
            frozen_only=frozen_only, limit=limit, date_col=date_col,
        )
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail={"error": str(e)})
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    return json.loads(json.dumps(result, ensure_ascii=False, default=str))


# Preserve all existing fmdata routes. Research routes are registered first so
# the root mount cannot shadow them.
app.mount("/", legacy_app)


def custom_openapi() -> dict[str, Any]:
    if app.openapi_schema:
        return app.openapi_schema
    from fastapi.openapi.utils import get_openapi

    schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description,
        routes=app.routes,
    )
    legacy_schema = legacy_app.openapi()
    merged_paths = {
        p: dict(methods) if isinstance(methods, dict) else methods
        for p, methods in legacy_schema.get("paths", {}).items()
    }
    for p, methods in schema.get("paths", {}).items():
        if p in merged_paths and isinstance(merged_paths[p], dict) and isinstance(methods, dict):
            merged_paths[p].update(methods)
        else:
            merged_paths[p] = methods
    schema["paths"] = merged_paths

    legacy_components = legacy_schema.get("components", {})
    if legacy_components:
        components = schema.setdefault("components", {})
        for comp_key, comp_vals in legacy_components.items():
            if isinstance(comp_vals, dict):
                merged_comp = dict(comp_vals)
                merged_comp.update(components.get(comp_key, {}))
                components[comp_key] = merged_comp
    app.openapi_schema = schema
    return app.openapi_schema


app.openapi = custom_openapi
