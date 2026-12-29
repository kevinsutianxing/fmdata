"""FastAPI HTTP server for fmdata."""
import json
import logging
import math
from functools import lru_cache
import os
import re
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Query, Request, HTTPException
from fastapi.responses import JSONResponse

from fmdata import config
from fmdata.registry import InvalidRecipe, get_dataset as dataset_meta, list_datasets, load_recipe, load_all_recipes

logger = logging.getLogger("fmdata.server")
app = FastAPI(title="fmdata", version="0.3.0")


@app.exception_handler(InvalidRecipe)
async def invalid_yaml(request, exc):
    return JSONResponse(status_code=422, content={"error": str(exc)})


@app.get("/factor-results/{query_id}")
def factor_result(query_id: str, request: Request):
    import re
    import time
    from fastapi.responses import FileResponse
    from fmdata.config import STORE_DIR
    err = _check_admin_key(request)
    if err:
        return err
    if not re.fullmatch("[0-9a-f]{32}", query_id):
        raise HTTPException(422, "invalid query_id")
    path = STORE_DIR / "factors/.queries" / (query_id + ".csv")
    if not path.is_file() or path.stat().st_mtime < time.time() - 86400:
        raise HTTPException(404, "unknown or expired query_id")
    return FileResponse(path, media_type="text/csv", headers={"Cache-Control": "no-store"})



# Admin API key for mutating endpoints (source: agent/remote)
ADMIN_KEY = os.environ.get("FMDATA_ADMIN_KEY", "")

# Recipe name validation: only alphanumeric, underscore, hyphen
RECIPE_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")

# 2026-12-18 fmguard: 目录型数据集白名单。只有 sw_ml_vit 放行, 且只读其静态
# recipe 确定的固定 coverage.csv(与 build_factor_catalog.py 同一路径)——不提供
# 任意路径/文件参数, 不泛化成"读目录里任何文件"; 其余目录型数据集维持 404。
_DIR_FIXED_FILES = {
    "sw_ml_vit": "factors/sw_ml_vit/coverage.csv",
}
# 目录型数据集的正确访问端点: catalog/search 不再指向失效的 /data/{name} 通用接口。
_ENDPOINT_OVERRIDES = {
    "stock_fina": "/market/fundamentals",
}
# Pin each approved external link to a store, key, relative path and real target.
_PRODUCTION_STORE_REAL = os.environ.get("FMDATA_TRUSTED_STORE", "/data/fmdata/store")


def _trusted_links():
    """Host-specific targets stay outside version control. Fail closed without a policy."""
    path = Path(os.environ.get("FMDATA_LINK_POLICY") or Path.home()/".config/fmdata/external-links.json")
    try:
        with path.open() as f:
            st = os.fstat(f.fileno())
            if st.st_uid not in (0,os.geteuid()) or st.st_mode & 0o022:
                return {}, None
            data = json.load(f)
        report = data.get("report_directory")
        links = {k:v for k,v in data["links"].items()
                 if isinstance(v,dict) and isinstance(v.get("file"),str)
                 and isinstance(v.get("real"),str) and Path(v["real"]).is_absolute()}
        return links, Path(report) if report and Path(report).is_absolute() else None
    except (ValueError, OSError, KeyError, AttributeError, TypeError):
        return {}, None


_EXTERNAL_SYMLINKS, _REPORT_DIRECTORY = _trusted_links()


def _within_store(p, store_real):
    """路径 realpath 必须落在 store 内(软链逃逸防护的containment判断)。"""
    rp = os.path.realpath(p)
    return rp == store_real or rp.startswith(store_real + os.sep)

SAFE_SOURCES = {"tushare", "akshare", "eastmoney_mx", "sw_mcp", "westock_mcp"}
DANGEROUS_SOURCES = {"agent", "remote"}


def _check_admin_key(request: Request) -> Optional[JSONResponse]:
    """Return error response if admin key is required but missing/invalid."""
    if not ADMIN_KEY:
        return JSONResponse(status_code=503, content={
            "error": "admin_not_configured",
            "message": "FMDATA_ADMIN_KEY not set — admin operations disabled",
        })
    provided = request.headers.get("X-API-Key", "")
    if provided != ADMIN_KEY:
        return JSONResponse(status_code=403, content={
            "error": "forbidden",
            "message": "valid X-API-Key required for this operation",
        })
    return None


def _sanitize(obj):
    """Replace NaN/Inf with None for JSON serialization."""
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    if isinstance(obj, dict):
        return {k: _sanitize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize(v) for v in obj]
    return obj


def _df_to_json(df, order_col=None, order="asc", extra_meta=None, allow_oversize=False):
    """Convert DataFrame to JSON-serializable dict with optional sorting and metadata.

    2026-09-17 big-table guard: to_dict(orient="records") on a multi-million-row frame
    balloons RSS 5-10x (537MB daily_basic.csv -> ~3GB peak) and OOM-freezes the 3.6G host
    (4 global OOM kills Sep 16-17). Serializing >_MAX_JSON_ROWS without allow_oversize
    now returns 413 with remedies instead of nuking the box.
    """
    _MAX_JSON_ROWS = 200_000
    _MAX_JSON_CELLS = 10_000_000  # wide pivots (e.g. daily_matrix) slip past a row-only check
    if df is None or df.empty:
        result = {"rows": 0, "data": []}
        if extra_meta:
            result.update(extra_meta)
        return result

    if not allow_oversize and (len(df) > _MAX_JSON_ROWS or df.size > _MAX_JSON_CELLS):
        return JSONResponse(status_code=413, content={
            "error": "result_too_large",
            "rows": int(len(df)),
            "cols": int(df.shape[1]),
            "max_rows": _MAX_JSON_ROWS,
            "max_cells": _MAX_JSON_CELLS,
            "message": (
                f"result has {len(df)} rows; serializing it in-process would exhaust host memory. "
                "Use ?limit=N (head rows), a filtered/parameterized endpoint, or read the CSV/"
                "parquet directly from ~/fmdata/store/ (file path in /catalog)."
            ),
        })

    # Sort if requested
    if order_col and order_col in df.columns:
        ascending = order == "asc"
        df = df.sort_values(order_col, ascending=ascending).reset_index(drop=True)

    data = df.to_dict(orient="records")
    result = {"rows": len(df), "data": _sanitize(data)}

    # Add date range metadata if order_col exists
    if order_col and order_col in df.columns:
        col = df[order_col]
        result["order"] = order
        result["date_col"] = order_col
        result["date_range"] = [str(col.iloc[0]), str(col.iloc[-1])]

    if extra_meta:
        result.update(extra_meta)

    return result


# ---- Status ----

@app.get("/status")
def get_status(summary: bool = False):
    """Get status of all datasets."""
    datasets, _ = _discovery(keep_missing=True)
    if summary:
        data = {
            name: {
                "rows": ds.get("rows", 0),
                "last_updated": ds.get("last_updated"),
                "category": ds.get("category", ""),
                "has_recipe": "recipe" in ds,
                "available": ds.get("available"),
                "rows_status": ds.get("rows_status"),
                "latest_observation": ds.get("latest_observation"),
            }
            for name, ds in datasets.items()
        }
        data["_verification"] = {
            "validate_endpoint": "GET /validate?codes=XXX",
            "validate_first_param": "Add &validate_first=true to any data endpoint",
            "rule": "Call /validate BEFORE any stock/industry/index data task. valid=true required.",
        }
        return data
    return datasets


@app.get("/status/{dataset}")
def get_dataset_status(dataset: str):
    """Get status of a specific dataset."""
    datasets, _ = _discovery(keep_missing=True, only=dataset)
    ds = datasets.get(dataset)
    if not ds:
        return JSONResponse(status_code=404, content={"error": f"dataset {dataset} not found"})
    return ds


# ---- Catalog (agent-friendly discovery) ----
# /catalog: curated view — ~130 named datasets, not 13k code-split copies.
# /search: fuzzy find by name / alias / category.

import re as _re

# Patterns considered "noise" (auto-split copies) in the default catalog view.
_CODE_PURE = _re.compile(r"^\d{6}$")                       # 000001 (fund nav per code)
_STATEMENT_BY_CODE = _re.compile(r"^(income|balancesheet|cashflow|fina_indicator|comps_db)_\d{6}$")
_DATED_SNAPSHOT = _re.compile(r"^[a-z_]+_\d{8}$", _re.IGNORECASE)   # cninfo_ratings_20210129
_MONTHLY_SNAPSHOT = _re.compile(r"^[a-z_]+_\d{6}$", _re.IGNORECASE) # xxx_202101


def _classify_dataset(name: str) -> str:
    if _CODE_PURE.match(name):
        return "code_split"
    if _STATEMENT_BY_CODE.match(name):
        return "statement_by_code"
    if _DATED_SNAPSHOT.match(name):
        return "dated_snapshot"
    if _MONTHLY_SNAPSHOT.match(name):
        return "monthly_snapshot"
    return "named"


def _resolve_data_path(name: str, ds: dict, store_dir):
    """GET /data/{name} 与 /catalog、/search 的 available 共用的文件定位（单一口径，
    2026-12-18 fmguard：目录 available 与 GET 结果一致）。
    目录白名单数据集只认 store 内固定文件；其余按 registry 的 file 再退探测候选；
    只接受文件。解析结果 realpath 必须仍在 store 内（registry 的 file / 候选路径带
    `..` 或软链指到 store 外的一律不认，杜绝软链接逃逸）——例外仅限
    _EXTERNAL_SYMLINKS 三元组白名单(生产 store + name + file 相对路径 + 精确
    realpath 全部相符的合法外部软链)。"""
    store_real = os.path.realpath(store_dir)

    def _external_ok(p):
        if store_real != _PRODUCTION_STORE_REAL:
            return False
        entry = _EXTERNAL_SYMLINKS.get(name)
        if not entry:
            return False
        if str(ds.get("file") or "") != entry["file"] or p != Path(store_dir)/entry["file"]:
            return False
        return os.path.realpath(p) == entry["real"]

    if name in _DIR_FIXED_FILES:
        fixed = Path(store_dir) / _DIR_FIXED_FILES[name]
        return fixed if fixed.is_file() and _within_store(fixed, store_real) else None
    candidates = [
        Path(store_dir) / (ds.get("file") or ""),
        Path(store_dir) / f"{ds.get('category','')}/{name}.csv",
        Path(store_dir) / f"market/{name}.csv",
        Path(store_dir) / f"macro/{name}.csv",
        Path(store_dir) / f"overseas/{name}.csv",
    ]
    for c in candidates:
        if c.exists() and not c.is_dir() and (_within_store(c, store_real) or _external_ok(c)):
            return c
    return None


def _override_endpoint_available(name: str, store_dir) -> bool:
    """端点覆盖型数据集(如 stock_fina→/market/fundamentals)的 available 口径:
    按专用端点实际读的数据文件判断, 不再与失效的 /data/{name} 挂钩。"""
    if name == "stock_fina":
        return any((Path(store_dir) / "fundamentals/stock_fina").glob("fina_*.csv"))
    return False


def _catalog_entry(name: str, ds: dict, recipes: dict) -> dict:
    from fmdata.lifecycle import can_fetch_on_demand, resolve_lifecycle
    recipe = recipes.get(name, {})
    lc = resolve_lifecycle(name, ds, recipe)
    fetchable, _, _ = can_fetch_on_demand(name, recipe or None, ds)
    entry = {
        "name": name,
        "description": recipe.get("description") or ds.get("description", ""),
        "category": ds.get("category", recipe.get("category", "")),
        "rows": ds.get("rows", 0),
        "last_updated": ds.get("last_updated"),
        "has_recipe": bool(recipe),
        "update_freq": recipe.get("update_freq", ""),
        "fetch_method": _method(recipe, lc=lc, name=name, ds=ds),
        "fetchable": fetchable,
        "lifecycle": lc["lifecycle"],
        "available": ds.get("available"),
        "rows_status": ds.get("rows_status"),
        "file_updated_at": ds.get("file_updated_at"),
        "latest_observation": ds.get("latest_observation"),
        "endpoint": _ENDPOINT_OVERRIDES.get(name, f"/data/{name}"),
    }
    if lc.get("replaced_by"):
        entry["replaced_by"] = lc["replaced_by"]
    if lc.get("external_producer"):
        entry["external_producer"] = lc["external_producer"]
    return entry


@app.get("/catalog")
def get_catalog(
    category: Optional[str] = Query(None, description="按类别筛选: market/macro/reference/fundamentals/overseas/factors/strategy"),
    include: Optional[str] = Query(None, description="展开默认隐藏的分组: dated/monthly/statement/code_split/all"),
    q: Optional[str] = Query(None, description="子串过滤（大小写不敏感，匹配 name/description）"),
):
    """Curated dataset catalog for agent discovery.

    Default view: ~130 named datasets (excludes 13k code-split copies and
    date-stamped snapshots). Use ?include=all to see everything, or
    ?include=dated to layer in a specific group.

    No auth — agents should be able to browse data without a key.
    """
    datasets, recipes = _discovery()
    include_set = set((include or "").split(",")) if include else set()

    groups = {"named": [], "statement_by_code": [], "dated_snapshot": [], "monthly_snapshot": [], "code_split": []}
    for name, ds in datasets.items():
        cls = _classify_dataset(name)
        if cls == "named" or cls in include_set or "all" in include_set:
            groups[cls].append(name)

    # Build entries
    entries = []
    for cls, names in groups.items():
        if not names:
            continue
        if cls == "code_split" and len(names) > 200 and "all" not in include_set:
            # Never dump 13k code-splits individually; summarize
            continue
        for name in sorted(names):
            entries.append(_catalog_entry(name, datasets[name], recipes))

    # Optional filters
    if category:
        entries = [e for e in entries if e["category"] == category]
    if q:
        ql = q.lower()
        entries = [e for e in entries if ql in e["name"].lower() or ql in (e["description"] or "").lower()]

    entries.sort(key=lambda e: (e["lifecycle"] not in ("active", "external"),
                                not e["available"], e["name"]))
    by_cat = {}
    for e in entries:
        by_cat.setdefault(e["category"] or "other", []).append(e["name"])

    return {
        "count": len(entries),
        "total_in_fmdata": len(datasets),
        "note": (
            "Default view shows named datasets only. 13k+ code-split copies "
            "(fund navs, per-code statements) are hidden — use ?include=code_split "
            "or ?include=all to see them."
        ),
        "categories": {c: len(v) for c, v in sorted(by_cat.items())},
        "datasets": {e["name"]: e for e in entries},
    }


@app.get("/search")
def search_datasets(
    q: str = Query(..., description="搜索词（中英文，匹配数据集名/描述/类别）"),
):
    """Fuzzy search across all datasets by name / description / category.

    Returns ranked matches with the endpoint + how to fetch. Designed for
    agents that don't know whether a metric is called 'cpi' or 'consumer_price'.
    """
    if not q.strip():
        return JSONResponse(status_code=400, content={"error": "q 参数不能为空"})

    datasets, recipes = _discovery()
    ql = q.strip().lower()
    from fmdata.lifecycle import resolve_lifecycle
    aliases = {"沪深300权重": "index_weight_000300_full",
               "沪深300成分股": "index_weight_000300_full", "沪深300成分权重": "index_weight_000300_full",
               "中证500权重": "index_weight_000905_full", "中证1000权重": "index_weight_000852_full",
               "北向资金": "north_money", "市盈率": "daily_basic", "市净率": "daily_basic",
               "股息率": "daily_basic", "个股行情": "daily_matrix",
               "日线": "daily_matrix", "daily": "daily_matrix"}
    key = _re.sub(r"\s+", "", ql)

    # Score every dataset (incl. code-splits — search should find them)
    scored = []
    for name, ds in datasets.items():
        recipe = recipes.get(name, {})
        desc = (recipe.get("description") or ds.get("description") or "")
        cat = ds.get("category", recipe.get("category", ""))
        haystack = f"{name} {desc} {cat}".lower()

        alias = aliases.get(key) == name
        if not alias and ql not in haystack:
            continue

        # Rank: exact name > name prefix > description > category
        score = 0
        if name.lower() == ql:
            score = 100
        elif name.lower().startswith(ql):
            score = 80
        elif ql in name.lower():
            score = 60
        elif ql in desc.lower():
            score = 40
        else:
            score = 10

        # Penalize code-split noise so named datasets surface first
        if _classify_dataset(name) != "named":
            score -= 20

        if alias:
            score = 105
        if resolve_lifecycle(name, ds, recipe)["lifecycle"] not in ("active","external"):
            score -= 150
        if not ds.get("available"):
            score -= 300
        scored.append((score, name, ds, recipe, desc, cat))

    scored.sort(key=lambda x: (-x[0], x[1]))
    results = []
    from fmdata.lifecycle import can_fetch_on_demand, resolve_lifecycle
    for score, name, ds, recipe, desc, cat in scored[:30]:
        lc = resolve_lifecycle(name, ds, recipe)
        fetchable, _, _ = can_fetch_on_demand(name, recipe or None, ds)
        item = {
            "name": name,
            "description": desc,
            "category": cat,
            "score": score,
            "latest_observation": ds.get("latest_observation"),
            "rows": ds.get("rows", 0),
            "endpoint": _ENDPOINT_OVERRIDES.get(name, f"/data/{name}"),
            "fetch_method": _method(recipe, lc=lc, name=name, ds=ds),
            "fetchable": fetchable,
            "lifecycle": lc["lifecycle"],
            "available": ds.get("available"),
        }
        if lc.get("replaced_by"):
            item["replaced_by"] = lc["replaced_by"]
        if lc.get("external_producer"):
            item["external_producer"] = lc["external_producer"]
        results.append(item)

    from fmdata.consensus_query import ACTUAL, forecast_intent
    if forecast_intent(ql):
        results.insert(0, {
            "name": "consensus", "category": "fundamentals", "score": 110,
            "endpoint": "/ask", "params": {"q": q},
            "description": "将用户原问作为 q 交给 /ask，例如查宁德时代近30天滚动一致预期。单股 /research/consensus/{code}，回测用 mode=pit。",
            "fetch_method": "GET", "fetchable": False, "lifecycle": "active",
            "available": True, "rows": None, "kind": "computed",
        })
    else:
        from fmdata.actuals import FIELDS
        from fmdata.market_contracts import report_params, route
        mappings = {
            "资产负债表": "total_assets,total_liab", "balancesheet": "total_assets,total_liab",
            "负债合计": "total_liab", "现金流量表": "n_cashflow_act,fcff",
            "自由现金流": "fcff", "cashflow": "n_cashflow_act,fcff",
            "利润表": "total_revenue,n_income_attr_p,basic_eps", "income": "total_revenue,n_income_attr_p,basic_eps",
            "营业总收入": "total_revenue", "营业收入": "revenue", "营收": "revenue",
            "归母净利润": "n_income_attr_p", "实际eps": "basic_eps", "基本eps": "basic_eps",
            "基本每股收益": "basic_eps", "稀释eps": "diluted_eps", "稀释每股收益":"diluted_eps",
            "roe": "roe", "roic": "roic", "fcff": "fcff"}
        fields = mappings.get(key)
        if fields is None and key in FIELDS:
            fields = key
        if not fields:
            fields = next((v for k,v in mappings.items() if not k.isascii() and k in key), None)
        if not fields and ACTUAL.search(key) and "eps" in key and "扣非" not in key:
            fields = "basic_eps,diluted_eps"
        if key in ("财报","正式财报"):
            fields = "revenue,total_revenue,n_income_attr_p,basic_eps"
        if _re.search("预期|预测|快报|预告|目标价|同比|环比|增速|增长率|单季|收入占比", key):
            fields = None
        if fields or key in ("lpr", "贷款市场报价利率"):
            results.insert(0, dict(
                name="reported_actuals" if fields else "verified_lpr", score=110,
                category="fundamentals" if fields else "macro", kind="computed",
                lifecycle="active", fetchable=False, available=True, rows=None,
                fetch_method="GET", endpoint="/research/actuals/{code}" if fields else "/macro/lpr",
                params=report_params(key, fields) if fields else {},
                description="合并财报，指定 period 与 as_of。FCFF 为企业自由现金流。"
                            if fields else "LPR 合并序列，保留来源与补充日期"))
        elif key not in datasets:
            route(key, results)
    results = results[:30]
    for item in results:
        item["historical_only"] = item["lifecycle"] not in ("active","external")
    return {
        "query": q,
        "matches": len(results),
        "results": results,
        "hint": "没找到？POST /recipes 可注册新数据集（见 /how-to-add）。" if not results else "",
    }


def _live_path(name, ds, store_dir):
    if name == "stock_fina":
        paths = sorted((Path(store_dir) / "fundamentals/stock_fina").glob("fina_*.csv"))
        if paths and paths[-1].is_file():
            root = os.path.realpath(store_dir)
            last = paths[-1]
            if _within_store(last, root):
                return last
            # Match only the dedicated quarterly report mirror, never user input.
            if (root == _PRODUCTION_STORE_REAL and re.fullmatch(r"fina_[0-9]{8}\.csv", last.name)
                    and _REPORT_DIRECTORY and last.resolve() == _REPORT_DIRECTORY / last.name):
                return last
        return None
    return _resolve_data_path(name, ds, store_dir)


def _discovery(keep_missing=False, only=None):
    """Overlay live recipes without rebuilding or mutating the shared registry."""
    from fmdata.config import STORE_DIR
    datasets = list_datasets()
    recipes = load_all_recipes()
    for name, recipe in recipes.items():
        datasets.setdefault(name, {"category": recipe.get("category", ""), "file": recipe.get("file")})
    from fmdata.live_metadata import observe
    from fmdata.lifecycle import resolve_lifecycle
    if only is not None:
        datasets = {only: datasets[only]} if only in datasets else {}
    for name, ds in list(datasets.items()):
        path = STORE_DIR / (ds.get("file") or "")
        if not keep_missing and not path.exists() and name not in recipes and _live_path(name, ds, STORE_DIR) is None:
            del datasets[name]
            continue
        actual = _live_path(name, ds, STORE_DIR)
        tier = resolve_lifecycle(name, ds, recipes.get(name))["lifecycle"]
        if tier in ("active", "external") or name == "factor_catalog":
            observe(ds, actual, full=name == "factor_catalog", name=name)
            ds["latest_observation"] = (ds.get("observation_range") or [None])[-1]
            if ds.get("observation_column"):
                ds["date_range"] = ds.get("observation_range") or [None,None]
            if actual and ds.get("file_updated_at"):
                ds["registry_last_updated"] = ds.get("last_updated")
                ds["last_updated"] = ds["file_updated_at"][:10]
        else:
            ds["available"] = ds["exists"] = actual is not None
        ds.pop("csv_identity", None)
        ds.pop("indexed_rows", None)
    return datasets, recipes


def _method(recipe, lc=None, name="", ds=None):
    from fmdata.lifecycle import can_fetch_on_demand, resolve_lifecycle
    if not recipe:
        return "static file"
    if recipe.get("retired"):
        return "retired"
    if lc is None:
        lc = resolve_lifecycle(name or str(recipe.get("name") or ""), ds, recipe)
    tier = lc.get("lifecycle", "")
    if tier == "deprecated" or recipe.get("replaced_by"):
        return "deprecated"
    if tier == "archived":
        return "archived"
    if tier == "external":
        fetchable, _, _ = can_fetch_on_demand(name or str(recipe.get("name") or ""), recipe, ds)
        return "external sync (on-demand POST /fetch/{name})" if fetchable else "external sync"
    if recipe.get("manual_only"):
        return "manual only"
    if tier == "frozen":
        return "frozen snapshot"
    if str(recipe.get("update_freq", "")).replace("_", "").lower() in ("", "manual", "ondemand"):
        return "on-demand POST /fetch/{name}"
    return "scheduled recipe"


_HEALTH_DATE_COLS = (
    "trade_date", "data_date", "date", "cal_date", "report_date",
    "ann_date", "update_date", "end_date", "month", "period",
    "日期", "交易日期", "信用交易日期", "公告日期", "月份", "snapshot_date", "time", "asof",
)


@lru_cache(maxsize=8192)
def _parse_health_date(val):
    """Parse common date formats (YYYY-MM-DD, YYYYMMDD, YYYY-MM, YYYYMM) into a date."""
    import calendar
    from datetime import date as _date, datetime as _dt
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() in ("nan", "none", "nat"):
        return None
    if s.endswith(".0") and s[:-2].isdigit():
        s = s[:-2]
    month = re.fullmatch(r"(\d{4})年(\d{1,2})月份?", s)
    if month:
        s = month[1]+month[2].zfill(2)
    digits = s.replace("-", "").replace("/", "")
    if len(digits) >= 8 and digits[:8].isdigit():
        try:
            return _dt.strptime(digits[:8], "%Y%m%d").date()
        except ValueError:
            return None
    if len(digits) == 6 and digits.isdigit():
        try:
            y, m = int(digits[:4]), int(digits[4:6])
            if 1900 <= y <= 2100 and 1 <= m <= 12:
                return _date(y, m, calendar.monthrange(y, m)[1])
        except ValueError:
            return None
    return None


def _inspect_csv_data_date(fpath, recipe=None):
    st = fpath.stat()
    col = ((recipe or {}).get("fetch") or {}).get("date_col")
    return _cached_date_probe(fpath, st.st_ino, st.st_mtime_ns, st.st_size, str(col or ""))


@lru_cache(maxsize=512)
def _cached_date_probe(fpath, inode, modified_ns, size, fetch_dcol):
    """Return (has_date_col, latest_date_or_None) for a CSV file in O(1) memory for large files."""
    import csv as _csv
    import io as _io
    try:
        with fpath.open("r", encoding="utf-8-sig", errors="replace", newline="") as f:
            header = next(_csv.reader(f), [])
    except Exception:  # noqa: BLE001
        return False, None
    if not header:
        return False, None
    candidates = []
    if fetch_dcol:
        candidates.append(str(fetch_dcol))
    candidates.extend(_HEALTH_DATE_COLS)
    col = next((c for c in candidates if c in header), None)
    if col is None:
        return False, None
    idx = header.index(col)
    max_dt = None
    try:
        size = fpath.stat().st_size
        if size <= 8 * 1024 * 1024:
            with fpath.open("r", encoding="utf-8-sig", errors="replace", newline="") as f:
                rdr = _csv.reader(f)
                next(rdr, None)
                for row in rdr:
                    if idx < len(row):
                        d = _parse_health_date(row[idx])
                        if d is not None and (max_dt is None or d > max_dt):
                            max_dt = d
        else:
            with fpath.open("rb") as fb:
                head_lines = []
                for _ in range(25):
                    line = fb.readline()
                    if not line:
                        break
                    head_lines.append(line)
                fb.seek(max(0, size - 65536))
                tail_bytes = fb.read()
            lines = head_lines[1:] + tail_bytes.splitlines()[1:]
            for raw in lines:
                try:
                    row = next(_csv.reader(_io.StringIO(raw.decode("utf-8-sig", errors="replace"))))
                except Exception:  # noqa: BLE001
                    continue
                if idx < len(row):
                    d = _parse_health_date(row[idx])
                    if d is not None and (max_dt is None or d > max_dt):
                        max_dt = d
    except Exception:  # noqa: BLE001
        return True, None
    return True, max_dt


# ---- Health ----

@app.get("/health")
def health_check():
    """Basic liveness check."""
    return {"status": "ok", "service": "fmdata", "version": "0.3.0"}


@app.get("/health/data")
def health_data(
    category: Optional[str] = Query(None, description="Filter by category"),
    include_non_active: bool = Query(False, description="是否将 frozen/archived/deprecated 纳入过期与空表告警"),
):
    """Data quality report with unified 5-tier lifecycle filtering."""
    import time as _time
    from datetime import date as _date
    from fmdata.config import STORE_DIR
    from fmdata.lifecycle import max_age_days_for, resolve_lifecycle
    from fmdata.freshness import policy, upstream_status

    datasets = list_datasets()
    recipes = load_all_recipes()
    # Overlay unregistered recipes so active/external recipes without registry entries are not silently skipped
    for rname, rmeta in recipes.items():
        if rname not in datasets:
            datasets[rname] = {
                "file": rmeta.get("file", ""),
                "category": rmeta.get("category", ""),
                "source": rmeta.get("source", ""),
                "update_freq": rmeta.get("update_freq", ""),
                "rows": 0,
                "recipe": rmeta,
            }

    empty = []
    stale_or_unknown = []
    file_missing = []
    by_lifecycle: dict[str, int] = {}
    deprecated_list = []
    total = 0
    today = _date.today()
    sampled = []
    event_dates = {}

    for name, ds in datasets.items():
        if category and ds.get("category") != category:
            continue
        total += 1
        recipe = recipes.get(name) or (ds.get("recipe") if isinstance(ds.get("recipe"), dict) else None)
        lc = resolve_lifecycle(name, ds, recipe)
        tier = lc["lifecycle"]
        by_lifecycle[tier] = by_lifecycle.get(tier, 0) + 1
        if tier == "deprecated":
            deprecated_list.append({"name": name, "replaced_by": lc.get("replaced_by"), "reason": lc.get("reason")})

        monitored = tier in ("active", "external") or include_non_active
        if not monitored:
            continue

        freq = str((recipe or {}).get("update_freq") or ds.get("update_freq") or "").strip().lower()
        if tier == "active" and freq in ("on_demand", "ondemand"):
            continue

        # File missing on disk
        cadence, date_col = policy(name, freq)
        file_rel = ds.get("file") or (recipe or {}).get("file", "")
        fpath = _live_path(name, ds, STORE_DIR)
        if fpath is None and tier not in ("active", "external") and file_rel and (STORE_DIR / file_rel).is_dir():
            fpath = STORE_DIR / file_rel
        if fpath is None or not fpath.exists():
            file_missing.append({"name": name, "file": file_rel, "lifecycle": tier})
            continue

        effective_mtime = None
        if fpath.is_dir():
            subfiles = [p for p in fpath.iterdir() if p.is_file()]
            if not subfiles:
                empty.append({"name": name, "category": ds.get("category", ""), "lifecycle": tier, "has_recipe": bool(recipe)})
                continue
            effective_mtime = max(p.stat().st_mtime for p in subfiles)
        elif fpath.is_file():
            fsize = fpath.stat().st_size
            if fsize == 0:
                empty.append({"name": name, "category": ds.get("category", ""), "lifecycle": tier, "has_recipe": bool(recipe)})
                continue
            if fpath.suffix == ".csv" and (not ds.get("rows") or fsize < 4096):
                with fpath.open("rb") as stream:
                    next(stream, None)
                    is_empty = not next(stream, None)
                if is_empty:
                    empty.append({"name": name, "category": ds.get("category", ""), "lifecycle": tier, "has_recipe": bool(recipe)})
                    continue
            effective_mtime = fpath.stat().st_mtime

        # Freshness check: NEVER treat an external or scheduled active dataset as healthy merely because the file exists.
        max_age_days = max_age_days_for(tier, recipe, ds)
        if effective_mtime is not None and max_age_days is not None:
            age_days = (_time.time() - effective_mtime) / 86400.0
            if age_days > max_age_days:
                stale_or_unknown.append({
                    "name": name,
                    "category": ds.get("category", ""),
                    "lifecycle": tier,
                    "reason": f"file_mtime_stale ({age_days:.1f}d > {max_age_days:.0f}d)",
                })
                continue

            # Also verify actual content date inside CSV (catches re-touched / re-synced stale files)
            if fpath.is_file() and fpath.suffix == ".csv":
                date_recipe = {"fetch": {"date_col": date_col}} if date_col else recipe
                has_dcol, latest_dt = _inspect_csv_data_date(fpath, date_recipe)
                if date_col and not has_dcol:
                    stale_or_unknown.append(dict(name=name, category=ds.get("category",""),
                                                  lifecycle=tier, reason="missing_date_column"))
                    continue
                if has_dcol:
                    if fsize > 8 * 1024 * 1024:
                        sampled.append(name)
                    if latest_dt is None:
                        stale_or_unknown.append({
                            "name": name,
                            "category": ds.get("category", ""),
                            "lifecycle": tier,
                            "reason": "unparseable_data_date",
                        })
                        continue
                    data_age_days = (today - latest_dt).days
                    if cadence == "event":
                        event_dates[name] = latest_dt.isoformat()
                        continue
                    if name in ("macro_lpr", "shibor_lpr"):
                        # A daily fetch does not imply a new rate every day.
                        # Check against the most recent release in the two feeds.
                        other = "macro_lpr" if name == "shibor_lpr" else "shibor_lpr"
                        peer = _live_path(other, datasets.get(other, {}), STORE_DIR)
                        peer_dt = _inspect_csv_data_date(peer, recipes.get(other))[1] if peer else None
                        if peer_dt and peer_dt > latest_dt:
                            stale_or_unknown.append(dict(name=name,category=ds.get("category",""),
                                lifecycle=tier,reason=f"observation_behind_peer ({latest_dt} < {peer_dt})"))
                        elif data_age_days > 35 or (today.day >= 23 and latest_dt.month != today.month):
                            stale_or_unknown.append(dict(name=name,category=ds.get("category",""),
                                lifecycle=tier,reason=f"monthly_release_overdue ({latest_dt})"))
                        continue
                    if cadence == "monthly":
                        data_max_age = max(max_age_days, 60.0)
                    elif cadence == "quarterly":
                        data_max_age = max(max_age_days, 150.0)
                    else:
                        data_max_age = max_age_days
                    if data_age_days > data_max_age:
                        stale_or_unknown.append({
                            "name": name,
                            "category": ds.get("category", ""),
                            "lifecycle": tier,
                            "reason": f"data_date_stale ({latest_dt.isoformat()} lags {data_age_days}d > {data_max_age:.0f}d)",
                        })
                        continue
        elif recipe and not ds.get("last_updated"):
            stale_or_unknown.append({"name": name, "category": ds.get("category", ""), "lifecycle": tier, "reason": "never_fetched"})

    return {
        "total_datasets": total,
        "by_lifecycle": by_lifecycle,
        "sampled_date_datasets": sampled,
        "event_dates": event_dates,
        "source_checks": upstream_status(_time.time()),
        "date_check_note": "CSV files over 8 MiB use head/tail sampling; file dates do not certify PIT or completeness.",
        "empty_count": len(empty),
        "stale_count": len(stale_or_unknown),
        "file_missing_count": len(file_missing),
        "deprecated_count": len(deprecated_list),
        "empty_datasets": empty[:50],
        "stale_datasets": stale_or_unknown[:50],
        "file_missing": file_missing[:20],
        "deprecated_datasets": deprecated_list[:50],
    }


@app.get("/data/{name}")
def get_dataset_data(
    name: str, request: Request,
    code: Optional[str] = None, symbol: Optional[str] = None, ts_code: Optional[str] = None,
    source: Optional[str] = None, date_from: Optional[str] = None, date_to: Optional[str] = None,
    columns: Optional[str] = None, start: Optional[str] = None, end: Optional[str] = None,
    date_col: Optional[str] = None, tail: Optional[int] = Query(None, ge=1, le=200000),
    format: str = "json",
    limit: Optional[int] = Query(None, ge=1, le=200000, description="只读前 N 行（大表必须，避免整机 OOM）"),
    full: bool = Query(False, description="显式确认拉全量大表（>64MB 文件须显式声明）"),
    validate_first: bool = Query(False, description="若传 code/ts_code，先校验股票代码有效性"),
):
    """Get data for any dataset by name. Works for all categories.

    2026-09-17: big files (>64MB) require ?limit=N or ?full=true. Whole-table dumps of
    e.g. daily_basic (537MB) were the root cause of the Sep 16-17 host OOM freezes.
    """
    import pandas as pd
    from fmdata.config import STORE_DIR

    _BIG_FILE_BYTES = 64 * 1024 * 1024

    from fmdata.data_slice import scan
    params = request.query_params
    unknown = set(params) - set("code symbol ts_code source date_from date_to columns start end date_col tail format limit full validate_first".split())
    if unknown or len(params.multi_items()) != len(set(params)):
        raise HTTPException(422, "unknown or repeated parameters: " + ",".join(sorted(unknown)))
    if format not in ("json", "csv") or sum(x is not None for x in (code, symbol, ts_code)) > 1:
        raise HTTPException(422, "invalid format or conflicting identifiers")
    if (start and date_from) or (end and date_to):
        raise HTTPException(422, "conflicting date filters")
    start, end = start or date_from, end or date_to
    target_code = ts_code if ts_code is not None else code
    if validate_first and target_code:
        from fmdata.reference import stock_list
        c_norm = target_code.strip().upper()
        c_ts = c_norm if "." in c_norm else (f"{c_norm}.SZ" if c_norm.startswith(("0", "3")) else f"{c_norm}.BJ" if c_norm.startswith(("4", "8", "92")) else f"{c_norm}.SH")
        df_ref = stock_list()
        stock_map = dict(zip(df_ref["ts_code"], df_ref["name"]))
        if c_ts not in stock_map:
            return JSONResponse(status_code=422, content={"error": "invalid_code", "message": f"{c_ts} 不在股票列表中，请先调 /validate 确认代码正确"})
    ds = dataset_meta(name)
    if not ds and name in _DIR_FIXED_FILES:
        # 2026-12-18 fmguard: 目录白名单数据集(sw_ml_vit)只在 recipe、不在 registry——
        # 用合成元数据放行, 但仍只读固定 coverage.csv(见 _resolve_data_path)。
        ds = {"category": "factors", "file": _DIR_FIXED_FILES[name],
              "description": "sw_ml_vit static coverage (fixed read-only path)"}
    if not ds:
        return JSONResponse(status_code=404, content={"error": f"dataset '{name}' not found"})

    file_path = _resolve_data_path(name, ds, STORE_DIR)
    if file_path is None:
        return JSONResponse(status_code=404, content={"error": f"data file for '{name}' not found on disk"})

    try:
        if file_path.stat().st_size > _BIG_FILE_BYTES and not full and not any((limit, tail, code, ts_code, symbol, start, end, source)):
            return JSONResponse(status_code=413, content={
                "error": "file_too_large",
                "file": str(file_path),
                "size_mb": round(file_path.stat().st_size / 1048576, 1),
                "message": "file >64MB; add ?limit=N for head rows or ?full=true to dump all "
                           "(may OOM the 3.6G host — prefer reading the CSV directly)",
            })
        # parquet 优先(2026-11-18):store 有同名 .parquet 且不比 CSV 旧(mtime>=)时读 parquet,
        # zstd 列式通常快 3-10x;mtime 校验保证 auto-refresh 刷新 CSV 后旧 parquet 自动
        # 失效回退 CSV,永不出陈旧数据。读失败自动回退 CSV,零破坏。
        # 2026-12-18 fmguard: 固定白名单文件(sw_ml_vit coverage)只读 CSV 本体, 不吃
        # .parquet 侧车; 其余的侧车也必须 realpath 落在 store 内, 不读越界文件。
        pq_path = file_path.with_suffix(".parquet")
        read_path = file_path
        if (name not in _DIR_FIXED_FILES and pq_path.is_file()
                and _within_store(pq_path, os.path.realpath(STORE_DIR))
                and pq_path.stat().st_mtime >= file_path.stat().st_mtime):
            read_path = pq_path
        args = (limit, full, tail, columns, ts_code if ts_code is not None else code,
                symbol, start, end, date_col, source)
        try:
            df = scan(read_path, *args)
        except HTTPException:
            raise
        except Exception:
            if read_path == file_path:
                raise
            df = scan(file_path, *args)
        if name == "actual_financials" and "SECUCODE" in df:
            df["SECUCODE"] = df["SECUCODE"].str.replace(r"^(92[0-9]{4})[.]SZ$", r"\1.BJ", regex=True)
        from fastapi.responses import Response
        from fmdata.lifecycle import resolve_lifecycle
        recipe_obj = load_recipe(name)
        lc = resolve_lifecycle(name, ds, recipe_obj)
        lc_headers = {}
        history_status = None
        if name == "sw_index_daily" and recipe_obj:
            from fmdata.sw_delivery import coverage
            history_status = coverage(file_path, recipe_obj)
            if history_status["incomplete_history"]:
                lc_headers["X-History-Coverage"] = "partial"
        if name == "north_money":
            lc_headers["X-North-Money-Basis"] = "total-turnover-CNY-million"
        if format == "csv":
            return Response(df.to_csv(index=False), media_type="text/csv", headers=lc_headers)
        extra_meta: dict = {}
        if name == "north_money":
            from fmdata.connect_history import META
            extra_meta.update(META)
        if history_status:
            extra_meta["history_coverage"] = history_status
            extra_meta["source"]="sw"
            extra_meta["freshness_note"]="Raw SW archive. Use /market/index-daily for the latest verified close."
        if name == "sw_futures_daily":
            extra_meta["source"]="sw"
            extra_meta["freshness_note"]="Raw SW archive. For current quotes use /market/futures-daily."
        if name in ("index_weight_000300_full","index_weight_000905_full","index_weight_000852_full"):
            extra_meta = dict(selection="file_head" if limit else "file_tail" if tail else "raw",
                              latest_endpoint="/market/index-weights?index="+name.split("_")[2])
        if lc["lifecycle"] in ("deprecated", "archived", "frozen") or lc.get("replaced_by"):
            extra_meta = {"dataset_meta": lc}
        return _df_to_json(df, extra_meta=extra_meta, allow_oversize=full)
    except HTTPException:
        raise
    except Exception:
        return JSONResponse(status_code=500, content={"error": f"failed to read {name}"})


# ---- Recipes ----

@app.get("/recipes")
def get_recipes():
    """List all available recipes."""
    from fmdata.lifecycle import can_fetch_on_demand, resolve_lifecycle
    recipes = load_all_recipes()
    out = {}
    for name, r in recipes.items():
        lc = resolve_lifecycle(name, None, r)
        fetchable, _, _ = can_fetch_on_demand(name, r)
        out[name] = {
            "source": r.get("source"),
            "category": r.get("category"),
            "description": r.get("description", ""),
            "update_freq": r.get("update_freq", ""),
            "lifecycle": lc["lifecycle"],
            "fetchable": fetchable,
        }
    return out


@app.get("/recipes/{name}")
def get_recipe(name: str):
    """Get a specific recipe."""
    recipe = load_recipe(name)
    if not recipe:
        return JSONResponse(status_code=404, content={"error": f"recipe '{name}' not found"})
    return recipe


# ---- Fetch (on-demand) ----

@app.post("/fetch/{name}")
async def fetch_dataset_endpoint(name: str, request: Request):
    """Trigger on-demand fetch for a dataset using its recipe.

    Agent/remote recipes require X-API-Key header.
    Optional JSON body {"params": {...}} overrides the recipe's YAML fetch.params
    (agent recipes receive it via FMDATA_PARAMS env; 2026-10-09, 修 POST 参数被吞).
    """
    recipe = load_recipe(name)
    if not recipe:
        return JSONResponse(
            status_code=404,
            content={"status": "error", "message": f"no recipe for '{name}'. Add a YAML to store/recipes/."}
        )
    # Auth check for dangerous sources
    if recipe.get("source") in DANGEROUS_SOURCES:
        auth_err = _check_admin_key(request)
        if auth_err:
            return auth_err
    try:
        body = await request.json() if await request.body() else {}
    except ValueError:
        raise HTTPException(400, "invalid JSON")
    if not isinstance(body, dict) or set(body) - {"params"} or not isinstance(body.get("params", {}), dict):
        raise HTTPException(400, "expected {params: {...}}")
    body_params = body.get("params")
    if name == "factor_query" and body_params is not None:
        if not body_params.get("factor_id") or set(body_params) - {"factor_id", "trade_date", "ts_code"}:
            raise HTTPException(400, "factor_id required, optional trade_date and ts_code")
    if name == "cboe_historical" and body_params:
        tickers = body_params.get("tickers")
        if not isinstance(tickers, list) or not tickers or not all(
            isinstance(x, str) and re.fullmatch(r"[A-Za-z0-9_.^-]{1,20}", x) for x in tickers
        ):
            raise HTTPException(400, "expected tickers list")
    from fmdata.recipe_fetcher import fetch_dataset as do_fetch
    # 2026-11-16 修: async 端点直调阻塞 fetch(subprocess/网络)会冻结事件循环——
    # 一个卡住的 agent recipe 让整个 fmdata 连 /health 都无响应(实测 compute_industry_median
    # 502 重试挂起 7 分钟全场死)。移入线程池, 单个慢 fetch 不再拖死服务。
    from fastapi.concurrency import run_in_threadpool
    result = await run_in_threadpool(do_fetch, name, params_override=body_params)
    # Business failure (allowlist rejection, upstream/proxy error, script crash) must NOT
    # return 2xx — otherwise status-code-only monitors see "200 OK" while data goes stale
    # for days (us_stock_spot silently failed 12 days this way, 2026-07-20→08-01).
    if isinstance(result, dict) and result.get("status") == "error":
        msg = result.get("message", "").lower()
        status = result.get("http_status", 502)
        if "allowlist" in msg or "not allowed" in msg:
            status = 403
        elif msg.startswith(("retired:", "deprecated:")):
            status = 410
        elif "timeout" in msg or "timed out" in msg:
            status = 504
        elif msg.startswith(("unknown source", "missing ", "unsupported command", "empty command")):
            status = 400
        return JSONResponse(status_code=status, content=result)
    return result


@app.post("/fetch-stale")
def fetch_stale(request: Request, max_age_hours: int = Query(24, description="Max age in hours before considered stale")):
    """Fetch all stale datasets (have recipes but data is old).

    Requires X-API-Key since stale datasets may include agent/remote recipes.
    """
    auth_err = _check_admin_key(request)
    if auth_err:
        return auth_err
    from fmdata.recipe_fetcher import fetch_stale as do_fetch_stale
    results = do_fetch_stale(max_age_hours)
    return {"fetched": len(results), "results": results}


# ---- Validation (Harness enforcement) ----

KNOWN_ERRORS = {
    "603377": ("ST东时", "宏和科技"),
    "688217": ("睿昂基因", "铜冠铜箔"),
    "688033": ("*ST天宜", "天承科技"),
}


@app.get("/validate")
def validate_codes(
    codes: Optional[str] = Query(None, description="逗号分隔的股票代码，如 000001.SZ,600519"),
    name: Optional[str] = Query(None, description="反向查询：股票名称查代码"),
):
    """标的代码验证。所有 agent 在涉及股票代码时必须先调此端点。"""
    from fmdata.reference import stock_list

    if name:
        df = stock_list()
        matches = df[df["name"].str.contains(name, na=False)]
        if matches.empty:
            return JSONResponse(status_code=404, content={"valid": False, "error": f"未找到包含'{name}'的股票"})
        return {"valid": True, "results": [{"code": r.get("ts_code", ""), "name": r.get("name", "")} for _, r in matches.head(10).iterrows()]}

    if not codes:
        return JSONResponse(status_code=400, content={"valid": False, "error": "需要 codes 或 name 参数"})

    code_list = [c.strip() for c in codes.split(",") if c.strip()]
    if not code_list:
        return JSONResponse(status_code=400, content={"valid": False, "error": "无有效代码"})

    df = stock_list()
    stock_map = dict(zip(df["ts_code"], df["name"]))

    results = []
    warnings = []
    has_error = False

    for code in code_list:
        ts_code = code if "." in code else (f"{code}.SZ" if code.startswith(("0", "3")) else f"{code}.BJ" if code.startswith(("4", "8", "92")) else f"{code}.SH")
        pure = code.split(".")[0]
        stock_name = stock_map.get(ts_code, "")

        if stock_name:
            results.append({"code": ts_code, "name": stock_name, "status": "ok"})
        else:
            results.append({"code": ts_code, "name": None, "status": "fail", "error": f"未找到: {ts_code}"})
            has_error = True

        if pure in KNOWN_ERRORS:
            actual, mistaken = KNOWN_ERRORS[pure]
            warnings.append({"code": ts_code, "actual": actual, "commonly_mistaken_as": mistaken})

    resp = {"valid": not has_error, "results": results}
    if warnings:
        resp["warnings"] = warnings

    if has_error:
        return JSONResponse(status_code=422, content=resp)
    return resp


# ---- Reference ----

@app.get("/reference/calendar")
def get_calendar(date: Optional[str] = Query(None, description="YYYYMMDD")):
    from fmdata.reference import trade_calendar, is_trade_day
    if date:
        return {"date": date, "is_trade_day": is_trade_day(date)}
    cal = trade_calendar()
    return _df_to_json(cal)


@app.get("/reference/last-trade-day")
def get_last_trade_day():
    from fmdata.reference import last_trade_day
    return {"last_trade_day": last_trade_day()}


@app.get("/reference/stocks")
def get_stocks(industry: Optional[str] = Query(None)):
    from fmdata.reference import stock_list
    df = stock_list()
    if industry:
        df = df[df["industry"].str.contains(industry, na=False)]
    return _df_to_json(df)


@app.get("/reference/tech-stocks")
def get_tech_stocks():
    from fmdata.reference import tech_stock_list
    return _df_to_json(tech_stock_list())


@app.get("/reference/industries")
def get_industries():
    from fmdata.reference import industry_list
    return _df_to_json(industry_list())


@app.get("/reference/industry-map")
def get_industry_map(ts_code: Optional[str] = Query(None)):
    from fmdata.reference import stock_industry_map
    df = stock_industry_map()
    if "ts_code" not in df.columns:
        # The cached map is the industry list fallback (tushare index_member
        # fetch failed at build time), not a stock→industry mapping.
        return {
            "status": "unavailable",
            "message": "stock→industry map not built; showing industry list instead",
            "data": _df_to_json(df),
        }
    if ts_code:
        df = df[df["ts_code"] == ts_code]
    return _df_to_json(df)


# ---- Market ----

@app.get("/market/daily-matrix")
def get_daily_matrix():
    from fmdata.market import daily_matrix
    df = daily_matrix()
    return _df_to_json(df)


@app.get("/market/sw-close")
def get_sw_close():
    from fmdata.market import sw_industry_close
    return _df_to_json(sw_industry_close())


@app.get("/market/sw-amount")
def get_sw_amount():
    from fmdata.market import sw_industry_amount
    return _df_to_json(sw_industry_amount())


@app.get("/market/sw-pe")
def get_sw_pe():
    from fmdata.market import sw_pe_history
    return _df_to_json(sw_pe_history())


@app.get("/market/sw-pb")
def get_sw_pb():
    from fmdata.market import sw_pb_history
    return _df_to_json(sw_pb_history())


@app.get("/market/soochow-industry-flow")
def get_soochow_industry_flow(level: str = Query("L1", description="L1(31行业)/L2(124行业)")):
    """东吴·申万行业资金流逐日截面(长表, Wind 口径; EM 主力口径的并存新源)。

    🔴 近5日/近20日列为服务端滚动窗, 禁回测拼接。
    """
    from fmdata.market import soochow_industry_flow
    return _df_to_json(soochow_industry_flow(level))


@app.get("/market/soochow-industry-flow-wide")
def get_soochow_industry_flow_wide(metric: str = Query("net", description="net=近1日净流入额(亿元)/pct=近1日净流入额占比(%)")):
    """东吴·申万一级行业资金流宽表(date × 行业), 形状对齐 sw-main-flow 便于平移。"""
    from fmdata.market import soochow_industry_flow_wide
    return _df_to_json(soochow_industry_flow_wide(metric))


@app.get("/market/hs300")
def get_hs300(freq: str = Query("daily")):
    from fmdata.market import hs300
    return _df_to_json(hs300(freq))


@app.get("/market/north-money")
def get_north_money():
    from fmdata.market import north_money
    from fmdata.connect_history import META
    return _df_to_json(north_money(), extra_meta=META)


@app.get("/market/tech-indicators")
def get_tech_indicators():
    from fmdata.market import tech_indicators
    return _df_to_json(tech_indicators())


@app.get("/market/fundamentals")
def get_fundamentals(period: Optional[str] = Query(None)):
    from fmdata.market import stock_fina
    return _df_to_json(stock_fina(period))


@app.get("/market/fundamentals-extended")
def get_fundamentals_extended():
    from fmdata.market import stock_fina_extended
    return _df_to_json(stock_fina_extended())


@app.get("/market/futures-daily")
def futures_daily(request: Request, code: str, source: str="auto", start_date: Optional[str]=None,
                  end_date: Optional[str]=None, limit: int=Query(1,ge=1,le=20000)):
    """Continuous contracts only. Report provenance on every row."""
    from fmdata.pro_futures import MAP,REVERSE,view
    from fmdata.config import STORE_DIR
    from fmdata.market_contracts import day
    from fmdata.sw_delivery import target
    from fmdata.sw_budget import CN
    from datetime import datetime
    from store.scripts import trade_calendar as dates
    check_market_params(request,{"code","source","start_date","end_date","limit"})
    symbol=REVERSE.get(code.strip().upper(),code.strip().upper())
    if symbol not in MAP or source not in {"auto","sw","tushare"}:
        raise HTTPException(422,"unsupported continuous contract or source")
    start=day(start_date) or "19000101"
    end=min(day(end_date) or "29991231",target("000905.SH",datetime.now(CN)))
    if start>end:
        raise HTTPException(422,"invalid session range")
    frame=view(STORE_DIR,source)
    frame=frame[(frame.ts_code==symbol)&frame.trade_date.between(start,end)]
    if frame.empty:
        raise HTTPException(404,"no observations")
    data=frame.tail(limit)
    latest=data.trade_date.iloc[-1]
    due=dates.last_trading_day("A_SHARE",end)
    due=due.replace("-","") if due else None
    return _df_to_json(data,extra_meta=dict(source=data.source.iloc[-1],sources=sorted(set(data.source)),
        latest=latest,expected=due,stale=latest<due if due else None,contract=MAP[symbol],
        truncated=len(frame)>limit,order="asc",basis="continuous; pct_chg vs previous settlement"))


@app.get("/market/macro-snapshot")
def local_macro_snapshot(request: Request, as_of: Optional[str]=None):
    """Locally derived five-series snapshot. Use the source and date of each row."""
    import pandas as pd
    from fmdata.config import STORE_DIR
    from fmdata.market_contracts import day
    check_market_params(request,{"as_of"})
    end=day(as_of)
    path=STORE_DIR/"data/sw/local_macro_snapshot.csv"
    if not path.is_file():
        raise HTTPException(503,"macro snapshot unavailable")
    data=pd.read_csv(path)
    if end:
        data=data[data.data_date.str.replace("-","")<=end]
    if data.empty:
        raise HTTPException(404,"no local snapshot on or before date")
    stamp=data.data_date.max()
    data=data[data.data_date==stamp]
    if (len(data)!=5 or set(data.series)!={"shibor","AU.SHF","SC.INE","RB.SHF","CU.SHF"}
            or not data.latest_date.eq(stamp).all() or data.latest.isna().any()):
        raise HTTPException(503,"incomplete local snapshot")
    return _df_to_json(data,extra_meta={"data_date":stamp,"derived":True,"change_units":"SHIBOR bp, commodities fractional returns"})


@app.get("/market/index-daily")
def index_daily(request: Request, index: str, source: str = "auto",
                start_date: Optional[str] = None, end_date: Optional[str] = None,
                limit: int = Query(1, ge=1, le=20000)):
    """Latest validated index bars through end_date. One dataset per response."""
    from fmdata.index_daily import query
    from fmdata.config import STORE_DIR
    check_market_params(request, {"index", "source", "start_date", "end_date", "limit"})
    frame, meta = query(STORE_DIR, index, source, start_date, end_date, limit)
    return _df_to_json(frame, extra_meta=meta)


@app.get("/market/index-weights")
def index_weights(request: Request, index: str, as_of: Optional[str] = None):
    """Latest complete snapshot on/before as_of, never the first N rows."""
    from fmdata.market_contracts import INDEX_SIZES, index_snapshot
    from fmdata.config import STORE_DIR
    import pandas as pd
    check_market_params(request, {"index", "as_of"})
    if index not in INDEX_SIZES:
        raise HTTPException(422, "unsupported index")
    name = f"index_weight_{index}_full"
    ds = dataset_meta(name)
    path = _resolve_data_path(name, ds, STORE_DIR) if ds else None
    if path is None:
        raise HTTPException(503, "missing index weights")
    try:
        frame = pd.read_csv(path, dtype=str, usecols=lambda k: k in {"index_code","con_code","weight","trade_date"})
        frame, meta = index_snapshot(frame, index, as_of)
        frame["weight"] = pd.to_numeric(frame.weight)
    except (ValueError, KeyError, OSError, pd.errors.ParserError):
        raise HTTPException(503, "unreadable index snapshot") from None
    return _df_to_json(frame, extra_meta=meta)


def check_market_params(request, allowed):
    params = request.query_params
    if set(params)-allowed or len(params.multi_items()) != len(set(params)):
        raise HTTPException(422, "unknown or duplicate query parameter")


@app.get("/market/stock-daily")
def get_stock_daily(
    request: Request, code: str, start_date: Optional[str] = None,
    end_date: Optional[str] = None, source: str = "tushare",
    validate_first: bool = False, order: str = "asc", adjust: str = "none",
    days: Optional[int] = Query(None, ge=1, description="日期区间内最近 N 根日线，先截取再按 order 排序"),
):
    """A股日线。两个源默认均为不复权，复权参数必须显式指定。"""
    from fmdata.market_contracts import prices, symbol
    from fmdata.reference import stock_list
    check_market_params(request, {"code","start_date","end_date","source","validate_first","order","adjust","days"})
    if order not in ("asc", "desc"):
        raise HTTPException(422, "invalid order")
    ts = symbol(code)
    if validate_first and ts not in set(stock_list()["ts_code"]):
        raise HTTPException(422, "invalid listing")
    frame, meta = prices(ts, source, adjust, start_date, end_date)
    if days is not None:
        # Upstream providers can return either order. Limit only the filtered bars.
        frame = frame.sort_values("trade_date").tail(days)
    return _df_to_json(frame, order_col="trade_date", order=order, extra_meta=meta)


@app.get("/market/factor-matrix")
def get_factor_matrix():
    from fmdata.market import factor_matrix
    return _df_to_json(factor_matrix())


# ---- Macro ----
# Semantic aliases for /data/{name} on macro datasets.
# Valid names: cpi, ppi, pmi, money_supply, credit, lpr, shibor, macro_monthly

@app.get("/macro/{name}")
def get_macro(name: str):
    from fmdata.macro import get as get_macro_df
    df = get_macro_df(name)
    if df.empty:
        return JSONResponse(status_code=404, content={"error": f"macro dataset '{name}' not found or empty"})
    return _df_to_json(df, extra_meta=df.attrs.get("provenance"))


@app.post("/recipes")
def create_recipe(request: Request, recipe: dict):
    """Create a new recipe via HTTP and optionally trigger fetch.

    - source: tushare/akshare → no auth required (safe, read-only data fetch)
    - source: agent/remote → requires X-API-Key header (can execute commands)
    - name must match [A-Za-z0-9_-]+
    """
    from fmdata.registry import RECIPES_DIR
    name = recipe.get("name")
    if not name:
        return JSONResponse(status_code=400, content={"status": "error", "message": "recipe must have a 'name'"})

    # Validate name format
    if not isinstance(name, str) or not RECIPE_NAME_RE.fullmatch(name):
        return JSONResponse(status_code=400, content={
            "status": "error",
            "message": f"recipe name must match [A-Za-z0-9_-]+, got: '{name}'",
        })

    source = recipe.get("source", "")
    if source not in SAFE_SOURCES | DANGEROUS_SOURCES:
        raise HTTPException(400, "unknown recipe source")
    if source in DANGEROUS_SOURCES:
        # Require admin key for agent/remote recipes
        auth_err = _check_admin_key(request)
        if auth_err:
            return auth_err

    existing = load_recipe(name)
    if existing:
        return JSONResponse(status_code=409, content={"status": "exists", "message": f"recipe '{name}' already exists. Use POST /fetch/{name} to refresh."})

    required = ["name", "source", "fetch"]
    missing = [f for f in required if f not in recipe]
    if missing:
        return JSONResponse(status_code=400, content={"status": "error", "message": f"missing fields: {missing}"})

    fetch_cfg = recipe.get("fetch", {})
    if not isinstance(fetch_cfg, dict):
        raise HTTPException(400, "fetch must be a mapping")
    # Safe sources require func field; agent/remote require command
    if source in SAFE_SOURCES and "func" not in fetch_cfg:
        return JSONResponse(status_code=400, content={"status": "error", "message": "fetch.func is required for safe sources"})
    if source in DANGEROUS_SOURCES and "command" not in fetch_cfg and "func" not in fetch_cfg:
        return JSONResponse(status_code=400, content={"status": "error", "message": "fetch.command or fetch.func is required"})

    recipe.setdefault("category", "market")
    recipe.setdefault("file", f"{recipe['category']}/{name}.csv")
    from pathlib import Path
    file = recipe["file"]
    if not isinstance(file, str) or not file or Path(file).is_absolute() or any(
        part.startswith(".") for part in Path(file).parts
    ) or not (config.STORE_DIR / file).resolve().is_relative_to(config.STORE_DIR.resolve()):
        raise HTTPException(400, "file must be a relative store path")

    import yaml as _yaml
    RECIPES_DIR.mkdir(parents=True, exist_ok=True)
    recipe_path = RECIPES_DIR / f"{name}.yaml"
    from fmdata.safe_io import locked, publishing
    with locked(recipe_path):
        if recipe_path.exists():
            raise HTTPException(409, "recipe already exists")
        with publishing(recipe_path) as f:
            _yaml.dump(recipe, f, default_flow_style=False, allow_unicode=True)

    # 不做全量 registry 重建：重建要把整个 store 扫一遍，在服务进程里实测占住 5 分多钟（12-02、12-05 各两次，
    # SZ3-068 / SZ3-087）。这条配方由首次 fetch 自动登记——同手放 yaml 再 POST /fetch/{name} 那条路。

    auto_fetch = recipe.get("_auto_fetch", True)
    fetch_result = None
    if auto_fetch:
        from fmdata.recipe_fetcher import fetch_dataset as do_fetch
        fetch_result = do_fetch(name)

    return {
        "status": "created",
        "recipe": name,
        "file": str(recipe_path),
        "fetch_result": fetch_result,
        "ready": bool(fetch_result and fetch_result.get("status") == "ok"),
    }


@app.get("/how-to-add")
def how_to_add():
    """Agent guide: how to add missing data to fmdata instead of bypassing it."""
    return {
        "principle": "fmdata is the data governance layer. If data is missing, ADD it here — never bypass to tushare/akshare directly.",
        "query_contract": {
            "slice": "GET /data/{name}?code=600519&start=20240101&columns=ts_code,ann_date&tail=10",
            "date": "start/end inclusive, date_col selects date field; tail uses file order",
            "factors": "GET /data/factor_catalog?source=sw2; POST /fetch/factor_query with params.factor_id and monthly trade_date YYYYMM; GET result_url with same key within 24h",
            "create": "_auto_fetch=false registers only. Check ready before reading data.",
        },
        "mandatory_protocol": {
            "before_any_stock_data": "GET /validate?codes=YOUR_CODES — must return valid=true",
            "with_data_endpoints": "Add &validate_first=true to auto-validate codes",
            "after_data_pull": "Check rows>0, no all-NaN columns, date range correct",
            "after_calculation": "Spot-check 3-5 samples manually",
            "before_report": "Cross-check core numbers with source",
        },
        "steps": [
            {
                "step": 1,
                "action": "Check if recipe exists",
                "command": "GET /recipes",
                "note": "List all recipes. If your dataset has a recipe, use POST /fetch/{name} to refresh it."
            },
            {
                "step": 2,
                "action": "Register recipe via HTTP (recommended, no file system access needed)",
                "command": "POST /recipes",
                "note": "Send JSON with name, source, fetch config. Auto-creates recipe YAML + triggers first fetch. Example: POST /recipes {\"name\":\"my_data\",\"source\":\"tushare\",\"fetch\":{\"func\":\"daily\",\"params\":{\"ts_code\":\"300750.SZ\"}}}",
                "example_curl": "curl -s -X POST http://127.0.0.1:1934/recipes -H 'Content-Type: application/json' -d '{\"name\":\"my_data\",\"source\":\"tushare\",\"fetch\":{\"func\":\"daily\",\"params\":{\"ts_code\":\"300750.SZ\"}}}'"
            },
            {
                "step": "2b",
                "action": "Or create recipe YAML manually (if on SZ81)",
                "path": "~/fmdata/store/recipes/{name}.yaml",
                "format": {
                    "name": "dataset_name",
                    "category": "market|macro|reference|fundamentals|overseas",
                    "description": "What this dataset contains",
                    "file": "category/name.csv",
                    "source": "tushare|akshare|agent",
                    "fetch": {
                        "func": "tushare_or_akshare_function_name",
                        "date_col": "column_name_for_incremental_update",
                        "update_freq": "daily|weekly|monthly",
                        "params": {}
                    }
                }
            },
            {
                "step": 3,
                "action": "Trigger first fetch",
                "command": "POST /fetch/{name}",
                "note": "fmdata will call the source API, save to CSV, and serve from cache afterward."
            },
            {
                "step": 4,
                "action": "Add a dedicated route (optional)",
                "path": "~/fmdata/fmdata/server.py",
                "note": "For frequently used queries, add a GET endpoint with filtering params (see stock-daily as example)."
            },
            {
                "step": 5,
                "action": "Restart fmdata",
                "command": "systemctl --user restart fmdata",
                "note": "Only needed if you added a new route in server.py. Recipes are auto-discovered."
            }
        ],
        "examples": {
            "tushare_recipe": "daily_basic.yaml — calls tushare daily_basic, saves to market/daily_basic.csv",
            "akshare_recipe": "hs300_daily.yaml — calls akshare index_zh_a_hist_em, incremental by date",
            "parameterized_route": "/market/stock-daily?code=XXX — proxies tushare daily with caching per stock code",
            "command_recipe": "Use source: agent with a shell command in fetch.command for custom pipelines"
        },
        "key_paths": {
            "recipes": "~/fmdata/store/recipes/",
            "data": "~/fmdata/store/",
            "server": "~/fmdata/fmdata/server.py",
            "fetcher": "~/fmdata/fmdata/fetcher.py (TushareFetcher, AkshareFetcher)",
            "recipe_fetcher": "~/fmdata/fmdata/recipe_fetcher.py"
        }
    }
