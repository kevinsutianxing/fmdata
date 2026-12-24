"""Dataset registry — auto-discovery, recipes, metadata tracking."""
import json
import logging
import os
import threading
from pathlib import Path
from datetime import datetime
from typing import Optional

import pandas as pd
import yaml

from fmdata.config import REGISTRY_FILE, STORE_DIR, RECIPES_DIR

logger = logging.getLogger("fmdata.registry")

# 进程内互斥：registry 的「读-改-写」串行执行，并发 save 各用各的临时文件。
# 2026-11-27 两个 fetch 同时完成、共用 registry.json.tmp，把 registry.json 撕裂（服务 500 二十分钟）。
_REGISTRY_LOCK = threading.RLock()


def _default_registry():
    return {
        "version": 2,
        "updated_at": datetime.now().isoformat(),
        "datasets": {},
    }


from copy import deepcopy
from functools import lru_cache


@lru_cache(maxsize=1)
def _read_registry(path, inode, mtime, size):
    with path.open() as stream:
        return json.load(stream)


def _snapshot():
    try:
        st = REGISTRY_FILE.stat()
        return _read_registry(REGISTRY_FILE, st.st_ino, st.st_mtime_ns, st.st_size)
    except FileNotFoundError:
        return _default_registry()


def load_registry() -> dict:
    return deepcopy(_snapshot())


def save_registry(reg: dict):
    reg["updated_at"] = datetime.now().isoformat()
    # 原子写：先写临时文件再 rename，避免并发 load_registry() 读到截断 JSON
    # （4.2MB registry 非原子 open("w") 会让 truncate→dump 之间任何 reader 拿到不完整文件）
    # 临时文件名带 pid 与线程 id：并发 save 不共用同一个 tmp（共用会互相截断、写出撕裂的 registry）
    from fmdata.safe_io import locked
    tmp = REGISTRY_FILE.with_name(f".{REGISTRY_FILE.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    with _REGISTRY_LOCK, locked(REGISTRY_FILE):
        try:
            with open(tmp, "w") as f:
                json.dump(reg, f, indent=2, ensure_ascii=False)
            os.replace(tmp, REGISTRY_FILE)
        finally:
            if tmp.exists():
                tmp.unlink()
    logger.debug(f"registry saved: {len(reg['datasets'])} datasets")


def _mutate(fn) -> bool:
    """锁内完成「读-改-写」；fn(reg) 返回 False 表示不改。返回是否落盘。"""
    from fmdata.safe_io import locked
    with _REGISTRY_LOCK, locked(REGISTRY_FILE):
        reg = load_registry()
        if not fn(reg):
            return False
        save_registry(reg)
        return True


def get_dataset(name: str) -> Optional[dict]:
    return deepcopy(_snapshot()["datasets"].get(name))


def register_dataset(name: str, meta: dict):
    def _apply(reg):
        reg["datasets"][name] = meta
        return True

    _mutate(_apply)
    logger.info(f"registered dataset: {name}")


def update_dataset_stats(name: str, rows: int = None, date_range: list = None):
    def _apply(reg):
        ds = reg["datasets"].get(name)
        if not ds:
            logger.warning(f"dataset {name} not found in registry")
            return False
        if rows is not None:
            ds["rows"] = rows
        if date_range is not None:
            ds["date_range"] = date_range
        ds["last_updated"] = datetime.now().strftime("%Y-%m-%d")
        return True

    _mutate(_apply)


def list_datasets() -> dict:
    reg = load_registry()
    return reg["datasets"]


def scan_csv(path: Path, date_col: str = None) -> dict:
    """Quick scan of a CSV file to extract row count and date range."""
    if not path.exists():
        return {"rows": 0, "exists": False}

    try:
        df = pd.read_csv(path, nrows=5)
    except pd.errors.EmptyDataError:
        # 空文件(如只含换行的 failures 清单)不该炸整个 registry 扫描/注册
        return {"rows": 0, "exists": True, "columns": [], "empty": True}
    cols = list(df.columns)
    import csv
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream)
        next(reader, None)
        full_rows = sum(1 for row in reader if row)

    result = {"rows": full_rows, "exists": True, "columns": cols}

    if date_col and date_col in df.columns:
        full_df = pd.read_csv(path, usecols=[date_col])
        dates = full_df[date_col].dropna()
        if len(dates) > 0:
            result["date_range"] = [str(dates.min()), str(dates.max())]

    return result


# ---- Recipe loading ----

class InvalidRecipe(ValueError):
    pass


def load_recipe(name: str) -> Optional[dict]:
    """Load a single recipe YAML file."""
    recipe_path = RECIPES_DIR / f"{name}.yaml"
    if recipe_path.exists():
        with open(recipe_path) as f:
            try:
                recipe = yaml.safe_load(f)
            except yaml.YAMLError as exc:
                raise InvalidRecipe(f"invalid YAML: {name}") from exc
            if not isinstance(recipe, dict) or not isinstance(recipe.get("fetch", {}), dict):
                raise InvalidRecipe(f"invalid recipe: {name}")
            return recipe
    return None


@lru_cache(maxsize=512)
def _cached_recipe(path, inode, mtime, size):
    with path.open() as stream:
        return yaml.safe_load(stream)


def load_all_recipes() -> dict:
    """Load all recipe YAML files from store/recipes/."""
    recipes = {}
    if not RECIPES_DIR.exists():
        return recipes
    for path in sorted(RECIPES_DIR.glob("*.yaml")):
        try:
            st = path.stat()
            recipe = _cached_recipe(path, st.st_ino, st.st_mtime_ns, st.st_size)
            name = recipe.get("name", path.stem)
            if name not in recipes or name == path.stem:
                recipes[name] = deepcopy(recipe)
        except Exception as e:
            logger.warning(f"failed to load recipe {path}: {e}")
    return recipes


# ---- Auto-discovery ----

CATEGORY_MAP = {
    "reference": "reference",
    "market": "market",
    "macro": "macro",
    "fundamentals": "fundamentals",
    "factors": "factors",
    "overseas": "overseas",
    "sw_extended": "sw_extended",
    "strategy": "strategy",
}

# Known date columns for common files (fallback if recipe doesn't specify)
_DATE_COL_HINTS = {
    "sw_first_level_close": "date",
    "sw_first_level_amount": "date",
    "sw_pe_history": "date",
    "sw_pb_history": "date",
    "hs300_daily": "date",
    "hs300_monthly": "date",
    "north_money": "trade_date",
    "trade_calendar": "cal_date",
    "macro_monthly": "month",
}


# ---- 同名文件的发现规则（2026-11-28 立，台账 SZ3-047）----
# store 里同一个文件名（词干）会出现多次：研究导出常带 daily.csv / daily_basic.csv / adj_factor.csv 这种通用名。
# 数据集名归哪一个文件，由下面的顺序定（先碰到的算）：
#   ① 备份目录不参加：目录名以 _backup / _bak 开头，或带 .bak（如 factors/htsc.bak.20261126-090938/）；
#   ② 类别目录下的文件（market/xxx.csv）排在子目录里的（market/某次导出/daily.csv）前面；
#   ③ 同一层按路径排序。
# 有配方的数据集另有一条：配方声明的 file 在盘上就以配方为准（见 _merge_recipes）。
# 在这之前是碰到哪个目录先算哪个：2026-10-20 盘上多了 market/chip_window_*/ 这层导出件之后，下一次全量重建把
# daily / daily_basic / adj_factor 三个数据集指到了那份导出上——个股研究页的量价节报错（那份没有 pct_chg 列），
# /data/daily_basic 拿不到估值列（配方说的是 market/daily_basic.csv）。

# 一直就指向子目录里某个文件的数据集，不参加上面的 ②（各有来历，要改先查清谁在读）。
# consensus_panel_full_history：顶层另有一份同名的 JSON 格式面板（文档里说的「月度面板 2017-01→2026-05」是它），
# 但数据集名从 2026-06 起一直指着 consensus_history/ 下那份宽表，有没有人经数据集名在读没查清，先不动。
_NESTED_PINNED = {
    "consensus_panel_full_history": "fundamentals/consensus_history/consensus_panel_full_history.csv",
}


def _is_backup_path(rel: Path) -> bool:
    """备份目录里的文件不参加发现（规则 ①）。"""
    return any(part.startswith(("_backup", "_bak", ".queries")) or ".bak" in part for part in rel.parts[:-1])


def csv_search_order() -> list:
    """store 下全部 CSV 的发现顺序（规则 ①—③）。只列文件、不读内容。"""
    files = [p for p in STORE_DIR.rglob("*.csv")
             if len(p.relative_to(STORE_DIR).parts) >= 2            # 类别目录下至少一层；store/ 根上散放的不算
             and not _is_backup_path(p.relative_to(STORE_DIR))]
    return sorted(files, key=lambda p: (len(p.relative_to(STORE_DIR).parts), str(p)))


def _csv_entry(csv_path: Path) -> dict:
    """一个 CSV 的 registry 条目：文件、类别、行数、列、日期范围。"""
    rel = csv_path.relative_to(STORE_DIR)
    info = scan_csv(csv_path, _DATE_COL_HINTS.get(csv_path.stem))
    dates = info.get("date_range") or [None, None]
    return {
        "file": str(rel),
        "category": CATEGORY_MAP.get(rel.parts[0], rel.parts[0]),
        "rows": info.get("rows", 0),
        "columns": info.get("columns", []),
        "date_range": dates,
        "last_updated": dates[-1],
        "exists": info.get("exists", False),
    }


def _discover_csv_files() -> dict:
    """Scan store/ for all CSV files and build dataset entries（同名文件按 csv_search_order 取第一个）。"""
    datasets = {}
    for csv_path in csv_search_order():
        if csv_path.stem not in datasets:
            datasets[csv_path.stem] = _csv_entry(csv_path)
    for name, rel in _NESTED_PINNED.items():
        if name in datasets and (STORE_DIR / rel).is_file():
            datasets[name] = _csv_entry(STORE_DIR / rel)
    return datasets


def _discover_dir_datasets() -> dict:
    """Handle directory-based datasets (e.g., fundamentals/stock_fina/)."""
    datasets = {}

    fina_dir = STORE_DIR / "fundamentals" / "stock_fina"
    if fina_dir.exists():
        fina_files = sorted(fina_dir.glob("fina_*.csv"))
        if fina_files:
            latest = fina_files[-1]
            info = scan_csv(latest)
            datasets["stock_fina"] = {
                "file": "fundamentals/stock_fina/",
                "source": "tushare.fina_indicator",
                "update_freq": "quarterly",
                "last_updated": latest.stem.replace("fina_", ""),
                "rows": info["rows"],
                "periods": len(fina_files),
                "date_range": [
                    fina_files[0].stem.replace("fina_", ""),
                    fina_files[-1].stem.replace("fina_", ""),
                ],
                "category": "fundamentals",
                "exists": True,
            }

    ext_path = STORE_DIR / "fundamentals" / "stock_fina_extended" / "extended_combined.csv"
    if ext_path.exists():
        info = scan_csv(ext_path)
        datasets["stock_fina_extended"] = {
            "file": "fundamentals/stock_fina_extended/extended_combined.csv",
            "source": "tushare.fina_indicator",
            "update_freq": "quarterly",
            "rows": info["rows"],
            "columns": info.get("columns", []),
            "category": "fundamentals",
            "exists": True,
        }

    return datasets


def _merge_recipes(datasets: dict) -> dict:
    """Merge recipe metadata into discovered datasets."""
    recipes = load_all_recipes()
    for name, recipe in recipes.items():
        if name in datasets:
            ds = datasets[name]
            ds["recipe"] = recipe
            # 配方声明的 file 在盘上就以它为准：数据集归哪个文件由配方说了算，别处的同名文件不许截走
            # （daily_basic 被某次导出里的同名文件截走过，见 _discover_csv_files 上面那段注释）。
            declared = recipe.get("file")
            if (isinstance(declared, str) and declared.endswith(".csv") and (STORE_DIR / declared).is_file()
                    and ds.get("file") != declared):
                ds.update(_csv_entry(STORE_DIR / declared))
            ds["source"] = recipe.get("source", ds.get("source", "unknown"))
            ds["update_freq"] = recipe.get("update_freq", ds.get("update_freq", "unknown"))
            if recipe.get("description"):
                ds["description"] = recipe["description"]
        else:
            # Recipe exists but no data yet — register as placeholder
            datasets[name] = {
                "file": recipe.get("file", ""),
                "category": recipe.get("category", "unknown"),
                "rows": 0,
                "exists": False,
                "source": recipe.get("source", "unknown"),
                "update_freq": recipe.get("update_freq", "unknown"),
                "description": recipe.get("description", ""),
                "recipe": recipe,
            }
            declared = recipe.get("file")
            if isinstance(declared, str) and declared.endswith(".csv") and (STORE_DIR / declared).is_file():
                datasets[name].update(_csv_entry(STORE_DIR / declared))
                datasets[name]["category"] = recipe.get("category", datasets[name]["category"])
    return datasets


def init_registry_from_store():
    """Full rebuild: auto-discover all CSVs + directory datasets + merge recipes."""
    datasets = {}

    # Layer 1: auto-discover CSV files
    csv_datasets = _discover_csv_files()
    datasets.update(csv_datasets)

    # Layer 2: directory-based datasets (fundamentals etc.)
    dir_datasets = _discover_dir_datasets()
    datasets.update(dir_datasets)

    # Layer 3: merge recipes (adds fetch metadata + placeholders)
    datasets = _merge_recipes(datasets)

    reg = _default_registry()
    reg["datasets"] = datasets
    save_registry(reg)
    logger.info(f"registry initialized: {len(datasets)} datasets ({len(load_all_recipes())} recipes)")
    return reg
