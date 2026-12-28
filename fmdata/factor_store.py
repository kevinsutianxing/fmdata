#!/usr/bin/env python3
"""fmdata.factor_store — Parquet 因子库统一读取接口（2026-11-05 立）。

数据底座:
  ts202 日频因子:  store/factors/ts202_parquet/<factor>/{base,delta-*}.parquet
                   长表 (trade_date int YYYYMMDD, ts_code, factor_value), 行组内按日期排序
  SW 月度三件套:   store/factors/{sw_raw_monthend_v2,sw_chip_monthend_v2,sw_neutral_monthend}.parquet
                   宽表 (date 'YYYY-MM-DD', ts_code, 因子列...)
  sw2_indrot 表:   store/csi1800_data/sw2_indrot_stock_*.parquet 个股级行业轮动4列
                   宽表 (ym 'YYYYMM', ts_code, IND_ROT*) — 2026-11-06 增量, 键与三件套不同

月键归一: 调用方一律用 "YYYY-MM"; 内部解析为各源的真实键
  (raw=日历月末字符串 / chip=实际交易日字符串 / ts=该月实际交易日 int 区间)。

增量语义: Parquet 文件不可追加 → 增量=同目录新增 delta 文件 + manifest 记账,
本接口按目录多文件透明合并(键去重 keep=last)。

用法:
    from fmdata.factor_store import FactorStore
    fs = FactorStore()
    fs.cross_section("2026-09", ["alpha101_44", "fcf_to_market"])   # 单月截面(宽)
    fs.factor_history("alpha101_44")                                  # 单因子全史(长)
    fs.sw_panel("raw", month="2026-09", columns=["EP","BP"])          # SW月度宽表切片
    fs.common_months()                                                # 回测 formation 网格
    # P1 统一契约层 (DESIGN-20261106 §3; 2026-11-06 增量, 只加不改):
    fs.cross_section_by_id("cons.eps_fg_1y", "2026-10")              # 单因子截面 Series
    fs.factor_history_by_id("cjpy.PETTM", "600519.SH", allow_nonpit=True)  # 非PIT须显式放行
    fs.universe("2026-10"); fs.returns("2026-10"); fs.meta("sw2.EP"); fs.coverage("cjpy.PETTM")
"""
import glob
import inspect
import json
import os
import time

import pandas as pd
import pyarrow.parquet as pq

STORE = os.environ.get("FMDATA_FACTOR_STORE", "/data/fmdata/store/factors")

_SW_TABLES = {
    "raw": "sw_raw_monthend_v2.parquet",
    "chip": "sw_chip_monthend_v2.parquet",
    "neutral": "sw_neutral_monthend.parquet",
}

# P1 统一契约层 (DESIGN-20261106 §3, 2026-11-06 增量; 只加不改, 旧接口冻结)
CSI1800_DATA = os.environ.get(
    "FMDATA_CSI1800_DATA", "/data/fmdata/store/csi1800_data")
_CJPY_DIR = os.path.join(CSI1800_DATA, "cjpy70")
_CJPY_AUDIT = os.path.join(_CJPY_DIR, "audit.log")

# 2026-11-06 IND_ROT 收尾: sw2_indrot 表映射(个股级; 键=ym 非 date, 见 sw_panel 分支)。
# 2026-12-14(B3): 不再写死 _201801_202610 文件名——在 CSI1800_DATA 下 glob
# sw2_indrot_stock_*.parquet 取字典序最新, 一份都没有再回退旧文件名(同目录);
# 自定义 root= 的实例改在 <root>/csi1800_data 下解析(见 FactorStore._sw_table_path)。
_SW2_INDROT_LEGACY_NAME = "sw2_indrot_stock_201801_202610.parquet"


def _resolve_sw2_indrot_path(csi_dir=None):
    """sw2_indrot 个股级表路径: csi_dir(缺省 CSI1800_DATA) 下 glob 取字典序最新,
    一份都没有再回退旧文件名(与目录同基, 默认基=CSI1800_DATA 时即旧写死路径)。"""
    base = csi_dir or CSI1800_DATA
    hits = sorted(glob.glob(os.path.join(base, "sw2_indrot_stock_*.parquet")))
    return hits[-1] if hits else os.path.join(base, _SW2_INDROT_LEGACY_NAME)


_SW_TABLES["sw2_indrot"] = _resolve_sw2_indrot_path()

# 2026-11-14 华泰智研金工因子 (非PIT围栏层, 同 cjpy 语义; 纯加法):
#   store/factors/htsc/<slug>.parquet 长表 ym/ts_code/value, 月末截面, 取数即冻结;
#   llm_fadt 覆盖不达标(34%)仅快照积累于 htsc_pending/, 不在本命名空间。
_HTSC_DIR = os.path.join(STORE, "htsc")
_HTSC_AUDIT = os.path.join(_HTSC_DIR, "audit.log")

# 2026-11-17 RCE 六因子 (天风金工残余现金收益复现, gfclaw 冻结层; 纯加法):
#   store/factors/rce/<name>.parquet 长表 ym/ts_code/value, 月末截面(formation, 用于下月收益)。
#   PIT-safe: post_day 严格对齐 + 冻结物化, 无服务端重写 → 不设非PIT围栏。
_RCE_DIR = os.path.join(STORE, "rce")

# 2026-11-23 V7 纯 PIT 治理与事件因子 (gfclaw 冻结层, 支持 ME+M15 双周截面; 纯加法):
#   store/factors/pit_v7/<name>.parquet 长表 trade_date/ym/period_type/ts_code/value
_PIT_V7_DIR = os.path.join(STORE, "pit_v7")

# 2026-11-23 V8 DeepResearch 纯 PIT 多模态语义与序列因子层 (支持 ME+M15 双周截面; 纯加法):
#   store/factors/pit_v8/<name>.parquet 长表 trade_date/ym/period_type/ts_code/value
_PIT_V8_DIR = os.path.join(STORE, "pit_v8")

# 2026-12-14 SW V1.62+ CN_ASHARE_ML_VIT（双周 ME+M15 长表）与 CN_ASHARE_SENTIMENT 三张日频情绪/择时表（纯加法）
_SW_ML = {alias: ("sw_ml_" + model.lower(), "CN_ASHARE_ML_" + model)
          for model in ("VIT", "GRU", "TRANSFORMER")
          for alias in ("CN_ASHARE_ML_" + model, model + "量价", model.title() + "量价")}
_SW_SENTIMENT_FILES = {
    "market_sentiment": "sw_market_sentiment.parquet",
    "timing_daily": "sw_sentiment_timing_daily.parquet",
    "timing_weekly": "sw_sentiment_timing_weekly.parquet",
}


class FactorStore:
    def __init__(self, root=STORE):
        self.root = root
        self._cjpy_dir = (_CJPY_DIR if os.path.realpath(root) == os.path.realpath(STORE)
                          else os.path.join(os.path.dirname(str(root)), "csi1800_data", "cjpy70"))
        self._csi_dir = os.path.dirname(self._cjpy_dir)
        self.ts_root = os.path.join(root, "ts202_parquet")
        man_path = os.path.join(self.ts_root, "manifest.json")
        self.manifest = json.load(open(man_path)) if os.path.exists(man_path) else None
        # 2026-12-14(B3) 目录隔离: htsc/rce/pit_v7/pit_v8 四个子目录随 root 走
        # (默认 root=STORE 时与旧全局常量逐字符等价; 自定义 root= 彻底不读生产)。
        self._htsc_dir = os.path.join(root, "htsc")
        self._rce_dir = os.path.join(root, "rce")
        self._pit_v7_dir = os.path.join(root, "pit_v7")
        self._pit_v8_dir = os.path.join(root, "pit_v8")
        self._sw_months_cache = {}
        self._ts_months_cache = None
        # P1 统一契约层缓存
        self._cons_path = None
        self._cons_cache = None
        self._spine_path = None
        self._returns_cache = None
        self._catalog_cache = None

    # ---------- ts202 日频因子 ----------

    def ts_factors(self):
        """可用因子清单（manifest 键）。"""
        return sorted(self.manifest["factors"]) if self.manifest else []

    def factor_history(self, factor, start=None, end=None):
        """单因子全史长表 [trade_date(int YYYYMMDD), ts_code, factor_value]。
        start/end: 'YYYYMMDD' 或 'YYYY-MM-DD' 或 int。"""
        rec = self.manifest["factors"][factor]
        parts = []
        for fn in rec["files"]:
            tbl = pq.read_table(os.path.join(self.ts_root, factor, fn),
                                columns=["trade_date", "ts_code", "factor_value"])
            parts.append(tbl.to_pandas())
        df = pd.concat(parts, ignore_index=True) if len(parts) > 1 else parts[0]
        if start is not None:
            df = df[df.trade_date >= _ymd(start)]
        if end is not None:
            df = df[df.trade_date <= _ymd(end)]
        # base+delta 键去重(防御, 正常增量不重键)
        df = df.drop_duplicates(subset=["trade_date", "ts_code"], keep="last")
        return df.sort_values(["trade_date", "ts_code"], kind="mergesort").reset_index(drop=True)

    def cross_section(self, month, factors):
        """单月截面宽表: index=ts_code, columns=factors, values=factor_value。
        month='YYYY-MM'; 取该月 ≤月末的最后一批 trade_date。"""
        lo = int(month.replace("-", "") + "01")
        hi = int(month.replace("-", "") + "31")
        cols = {}
        for f in factors:
            rec = self.manifest["factors"][f]
            parts = []
            for fn in rec["files"]:
                tbl = pq.read_table(os.path.join(self.ts_root, f, fn),
                                    columns=["trade_date", "ts_code", "factor_value"],
                                    filters=[("trade_date", ">=", lo), ("trade_date", "<=", hi)])
                parts.append(tbl.to_pandas())
            df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(
                columns=["trade_date", "ts_code", "factor_value"])
            if df.empty:
                cols[f] = pd.Series(dtype="float64", name=f)
                continue
            last_day = df.trade_date.max()   # 该月实际交易日(长尾防回看)
            df = df[df.trade_date == last_day].drop_duplicates(subset="ts_code", keep="last")
            cols[f] = df.set_index("ts_code")["factor_value"].rename(f)
        out = pd.DataFrame(cols)
        return out

    def ts_months(self):
        """ts202 覆盖的月份清单 ['YYYY-MM', ...]（实际数据推导, 实例内缓存）。"""
        if self._ts_months_cache is None:
            s = set()
            for f in self.ts_factors():
                for d in self._factor_dates(f):
                    s.add(f"{d//100:06d}"[:4] + "-" + f"{d//100:06d}"[4:6])
            self._ts_months_cache = sorted(s)
        return self._ts_months_cache

    def _factor_dates(self, factor):
        rec = self.manifest["factors"][factor]
        ds = set()
        for fn in rec["files"]:
            t = pq.read_table(os.path.join(self.ts_root, factor, fn), columns=["trade_date"])
            ds |= set(t.column("trade_date").to_pylist())
        return ds

    # ---------- SW 月度三件套 ----------

    def _sw_table_path(self, table):
        """SW 表路径。raw/chip/neutral 随 root; sw2_indrot 走动态 glob
        (自定义 root 时在 <root>/csi1800_data 下解析, 默认 root 与旧全局常量等价)。
        2026-12-18 fmguard: 对照用 realpath——~/fmdata 是指向 /data/fmdata 的软链,
        经软链传入的默认根(如 facade 的 /home/ubuntu/fmdata/store/factors)与 STORE
        abspath 不同、曾被误判成自定义根, 在不存在的 <root>/csi1800_data 下找
        sw2_indrot 而查空; realpath 归一后与默认根等价。真自定义根(如测试 tmp)
        realpath 仍不同, 目录隔离不变。"""
        if table == "sw2_indrot":
            csi_dir = None
            if (os.path.realpath(os.path.abspath(self.root))
                    != os.path.realpath(os.path.abspath(STORE))):
                csi_dir = os.path.join(self.root, "csi1800_data")
            return _resolve_sw2_indrot_path(csi_dir)
        return os.path.join(self.root, _SW_TABLES[table])

    def sw_panel(self, table, month=None, columns=None):
        """SW 月度宽表切片。table∈{raw,chip,neutral,sw2_indrot}; month='YYYY-MM' 省略=全表。
        三件套键=date('YYYY-MM-DD', 月前缀匹配); sw2_indrot=个股级, 键=ym('YYYYMM' 精确匹配)。"""
        path = self._sw_table_path(table)
        if table == "sw2_indrot":
            if month is None:
                tbl = pq.read_table(path, columns=columns)
            else:
                ymc = str(month).replace("-", "")
                tbl = pq.read_table(path, columns=columns, filters=[("ym", "=", ymc)])
            return tbl.to_pandas().reset_index(drop=True)
        if month is None:
            tbl = pq.read_table(path, columns=columns)
        else:
            lo, hi = f"{month}-01", f"{month}-31"   # 月前缀匹配, 兼容月末/实际交易日两种键
            tbl = pq.read_table(path, columns=columns,
                                filters=[("date", ">=", lo), ("date", "<=", hi)])
        return tbl.to_pandas().reset_index(drop=True)

    def sw_months(self, table):
        """SW 表覆盖月份 ['YYYY-MM', ...]。"""
        if table not in self._sw_months_cache:
            if table == "sw2_indrot":
                t = pq.read_table(self._sw_table_path(table), columns=["ym"])
                ds = t.column("ym").to_pylist()
                self._sw_months_cache[table] = sorted({f"{d[:4]}-{d[4:6]}" for d in ds})
                return self._sw_months_cache[table]
            t = pq.read_table(self._sw_table_path(table), columns=["date"])
            ds = t.column("date").to_pylist()
            self._sw_months_cache[table] = sorted({d[:7] for d in ds})
        return self._sw_months_cache[table]

    def sw_sentiment(self, table="market_sentiment", start=None, end=None, code=None):
        """申万 CN_ASHARE_SENTIMENT 市场情绪/择时日频表切片（非个股截面）。
        table ∈ {'market_sentiment', 'timing_daily', 'timing_weekly'}；
        start/end 支持 'YYYY-MM-DD' 或 'YYYYMMDD'；code 支持单个字符串或集合/列表。"""
        if table not in _SW_SENTIMENT_FILES:
            raise KeyError(
                f"unknown sw_sentiment table: {table!r} (expect {sorted(_SW_SENTIMENT_FILES)})"
            )
        path = os.path.join(self.root, "sw_sentiment", _SW_SENTIMENT_FILES[table])
        if not os.path.exists(path):
            raise FileNotFoundError(f"sw_sentiment parquet not found: {path}")
        df = pd.read_parquet(path)
        if start is not None:
            s_digits = "".join(ch for ch in str(start) if ch.isdigit())[:8]
            s_iso = f"{s_digits[:4]}-{s_digits[4:6]}-{s_digits[6:8]}"
            df = df[df["trade_date"] >= s_iso]
        if end is not None:
            e_digits = "".join(ch for ch in str(end) if ch.isdigit())[:8]
            e_iso = f"{e_digits[:4]}-{e_digits[4:6]}-{e_digits[6:8]}"
            df = df[df["trade_date"] <= e_iso]
        if code is not None:
            if isinstance(code, str):
                df = df[df["code"] == code]
            else:
                df = df[df["code"].isin(list(code))]
        return df.sort_values(["trade_date", "code"], kind="mergesort").reset_index(drop=True)

    # ---------- 回测网格 ----------

    def common_months(self, tables=("raw", "chip")):
        """SW 表与 ts202 的月份交集 → 回测 formation 网格。"""
        s = set(self.ts_months())
        for t in tables:
            s &= set(self.sw_months(t))
        return sorted(s)

    # ---------- P1 统一契约层 (DESIGN-20261106 §3; cons./cjpy. + universe/returns/meta) ----------
    # factor_id 优先入口 = cross_section_by_id / factor_history_by_id (旧 cross_section /
    # factor_history 为 ts202 专用, 签名冻结不动)。P2 起逐步把 sw./sw2./ts. 并入本层。

    def _cons_parquet(self):
        """cons7 月度 parquet 路径 (glob 前缀, 兼容未来改名/扩窗)。"""
        if self._cons_path is None:
            hits = sorted(glob.glob(os.path.join(self._csi_dir, "cons7_monthly_*.parquet")))
            if not hits:
                raise FileNotFoundError(f"cons7 parquet not found under {self._csi_dir}")
            if len(hits) > 1:
                raise RuntimeError(f"multiple cons7 parquets, ambiguous: {hits}")
            self._cons_path = hits[0]
        return self._cons_path

    def _cons_df(self):
        if self._cons_cache is None:
            self._cons_cache = pd.read_parquet(self._cons_parquet())
        return self._cons_cache

    def _nonpit_guard(self, factor_id, allow_nonpit=True, audit_paths=None):
        """cjpy.*/htsc.* PIT 围栏。
        2026-11-26: 用户确认华泰(htsc)与天软(cjpy)版本稳定可用 → **默认 allow_nonpit=True
        放行直读**, 只留轻量调用审计; 调用方**显式传 allow_nonpit=False 时立即抛
        PermissionError**(硬拒绝, 不写审计不取数)。
        审计路径随 root 隔离(2026-12-14 B3): 自定义 root(≠STORE) 一律写
        <root>/_nonpit_audit.log, 不触碰生产 _CJPY_DIR/_HTSC_DIR; 默认 root 时
        audit_paths=(dir, audit_log) 缺省=cjpy, htsc 调用方传 (_HTSC_DIR, _HTSC_AUDIT)。
        审计写不进去(只读挂载等)静默跳过, 不影响取数。"""
        if allow_nonpit is False:
            raise PermissionError(
                f"{factor_id} 为非PIT因子，调用方显式指定 allow_nonpit=False 拒绝读取")
        try:
            if os.path.abspath(self.root) != os.path.abspath(STORE):
                a_dir, a_log = self.root, os.path.join(self.root, "_nonpit_audit.log")
            else:
                a_dir, a_log = audit_paths or (_CJPY_DIR, _CJPY_AUDIT)
            caller = "(unknown)"
            try:
                for fr in inspect.stack()[1:]:
                    if os.path.abspath(fr.filename) != os.path.abspath(__file__):
                        caller = f"{fr.filename}:{fr.lineno}"
                        break
            except Exception:
                pass
            os.makedirs(a_dir, exist_ok=True)
            with open(a_log, "a") as fh:
                fh.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S')}|{factor_id}|{caller}\n")
        except OSError:
            pass

    def _cjpy_series(self, factor, ym_raw):
        name = factor.split(".", 1)[1]
        path = os.path.join(self._cjpy_dir, f"{name}.parquet")
        if not os.path.exists(path):
            raise KeyError(f"cjpy factor not materialized: {name} (see cjpy70/manifest.json)")
        df = pd.read_parquet(path, filters=[("ym", "=", ym_raw)])
        if df.empty:
            raise KeyError(f"cjpy.{name}: no rows for ym={ym_raw} (window 202101..202610)")
        return df.set_index("ts_code")["value"].sort_index().replace([float("inf"), -float("inf")], float("nan"))

    def _htsc_series(self, factor, ym_raw):
        """htsc.<slug> 月末截面 → Series(index=ts_code)。长表 ym/ts_code/value, 取数即冻结。"""
        name = factor.split(".", 1)[1]
        path = os.path.join(self._htsc_dir, f"{name}.parquet")
        if not os.path.exists(path):
            raise KeyError(f"htsc factor not materialized: {name} (see htsc/manifest.json)")
        df = pd.read_parquet(path, filters=[("ym", "=", ym_raw)])
        if df.empty:
            raise KeyError(f"htsc.{name}: no rows for ym={ym_raw} (window 202101..latest)")
        return df.set_index("ts_code")["value"].sort_index()

    def _rce_series(self, factor, ym_raw):
        """rce.<name> 月末截面 → Series(index=ts_code)。长表 ym/ts_code/value, 冻结物化,
        新研究优先 rce_asof，覆盖以目录为准。"""
        name = factor.split(".", 1)[1]
        path = os.path.join(self.root, factor.split(".")[0], f"{name}.parquet")
        if not os.path.exists(path):
            raise KeyError(f"rce factor not materialized: {name} (see rce/manifest.json)")
        df = pd.read_parquet(path, filters=[("ym", "=", int(ym_raw))])   # rce ym 键=int
        if df.empty:
            raise KeyError(f"rce.{name}: no rows for ym={ym_raw}")
        return df.set_index("ts_code")["value"].sort_index()

    def _pit_filtered(self, factor, ym_raw, base_dir=None, label="pit"):
        """按 ym/期型/日期过滤 pit 长表 → DataFrame(原样含 trade_date/ts_code/value)。"""
        name = factor.split(".", 1)[1]
        pdir = base_dir or self._pit_v7_dir
        path = os.path.join(pdir, f"{name}.parquet")
        if not os.path.exists(path):
            raise KeyError(f"{label} factor not materialized: {name} (see {os.path.basename(pdir)}/manifest.json)")
        key = str(ym_raw).replace("-", "").upper().strip()
        if key.isdigit() and len(key) == 8:
            filters = [("trade_date", "=", int(key))]
        elif key.endswith("M15") and len(key) >= 9:
            filters = [("ym", "=", int(key[:6])), ("period_type", "=", "M15")]
        elif key.endswith("ME") and len(key) >= 8:
            filters = [("ym", "=", int(key[:6])), ("period_type", "=", "ME")]
        else:
            filters = [("ym", "=", int(key[:6])), ("period_type", "=", "ME")]
        df = pd.read_parquet(path, filters=filters)
        if df.empty:
            raise KeyError(f"pit.{name}: no rows for ym/date={ym_raw}")
        return df

    def _pit_series(self, factor, ym_raw, base_dir=None, label="pit"):
        """pit.<name>/pit_v8.<name> 截面 → Series(index=ts_code)。支持 'YYYY-MM'/'YYYYMM'(默认ME), 'YYYY-MM-M15', 'YYYYMMDD'。"""
        df = self._pit_filtered(factor, ym_raw, base_dir=base_dir, label=label)
        from fmdata.factor_snapshot import release_info
        result = df.set_index("ts_code")["value"].sort_index()
        if "trade_date" not in df:
            raise KeyError("missing trade_date")
        result.attrs.update(release_info(self.root,factor,df.trade_date.unique()))
        return result

    def pit_period_dates(self, factor, ym_raw, base_dir=None, label="pit"):
        """截面实际交易日: 与 _pit_series 同一过滤口径, 返回 Series(index=ts_code → 'YYYYMMDD')。
        2026-12-18 fmguard/UAT 加固:
          - 缺 trade_date 列 / 存在空或非法 trade_date → KeyError(绝不臆造日期,
            也不把空值转成字符串 'nan' 输出);
          - 同一期出现多个交易日 → KeyError(拒绝猜其中之一);
          - 同期重复 ts_code → KeyError(不静默取 last)。"""
        df = self._pit_filtered(factor, ym_raw, base_dir=base_dir, label=label)
        if "trade_date" not in df.columns:
            raise KeyError(f"{label} {factor}: parquet 缺 trade_date 列, 无法给出实际交易日")
        td = pd.to_numeric(df["trade_date"], errors="coerce")
        if td.isna().any():
            raise KeyError(f"{label} {factor}: 该期存在空/非法 trade_date, 拒绝臆造日期")
        dates = td.astype("int64").astype(str)
        uniq = sorted(set(dates.unique()))
        if len(uniq) != 1:
            raise KeyError(f"{label} {factor}: 同一期出现多个交易日 {uniq}, 拒绝猜测")
        if df["ts_code"].duplicated().any():
            raise KeyError(f"{label} {factor}: 同期存在重复 ts_code, 拒绝静默去重")
        s = pd.Series(dates.to_numpy(), index=pd.Index(df["ts_code"].to_numpy()))
        return s.sort_index()

    @staticmethod
    def _ym_compact(ym):
        """'2026-10'|'202610' → '202610' (parquet 层原生键)。"""
        return str(ym).replace("-", "")

    def cross_section_by_id(self, factor_id, ym, allow_nonpit=True):
        """单因子单月截面 → pd.Series(index=ts_code)。
        factor_id: 'cons.<col>' | 'cjpy.<name>' | 'htsc.<slug>' | 'rce.<name>'; ym='YYYY-MM'(或 YYYYMM)。
        cjpy.*/htsc.* 默认抛 PermissionError(非PIT围栏), allow_nonpit=True 放行+审计。
        rce.*、pit_v8.* 与 SUE 待复核截面受严格模式限制。"""
        from fmdata.factor_snapshot import name_check
        name_check(factor_id.split(".",1)[-1])
        if allow_nonpit is False and factor_id.startswith(("rce.","rce_asof.","pit_v8.")):
            raise PermissionError("unverified or delayed factor")
        ymc = self._ym_compact(ym)
        if factor_id.startswith(("cjpy.", "htsc.", "cons.", "rce.", "rce_asof.")):
            from fmdata.factor_snapshot import period
            ymc, kind = period(self.root, ym)
            if kind != "ME":
                raise ValueError("this source requires a month-end anchor")
        if factor_id.startswith("cons."):
            col = factor_id.split(".", 1)[1]
            df = self._cons_df()
            if col not in df.columns:
                raise KeyError(f"cons factor not found: {col} (cols={list(df.columns)})")
            sub = df[df.ym == ymc]
            if sub.empty or not sub[col].notna().any():
                raise KeyError(f"cons.{col}: no rows for ym={ymc}")
            return sub.set_index("ts_code")[col].sort_index()
        if factor_id.startswith("cjpy."):
            self._nonpit_guard(factor_id, allow_nonpit)
            return self._cjpy_series(factor_id, ymc)
        if factor_id.startswith("htsc."):
            self._nonpit_guard(factor_id, allow_nonpit, audit_paths=(_HTSC_DIR, _HTSC_AUDIT))
            return self._htsc_series(factor_id, ymc)
        if factor_id.startswith(("rce.","rce_asof.")):
            from fmdata.factor_snapshot import release_info
            result = self._rce_series(factor_id, ymc)
            result.attrs.update(release_info(self.root,factor_id,[]))
            return result
        if factor_id.startswith("pit."):
            result = self._pit_series(factor_id, ym)
            if allow_nonpit is False and result.attrs.get("pit_verified") is False:
                raise PermissionError("under review")
            return result
        if factor_id.startswith("pit_v8."):
            return self._pit_series(factor_id, ym, base_dir=self._pit_v8_dir, label="pit_v8")
        raise NotImplementedError(
            f"namespace of '{factor_id}' not in P1 unified layer (cons./cjpy./htsc.); "
            f"ts/sw2 用 cross_section(month, factors) / sw_panel(table, month, columns)")

    def factor_history_by_id(self, factor_id, ts_code, allow_nonpit=True, period_type="ME"):
        """单因子单股全史 → pd.Series(index='YYYY-MM')。
        factor_id: 'cons.<col>' | 'cjpy.<name>' | 'htsc.<slug>' | 'rce.<name>'
                 | 'pit.<name>' | 'pit_v8.<name>' | 'sw2.CN_ASHARE_ML_VIT'(别名 sw2.VIT量价)。
        cjpy.*/htsc.* PIT 围栏同上。
        period_type(2026-12-14 B3 新增, 仅 pit.*/pit_v8.*/sw2.CN_ASHARE_ML_VIT 三个双周分支生效):
          'ME'(默认, 与旧版行为 100% 一致) | 'M15'(月中序列) | None(不过滤期型,
          索引改用 trade_date 字符串)。"""
        from fmdata.factor_snapshot import name_check,release_info
        name_check(factor_id.split(".",1)[-1])
        if allow_nonpit is False and factor_id.startswith(("rce.","rce_asof.","pit_v8.")):
            raise PermissionError("unverified or delayed factor")
        if factor_id.startswith("cons."):
            col = factor_id.split(".", 1)[1]
            df = self._cons_df()
            if col not in df.columns:
                raise KeyError(f"cons factor not found: {col}")
            sub = df[df.ts_code == ts_code]
            if sub.empty:
                raise KeyError(f"cons.{col}: no rows for {ts_code}")
            s = sub.set_index("ym")[col].sort_index()
            s.index = s.index.str[:4] + "-" + s.index.str[4:]
            return s
        if factor_id.startswith("cjpy."):
            self._nonpit_guard(factor_id, allow_nonpit)
            name = factor_id.split(".", 1)[1]
            path = os.path.join(self._cjpy_dir, f"{name}.parquet")
            if not os.path.exists(path):
                raise KeyError(f"cjpy factor not materialized: {name}")
            df = pd.read_parquet(path, filters=[("ts_code", "=", ts_code)])
            if df.empty:
                raise KeyError(f"cjpy.{name}: no rows for {ts_code}")
            s = df.set_index("ym")["value"].sort_index().replace([float("inf"), -float("inf")], float("nan"))
            s.index = s.index.str[:4] + "-" + s.index.str[4:]
            return s
        if factor_id.startswith("htsc."):
            self._nonpit_guard(factor_id, allow_nonpit, audit_paths=(_HTSC_DIR, _HTSC_AUDIT))
            name = factor_id.split(".", 1)[1]
            path = os.path.join(self._htsc_dir, f"{name}.parquet")
            if not os.path.exists(path):
                raise KeyError(f"htsc factor not materialized: {name}")
            df = pd.read_parquet(path, filters=[("ts_code", "=", ts_code)])
            if df.empty:
                raise KeyError(f"htsc.{name}: no rows for {ts_code}")
            s = df.set_index("ym")["value"].sort_index()
            s.index = s.index.str[:4] + "-" + s.index.str[4:]
            return s
        if factor_id.startswith(("rce.","rce_asof.")):
            name = factor_id.split(".", 1)[1]
            path = os.path.join(self.root, factor_id.split(".")[0], f"{name}.parquet")
            if not os.path.exists(path):
                raise KeyError(f"rce factor not materialized: {name} (see rce/manifest.json)")
            df = pd.read_parquet(path, filters=[("ts_code", "=", ts_code)])
            if df.empty:
                raise KeyError(f"rce.{name}: no rows for {ts_code}")
            df.attrs.update(release_info(self.root, factor_id, []))
            s = df.set_index("ym")["value"].sort_index()
            s.index = s.index.astype(str).str[:4] + "-" + s.index.astype(str).str[4:]
            return s
        if factor_id.startswith("pit."):
            name = factor_id.split(".", 1)[1]
            path = os.path.join(self._pit_v7_dir, f"{name}.parquet")
            if not os.path.exists(path):
                raise KeyError(f"pit factor not materialized: {name} (see pit_v7/manifest.json)")
            filters = [("ts_code", "=", ts_code)]
            if period_type is not None:
                filters.append(("period_type", "=", period_type))
            df = pd.read_parquet(path, filters=filters)
            if df.empty:
                raise KeyError(f"pit.{name}: no rows for {ts_code}")
            meta=release_info(self.root, factor_id, df.trade_date.unique())
            if allow_nonpit is False and meta.get("pit_verified") is False:
                raise PermissionError("unverified factor history")
            df.attrs.update(meta)
            if period_type is None:
                s = df.set_index("trade_date")["value"].sort_index()
                s.index = s.index.astype(str)
                return s
            s = df.set_index("ym")["value"].sort_index()
            s.index = s.index.astype(str).str[:4] + "-" + s.index.astype(str).str[4:]
            return s
        if factor_id.startswith("pit_v8."):
            name = factor_id.split(".", 1)[1]
            path = os.path.join(self._pit_v8_dir, f"{name}.parquet")
            if not os.path.exists(path):
                raise KeyError(f"pit_v8 factor not materialized: {name} (see pit_v8/manifest.json)")
            filters = [("ts_code", "=", ts_code)]
            if period_type is not None:
                filters.append(("period_type", "=", period_type))
            df = pd.read_parquet(path, filters=filters)
            if df.empty:
                raise KeyError(f"pit_v8.{name}: no rows for {ts_code}")
            meta=release_info(self.root, factor_id, df.trade_date.unique())
            if allow_nonpit is False and meta.get("pit_verified") is False:
                raise PermissionError("unverified factor history")
            df.attrs.update(meta)
            if period_type is None:
                s = df.set_index("trade_date")["value"].sort_index()
                s.index = s.index.astype(str)
                return s
            s = df.set_index("ym")["value"].sort_index()
            s.index = s.index.astype(str).str[:4] + "-" + s.index.astype(str).str[4:]
            return s
        if factor_id.startswith("sw."):
            raise KeyError("sw.* 已退役，禁止与 sw2.* 自动拼接")
        if factor_id.startswith("sw2."):
            name = factor_id.split(".", 1)[1]
            if name in _SW_ML:
                folder, key = _SW_ML[name]
                path = os.path.join(self.root, folder, key + ".parquet")
                if not os.path.exists(path):
                    raise KeyError(f"sw2.{key} not materialized (see {folder}/manifest.json)")
                filters = [("ts_code", "=", ts_code)]
                if period_type is not None:
                    filters.append(("period_type", "=", period_type))
                df = pd.read_parquet(path, filters=filters)
                if df.empty:
                    raise KeyError(f"sw2.{key}: no rows for {ts_code}")
                if period_type is None:
                    s = df.set_index("trade_date")["value"].sort_index()
                    s.index = s.index.astype(str)
                    return s
                s = df.set_index("ym")["value"].sort_index()
                s.index = s.index.astype(str).str[:4] + "-" + s.index.astype(str).str[4:]
                return s
        raise NotImplementedError(
            f"namespace of '{factor_id}' not in P1 unified layer; "
            f"ts 用 factor_history(factor, start, end)")

    def universe(self, ym):
        """CSI1800 统一网格当月股票清单 (spine: 300∪500∪1000 PIT 并集, 恰 1800 只)。"""
        ymc = self._ym_compact(ym)
        if self._spine_path is None:
            hits = sorted(glob.glob(os.path.join(self._csi_dir, "spine_1800_*.parquet")))
            if not hits:
                raise FileNotFoundError(f"spine parquet not found under {self._csi_dir}")
            if len(hits) > 1:
                raise RuntimeError(f"multiple spine parquets, ambiguous: {hits}")
            self._spine_path = hits[0]
        sp = pd.read_parquet(self._spine_path, filters=[("ym", "=", ymc)])
        if sp.empty:
            raise KeyError(f"spine has no ym={ymc} (initial window 202101..202610, cron 月度扩)")
        return sorted(sp.ts_code.tolist())

    def returns(self, ym):
        """月度收益截面 → pd.Series(index=ts_code, values=pct_chg)。ym='YYYY-MM'。
        源=store/factors/monthly_returns.csv (宇宙=历史并集, 无数据股为 NaN)。"""
        if self._returns_cache is None:
            self._returns_cache = pd.read_csv(
                os.path.join(self.root, "monthly_returns.csv"),
                dtype={"ts_code": str, "ym": str, "trade_date": str})
        ym_s = str(ym)
        ymm = ym_s if "-" in ym_s else f"{ym_s[:4]}-{ym_s[4:]}"
        sub = self._returns_cache[self._returns_cache.ym == ymm]
        if sub.empty:
            raise KeyError(f"monthly_returns has no ym={ymm}")
        s = sub.set_index("ts_code")["pct_chg"]
        return s[~s.index.duplicated(keep="last")].sort_index()

    def meta(self, factor_id):
        """catalog 元数据 (含 universe/delay 口径三元组字段 + pit_status)。
        2026-12-14(B3) 别名归一: sw2.VIT量价 → sw2.CN_ASHARE_ML_VIT 查目录。"""
        if self._catalog_cache is None:
            self._catalog_cache = pd.read_csv(
                os.path.join(self.root, "factor_catalog.csv"), dtype=str).fillna("")
        fid = factor_id
        if fid.startswith("sw."):
            raise KeyError("retired sw.*")
        if fid.startswith("sw2.") and fid.partition(".")[2] in _SW_ML:
            fid = "sw2." + _SW_ML[fid.partition(".")[2]][1]
        row = self._catalog_cache[self._catalog_cache.factor_id == fid]
        if row.empty:
            raise KeyError(f"factor_id not in catalog: {factor_id} (未注册=不存在)")
        return row.iloc[0].to_dict()

    def coverage(self, factor_id=None):
        """覆盖矩阵。factor_id=None → 各层 coverage 文件路径 dict;
        'cons.X'/'cjpy.X' → pd.Series(index=ym, values=覆盖比例)。"""
        if factor_id is None:
            return {
                "cons": os.path.join(self._csi_dir, "cons7_monthly_coverage.csv"),
                "cjpy": os.path.join(self._cjpy_dir, "coverage.csv"),
            }
        if factor_id.startswith("cons."):
            name = factor_id.split(".", 1)[1]
            df = pd.read_csv(os.path.join(self._csi_dir, "cons7_monthly_coverage.csv"),
                             dtype={"ym": str})
            if name not in df.columns:
                raise KeyError(f"cons coverage has no column {name}")
            s = df.set_index("ym")[name]
        elif factor_id.startswith("cjpy."):
            name = factor_id.split(".", 1)[1]
            df = pd.read_csv(os.path.join(self._cjpy_dir, "coverage.csv"))
            col = "factor" if "factor" in df.columns else df.columns[0]
            sub = df[df[col] == name]
            if sub.empty:
                raise KeyError(f"cjpy coverage has no factor {name}")
            s = sub.drop(columns=[col]).iloc[0]
            s.index = s.index.astype(str)
        else:
            raise NotImplementedError("coverage() P1 supports cons.*/cjpy.*; ts/sw2 见 coverage_*.csv 审计产物")
        return s.astype(float).sort_index()

    # ---------- P3 统一调度器 (DESIGN §3; 2026-11-06 增量, 只加不改) ----------

    def _sw_column_series(self, name, ymm):
        """sw./sw2. 单列 → Series(index=ts_code)。列在 raw/chip/neutral/sw2_indrot 由 parquet schema 判定;
        旧 sw16 专用列(筹码中文名)不在 v2 表 → KeyError 指回 facade, 不跨库嫁接;
        sw2_indrot 为个股级 CSI1800 网格(非全A)。
        2026-12-14(B3): 开放 sw_neutral 10 个 *_中性 风格中性化因子; 缺表跳过(测试/未同步环境)。"""
        for table in ("raw", "chip", "neutral", "sw2_indrot"):
            path = self._sw_table_path(table)
            if not os.path.exists(path):
                continue
            if name in pq.read_schema(path).names:
                df = self.sw_panel(table, ymm, columns=["ts_code", name])
                if df.empty:
                    raise KeyError(f"sw_panel({table!r}) has no rows for ym={ymm}")
                s = df.set_index("ts_code")[name]
                return s[~s.index.duplicated(keep="last")].sort_index()
        raise KeyError(
            f"column '{name}' not in sw raw/chip/neutral/sw2_indrot 月度宽表 (sw. 行业轮动v1/旧筹码列走 "
            f"factor_query facade / sw_factor_value.csv, 勿与本层混口径)")

    def cross_section_any(self, factor_id, ym, allow_nonpit=True):
        """统一单因子单月截面 → DataFrame(ts_code, value)。按命名空间分发 (DESIGN §3 P3):
        ts.<name>   → cross_section(month, [name])   (ts202, 该月实际最后交易日)
        sw2.<col> → sw_panel(raw|chip|neutral, month, [col])
                               (sw2.*_中性 = sw_neutral 风格中性化, 2026-12-14 B3 开放)
        cons.<col>  → cross_section_by_id
        cjpy.<name> → cross_section_by_id (继承非PIT围栏: 默认 PermissionError,
                      allow_nonpit=True 放行+审计落 audit.log)
        htsc.<slug> → cross_section_by_id (华泰智研金工因子, 非PIT围栏同 cjpy)
        rce.<name> → cross_section_by_id (RCE六因子, 按版本和披露期核验)
        ym: 'YYYY-MM' 或 'YYYYMM'。"""
        if factor_id.startswith("sw."):
            raise KeyError("sw.* 已退役，禁止与 sw2.* 自动拼接")
        ym_s = str(ym)
        ymm = ym_s if "-" in ym_s else f"{ym_s[:4]}-{ym_s[4:]}"
        if factor_id.startswith("ts."):
            name = factor_id.split(".", 1)[1]
            from fmdata.factor_snapshot import ts_snapshot
            df = ts_snapshot(self.root, name, ym_s)
            s = df.set_index("ts_code")["factor_value"]
            s.attrs["observation_date"] = str(df.trade_date.iloc[0])
        elif factor_id.startswith(("sw.", "sw2.")):
            col = factor_id.split(".", 1)[1]
            if col in _SW_ML:
                folder, key = _SW_ML[col]
                s = self._pit_series(
                    folder + "." + key,
                    ym_s,
                    base_dir=os.path.join(self.root, folder),
                    label=folder,
                )
            else:
                from fmdata.factor_snapshot import period, sw_mid
                month, kind = period(self.root, ym_s)
                if kind == "ME":
                    s = self._sw_column_series(col, month[:4]+"-"+month[4:])
                else:
                    s = sw_mid(self.root, col, ym_s)
        elif factor_id.startswith(("cons.", "cjpy.", "htsc.", "rce.", "rce_asof.", "pit.", "pit_v8.")):
            s = self.cross_section_by_id(factor_id, ym_s, allow_nonpit=allow_nonpit)
        else:
            raise NotImplementedError(
                f"unknown namespace in '{factor_id}' (expect ts./sw2./cons./cjpy./htsc./rce./pit./pit_v8.)")
        out = pd.DataFrame({"ts_code": s.index.astype(str), "value": s.to_numpy()})
        out.attrs.update(s.attrs)
        return out.sort_values("ts_code", kind="mergesort").reset_index(drop=True)


def _ymd(x):
    """'2026-09-30'|'20260930'|20260930|int → int 20260930。"""
    return int(str(x).replace("-", ""))
