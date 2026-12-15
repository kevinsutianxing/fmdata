#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""fmdata store CSV -> Parquet 双格式转换器(2026-11-18)

目标:给存量 CSV 数据集生成 zstd 压缩 parquet 副本,读取快 3-10 倍、体积约 1/4。
零破坏设计:
  - 原 CSV 一律保留(recipe 刷新链、代码内 read_csv、研究脚本全部不受影响);
  - server /data/{name} 端点仅当 parquet 的 mtime >= csv 的 mtime 时才读 parquet,
    否则自动回退 CSV —— auto-refresh 刷新 CSV 后旧 parquet 自动失效,不会出陈旧数据;
  - 幂等:parquet 已比 CSV 新则跳过;--force 强制重转;
  - 大文件分块读取(chunksize),单文件内存占用有界(1.1G CSV 也不会 OOM)。

用法:
  python3 convert_store_parquet.py --dry-run        # 只看范围
  python3 convert_store_parquet.py                  # 转换(默认阈值 10MB)
  python3 convert_store_parquet.py --min-mb 1       # 调低阈值
"""
import argparse
import json
import os
import re
import sys
import time

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

STORE = "/data/fmdata/store"
MANIFEST = "/data/fmdata/store/.parquet_manifest.json"

# 这 3 个文件由 convert_monthly_to_parquet.py 按固定 schema 和排序单独维护,转换器不碰
# (碰了会把申万月末表的列序/排序打乱,下游 FactorStore 按固定 schema 读)。
EXCLUDED_FILES = {"sw_raw_monthend_v2.csv", "sw_chip_monthend_v2.csv", "sw_neutral_monthend.csv"}

# 2026-12-15:pyarrow 的列类型只看第一块(8MB)。某列在第一块里整列为空,就被推成 null 型,后面一有值就报
# "CSV conversion error to null"(report_rc_full_history.csv 的 max_price:前 8MB 全空,第 53947 行才有第一个 15.0)。
# 这种列由 _resolve_null_types 按整列实际取值定型;下面三条只认 pyarrow 一定能解析的写法(不带空白、千分位)。
_INT_RE = re.compile(r"^[+-]?\d+$")
_NUM_RE = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$")
_INT64 = (-(2 ** 63), 2 ** 63 - 1)


def iter_csvs(min_bytes):
    for root, _, files in os.walk(STORE):
        rel_root = os.path.relpath(root, STORE)
        # _snapshots/ = research snapshot 冻结证据(原始字节+hash 语义),绝不触碰;
        # RETIRED = 已退役数据源,不浪费算力;.bak 目录 = 人工留底,同样不碰。
        if rel_root.startswith("_snapshots") or "RETIRED" in rel_root or ".bak" in rel_root:
            continue
        for fn in sorted(files):
            if not fn.endswith(".csv") or "RETIRED" in fn:
                continue
            if fn in EXCLUDED_FILES or ".bak" in fn or ".tmp" in fn:
                continue
            p = os.path.join(root, fn)
            try:
                sz = os.path.getsize(p)
            except OSError:
                continue
            if sz < min_bytes:
                continue
            yield p, sz


def looks_like_json(path):
    """整个文件是一个 JSON 文档（不是 CSV）：去掉首尾空白后以 { 或 [ 开头、以配对的 } 或 ] 结尾。
    只在 CSV 解析失败后调用，用来区分「扩展名叫 .csv、内容其实是 JSON」和真损坏。
    不整份解析：cron 给转换器的内存帽是 600M，32MB 的 JSON 展开成对象可能超帽。"""
    pair = {b"{": b"}", b"[": b"]"}
    try:
        with open(path, "rb") as f:
            head = f.read(4096).lstrip()
            if not head or head[:1] not in pair:
                return False
            f.seek(0, os.SEEK_END)
            f.seek(max(0, f.tell() - 4096))
            return f.read().rstrip()[-1:] == pair[head[:1]]
    except OSError:
        return False


def _is_valid_parquet(path: str) -> bool:
    """parquet 元数据可读才算好文件:旧 parquet 写坏(半截/垃圾字节)时据此自动重转。"""
    try:
        pq.read_metadata(path)
        return True
    except Exception:  # noqa: BLE001
        return False


def _null_typed_columns(csv_path, read_opts, parse_opts):
    """第一块里整列为空、被 pyarrow 推成 null 型的列名(只读第一块,拿表头的类型推断结果)。"""
    from pyarrow import csv as pacsv
    with pacsv.open_csv(csv_path, read_options=read_opts, parse_options=parse_opts) as reader:
        return [f.name for f in reader.schema if pa.types.is_null(f.type)]


def _resolve_null_types(csv_path, names, read_opts, parse_opts):
    """这些列整列按字符串扫一遍,按实际取值定型:整列都空 → null;全是 int64 范围内的整数 → int64;
    全是数值 → double;否则 → string。只认 pyarrow 一定能解析的写法,所以正式转换时不会再报 conversion error。
    只读这些列、按块消费,内存不随文件增长(2026-12-15 实测 report_rc 490MB:2.3 秒)。"""
    from pyarrow import csv as pacsv
    stat = {n: [0, True, True] for n in names}  # 非空值个数 / 全是整数 / 全是数值
    conv = pacsv.ConvertOptions(include_columns=list(names), column_types={n: pa.string() for n in names})
    with pacsv.open_csv(csv_path, read_options=read_opts, parse_options=parse_opts, convert_options=conv) as reader:
        for batch in reader:
            for n in names:
                s = stat[n]
                if not s[2]:  # 已经见到非数值,这列定下来是 string,不用再看
                    continue
                for v in batch.column(n).to_pylist():
                    if not v:
                        continue
                    s[0] += 1
                    if s[1] and not (_INT_RE.match(v) and _INT64[0] <= int(v) <= _INT64[1]):
                        s[1] = False
                    if not s[1] and not _NUM_RE.match(v):
                        s[2] = False
                        break
    return {n: (pa.null() if seen == 0 else pa.int64() if is_int else pa.float64() if is_num else pa.string())
            for n, (seen, is_int, is_num) in stat.items()}


def convert(csv_path, force=False):
    """CSV -> .parquet(zstd),pyarrow 原生流式:内存恒定 ≈ block_size 级,不随文件增长。

    2026-11-18 教训:旧 pandas chunksize 版在宽表(100+列)上每块都要物化+类型推断,
    2-3 个并发大文件就把 3.6G 主机顶到 OOM(convert 进程被 SIGKILL、fmdata 响应 6s+)。
    pyarrow.csv.open_csv 按 RecordBatch 迭代直写 ParquetWriter,无 pandas 中间层。
    2026-12-14 加固:
      - 先写 .tmp.<pid> 临时文件,元数据校验通过才 os.replace 到正式名(失败零破坏,
        绝不删已有 parquet;损坏的旧 parquet 不再被 SKIP_FRESH 永久跳过,自动重转);
      - 单线程 8MB 块(600M~900M cgroup 下不再 OOM);每次转换后释放 Arrow 内存池。
      - 2026-12-15:第一块里整列为空的列(前面全空的 max_price 这种)先按整列定型,不再 conversion error to null。
    """
    pq_path = csv_path[:-4] + ".parquet"
    csv_m = os.path.getmtime(csv_path)
    if (not force and os.path.exists(pq_path) and os.path.getmtime(pq_path) >= csv_m
            and _is_valid_parquet(pq_path)):
        return "SKIP_FRESH", None, None, None, 0.0

    from pyarrow import csv as pacsv
    tmp_pq = f"{pq_path}.tmp.{os.getpid()}"
    writer = None
    rows = 0
    t0 = time.time()
    try:
        read_opts = pacsv.ReadOptions(block_size=8 * 1024 * 1024, use_threads=False)  # 8MB 单线程块 → 峰值内存有界
        # 引号单元格里含换行(如 fundamentals/irm_qa.csv 互动易问答)时,
        # 默认 newlines_in_values=False 会报 "CSV parser got out of sync with chunker"(2026-12-14 演练抓到)
        parse_opts = pacsv.ParseOptions(newlines_in_values=True)
        # 2026-12-15:第一块里整列为空的列会被推成 null 型,后面一有值就 conversion error to null;先按整列定型
        convert_opts = None
        null_cols = _null_typed_columns(csv_path, read_opts, parse_opts)
        if null_cols:
            convert_opts = pacsv.ConvertOptions(
                column_types=_resolve_null_types(csv_path, null_cols, read_opts, parse_opts))
        with pacsv.open_csv(csv_path, read_options=read_opts, parse_options=parse_opts,
                            convert_options=convert_opts) as reader:
            for batch in reader:
                if writer is None:
                    writer = pq.ParquetWriter(tmp_pq, batch.schema, compression="zstd")
                writer.write_batch(batch)
                rows += batch.num_rows
        if writer is None:  # 空 CSV
            pq.write_table(pa.table({}), tmp_pq, compression="zstd")
        else:
            writer.close()
        writer = None
        if not _is_valid_parquet(tmp_pq):
            raise RuntimeError("generated parquet failed metadata validation")
        os.replace(tmp_pq, pq_path)
        return "OK", rows, os.path.getsize(csv_path), os.path.getsize(pq_path), time.time() - t0
    except Exception as exc:  # 转换失败零破坏:只清本次 tmp 半成品,绝不删已有的 pq_path
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        writer = None
        if os.path.exists(tmp_pq):
            try:
                os.remove(tmp_pq)
            except OSError:
                pass
        if looks_like_json(csv_path):  # 扩展名叫 .csv、内容却是 JSON：它本来就不是 CSV，不算失败
            return "SKIP_JSON", None, None, None, time.time() - t0
        return "FAIL: %s" % str(exc)[:120], None, None, None, time.time() - t0
    finally:
        pa.default_memory_pool().release_unused()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-mb", type=float, default=10.0, help="只转大于该体积的 CSV(默认 10MB)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--limit", type=int, default=0, help="最多处理 N 个(调试)")
    args = ap.parse_args()

    targets = list(iter_csvs(int(args.min_mb * 1024 * 1024)))
    targets.sort(key=lambda x: -x[1])
    total = sum(sz for _, sz in targets)
    print(f"候选 CSV: {len(targets)} 个,合计 {total/1073741824:.2f} GB (阈值 {args.min_mb}MB)", flush=True)
    if args.dry_run:
        for p, sz in targets[:30]:
            print(f"  {sz/1048576:9.1f}MB  {os.path.relpath(p, STORE)}")
        return

    manifest = {}
    if os.path.exists(MANIFEST):
        try:
            manifest = json.load(open(MANIFEST))
        except Exception:
            manifest = {}
    done = 0
    gained = 0
    failed = []
    for p, sz in targets:
        if args.limit and done >= args.limit:
            break
        res = convert(p, force=args.force)
        if len(res) == 5:
            status, rows, csz, psz, secs = res
        else:
            status, rows, csz, psz = res
            secs = 0
        rel = os.path.relpath(p, STORE)
        manifest[rel] = {"status": status.split(":")[0], "rows": rows,
                         "csv_bytes": csz, "parquet_bytes": psz,
                         "converted_at": time.strftime("%Y-%m-%d %H:%M:%S")}
        if status.startswith("OK"):
            done += 1
            gained += (csz or 0) - (psz or 0)
            print(f"OK   {rel}  rows={rows}  {csz/1048576:.1f}MB->{psz/1048576:.1f}MB  {secs:.1f}s", flush=True)
        elif status.startswith("FAIL"):
            failed.append((rel, status))
            print(f"FAIL {rel}  {status}", flush=True)
        elif status == "SKIP_JSON":
            print(f"SKIP {rel}  内容是 JSON 文档、不是 CSV，不转也不算失败", flush=True)
        else:
            print(f"SKIP {rel}", flush=True)

    man_tmp = f"{MANIFEST}.tmp.{os.getpid()}"
    with open(man_tmp, "w") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    os.replace(man_tmp, MANIFEST)
    print(f"\n转换 {done} 个,预估可省 {gained/1073741824:.2f} GB(双份期实际占用另计);失败 {len(failed)}")
    if failed:
        print("失败清单:")
        for rel, st in failed:
            print("  ", rel, st)
        sys.exit(1)


if __name__ == "__main__":
    main()
