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


def convert(csv_path, force=False):
    """CSV -> .parquet(zstd),pyarrow 原生流式:内存恒定 ≈ block_size 级,不随文件增长。

    2026-11-18 教训:旧 pandas chunksize 版在宽表(100+列)上每块都要物化+类型推断,
    2-3 个并发大文件就把 3.6G 主机顶到 OOM(convert 进程被 SIGKILL、fmdata 响应 6s+)。
    pyarrow.csv.open_csv 按 RecordBatch 迭代直写 ParquetWriter,无 pandas 中间层。
    2026-12-14 加固:
      - 先写 .tmp.<pid> 临时文件,元数据校验通过才 os.replace 到正式名(失败零破坏,
        绝不删已有 parquet;损坏的旧 parquet 不再被 SKIP_FRESH 永久跳过,自动重转);
      - 单线程 8MB 块(600M~900M cgroup 下不再 OOM);每次转换后释放 Arrow 内存池。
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
        with pacsv.open_csv(csv_path, read_options=read_opts, parse_options=parse_opts) as reader:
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
