"""convert_store_parquet.py：CSV 解析失败时要分清「内容是 JSON」和真损坏（2026-11-28）。

背景：store/fundamentals/consensus_panel_full_history.csv 是单行 JSON、扩展名却是 .csv，
研究脚本按 JSON 读它。转换器每晚 04:40 按 CSV 读它必失败、退出码 1，cron 行的告警分支
就天天往监控群发「fmdata Parquet 转换失败」。"""
import glob
import hashlib
import importlib.util
import json
import os
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "convert_store_parquet.py"


def _load():
    spec = importlib.util.spec_from_file_location("convert_store_parquet_under_test", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_looks_like_json(tmp_path):
    mod = _load()
    cases = {  # 文件名 → (内容, 期望)
        "obj.csv": (b'{"a": [1, 2]}', True),
        "arr.csv": (b"  [\n1,\n2\n]  \n", True),
        "mismatch.csv": (b"[1, 2}", False),
        "csv.csv": (b"a,b\n1,2\n", False),
        "empty.csv": (b"", False),
    }
    for name, (content, want) in cases.items():
        p = tmp_path / name
        p.write_bytes(content)
        assert mod.looks_like_json(str(p)) is want, name
    assert mod.looks_like_json(str(tmp_path / "missing.csv")) is False


def test_json_named_csv_is_skipped_not_failed(tmp_path):
    mod = _load()
    p = tmp_path / "panel.csv"
    p.write_text(json.dumps({"a": [1, 2, 3]}))
    status = mod.convert(str(p))[0]
    assert status == "SKIP_JSON"
    assert not (tmp_path / "panel.parquet").exists()   # 不留半成品


def test_broken_csv_still_fails(tmp_path):
    mod = _load()
    p = tmp_path / "broken.csv"
    p.write_bytes(b"a,b\n1\n")
    status = mod.convert(str(p))[0]
    assert status.startswith("FAIL")
    assert not (tmp_path / "broken.parquet").exists()


def test_normal_csv_still_converts(tmp_path):
    mod = _load()
    p = tmp_path / "ok.csv"
    p.write_bytes(b"a,b\n1,2\n3,4\n")
    status, rows = mod.convert(str(p))[:2]
    assert (status, rows) == ("OK", 2)
    assert pq.read_table(str(tmp_path / "ok.parquet")).num_rows == 2


def test_main_exits_zero_when_only_json_file(tmp_path, monkeypatch, capsys):
    mod = _load()
    store = tmp_path / "store"
    (store / "fundamentals").mkdir(parents=True)
    (store / "fundamentals" / "panel.csv").write_text(json.dumps({"a": [1]}))
    manifest = tmp_path / "manifest.json"
    monkeypatch.setattr(mod, "STORE", str(store))
    monkeypatch.setattr(mod, "MANIFEST", str(manifest))
    monkeypatch.setattr(sys, "argv", ["convert_store_parquet.py", "--min-mb", "0"])
    mod.main()   # 失败清单非空时这里会 sys.exit(1)
    out = capsys.readouterr().out
    assert "SKIP fundamentals/panel.csv" in out
    assert "失败 0" in out
    assert json.loads(manifest.read_text())["fundamentals/panel.csv"]["status"] == "SKIP_JSON"


# ── 2026-12-14 Batch 1 加固新增 ──────────────────────────────────────────

def test_corrupt_fresh_parquet_is_reconverted_not_skipped(tmp_path):
    """损坏的旧 parquet(mtime 新于 csv 但内容垃圾字节)不得被 SKIP_FRESH 永久跳过,要自动重转修复。"""
    mod = _load()
    p = tmp_path / "ok.csv"
    p.write_bytes(b"a,b\n1,2\n3,4\n")
    assert mod.convert(str(p))[0] == "OK"
    pq_path = tmp_path / "ok.parquet"
    pq_path.write_bytes(b"\x00garbage-not-a-parquet-file")
    future = time.time() + 3600
    os.utime(pq_path, (future, future))          # mtime 新于 csv → 旧逻辑会 SKIP_FRESH
    status, rows = mod.convert(str(p))[:2]
    assert (status, rows) == ("OK", 2)
    assert pq.read_metadata(str(pq_path)).num_rows == 2   # 已被重转修复


def test_failed_convert_keeps_existing_good_parquet_and_cleans_tmp(tmp_path, monkeypatch):
    """转换中途失败:绝不删已有完好的 parquet,也不遗留 .tmp.* 半成品。"""
    mod = _load()
    p = tmp_path / "ok.csv"
    p.write_bytes(b"a,b\n1,2\n3,4\n")
    assert mod.convert(str(p))[0] == "OK"
    pq_path = tmp_path / "ok.parquet"
    sha_before = hashlib.sha256(pq_path.read_bytes()).hexdigest()

    real_writer = pq.ParquetWriter

    class BoomWriter:
        def __init__(self, *a, **k):
            self._real = real_writer(*a, **k)

        def write_batch(self, batch):
            raise RuntimeError("boom mid-conversion")

        def close(self):
            self._real.close()

    monkeypatch.setattr(pq, "ParquetWriter", BoomWriter)
    status = mod.convert(str(p), force=True)[0]
    assert status.startswith("FAIL")
    assert not status.startswith("SKIP_FRESH")
    # 已有 parquet 字节级完好
    assert hashlib.sha256(pq_path.read_bytes()).hexdigest() == sha_before
    assert pq.read_metadata(str(pq_path)).num_rows == 2
    # 无 .tmp 半成品残留
    assert glob.glob(str(tmp_path / "*.tmp.*")) == []


def test_iter_csvs_excludes_monthend_and_bak_and_tmp(tmp_path, monkeypatch):
    """iter_csvs 排除三个申万月末表、.bak 文件、.tmp 文件与 .bak 目录。"""
    mod = _load()
    store = tmp_path / "store"
    (store / "factors").mkdir(parents=True)
    body = b"a,b\n1,2\n" * 8          # > min_bytes
    (store / "factors" / "big.csv").write_bytes(body)
    for name in ("sw_raw_monthend_v2.csv", "sw_chip_monthend_v2.csv", "sw_neutral_monthend.csv"):
        (store / "factors" / name).write_bytes(body)
    (store / "factors" / "daily.bak.csv").write_bytes(body)
    (store / "factors" / "wip.tmp.csv").write_bytes(body)
    bak_dir = store / "factors" / "snap.bak"
    bak_dir.mkdir()
    (bak_dir / "big.csv").write_bytes(body)
    snap_dir = store / "_snapshots"
    snap_dir.mkdir()
    (snap_dir / "frozen.csv").write_bytes(body)
    monkeypatch.setattr(mod, "STORE", str(store))
    got = [os.path.relpath(p, str(store)) for p, _ in mod.iter_csvs(10)]
    assert got == [os.path.join("factors", "big.csv")]


def test_quoted_newline_cell_converts_fully(tmp_path):
    """引号单元格内含换行(irm_qa.csv 形态)要整行转成 Parquet,不再报 parser out of sync。"""
    mod = _load()
    p = tmp_path / "qa.csv"
    p.write_bytes(b'a,b\n1,"line1\nline2"\n')
    status, rows = mod.convert(str(p))[:2]
    assert (status, rows) == ("OK", 1)
    tbl = pq.read_table(str(tmp_path / "qa.parquet"))
    assert tbl.num_rows == 1
    assert tbl.column("b").to_pylist() == ["line1\nline2"]   # 内容完整,换行保留
    assert tbl.column("a").to_pylist() == [1]
