#!/usr/bin/env python3
"""GPU-free benchmark harness for the Cowrie StatePage write path (EXP-04 MLA bf16 shape).

Reproduces the exact 3-shard, 47-layer, 12,544-token MLA bf16 payload from EXP-04
(4,160 + 4,224 + 4,160 tokens x 47 layers x 576 dim x 2 B = 679,182,336 B) using
synthetic high-entropy buffers on a real disk path (default: ~/.cache/cowrie-write-bench),
prints one unified stage-budget table (stage, ms, MB/s, share, method), and measures the
raw sequential write ceiling of the target disk/filesystem.

One-line invocation:
    PYTHONPATH=python python3 bench/bench_write_path.py

Works both before and after write-path patches (auto-detects `durable=` on
`cowrie.save_statepage` via `inspect.signature`).
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import ctypes
import gc
import inspect
import json
import mmap
import os
from pathlib import Path
import platform
import resource
import secrets
import shutil
import subprocess
import sys
import time
from typing import Any

import numpy as np

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT / "python") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "python"))

import cowrie  # noqa: E402

# Exact EXP-04 GLM-4.7-Flash-AWQ MLA bf16 payload geometry:
#   47 layers, block_size=64, head_dim=576, 2 bytes/elem (bf16 -> uint16 stand-in)
#   3 shards: 4160 + 4224 + 4160 = 12,544 aligned tokens = 679,182,336 B
NUM_LAYERS = 47
BLOCK_SIZE = 64
HEAD_DIM = 576
ELEM_BYTES = 2
SHARD_TOKENS = (4160, 4224, 4160)
SHARD_BYTES = tuple(NUM_LAYERS * t * HEAD_DIM * ELEM_BYTES for t in SHARD_TOKENS)
TOTAL_BYTES = sum(SHARD_BYTES)
assert TOTAL_BYTES == 679_182_336

PAGE_ALIGN = 16384
FOOTER_BYTES = 94
MODEL_SHA = "0824c3738e442317bbe35f72cac91a1c6b64626a2d86e91ef1df17333523e33a"
KV_QUANT_BF16 = 10
RUNTIME_ID = "vllm-v1"
LAYOUT_VER = 3

POSIX_FADV_DONTNEED = 4


def _load_libc():
    for name in ("libc.so.6", None):
        try:
            lib = ctypes.CDLL(name, use_errno=True)
            if hasattr(lib, "posix_fadvise"):
                lib.posix_fadvise.argtypes = [ctypes.c_int, ctypes.c_longlong, ctypes.c_longlong, ctypes.c_int]
                lib.posix_fadvise.restype = ctypes.c_int
            if hasattr(lib, "pwrite"):
                lib.pwrite.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_longlong]
                lib.pwrite.restype = ctypes.c_ssize_t
            return lib
        except OSError:
            continue
    return None


_LIBC = _load_libc()


def mb_s(nbytes: int, secs: float) -> float:
    return (nbytes / 1e6) / secs if secs > 0.0 else 0.0


def align_16kb(n: int) -> int:
    return (n + PAGE_ALIGN - 1) & ~(PAGE_ALIGN - 1)


def get_mount_info(path: Path) -> dict[str, str]:
    info = {"target": "?", "source": "?", "fstype": "?", "options": "?"}
    try:
        out = subprocess.check_output(
            ["findmnt", "-no", "TARGET,SOURCE,FSTYPE,OPTIONS", "-T", str(path)],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        parts = out.split(None, 3)
        if len(parts) >= 3:
            info["target"] = parts[0]
            info["source"] = parts[1]
            info["fstype"] = parts[2]
            info["options"] = parts[3] if len(parts) > 3 else ""
    except Exception:
        pass
    return info


def get_cpu_model() -> str:
    try:
        with open("/proc/cpuinfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def minflt() -> int:
    return resource.getrusage(resource.RUSAGE_SELF).ru_minflt


def evict_file_cache(path: Path) -> None:
    if _LIBC is None or not hasattr(_LIBC, "posix_fadvise"):
        return
    fd = os.open(str(path), os.O_RDONLY)
    try:
        _LIBC.posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED)
    finally:
        os.close(fd)


def write_all_fd(fd: int, buf: memoryview | bytes | bytearray) -> None:
    mv = memoryview(buf).cast("B")
    total = len(mv)
    written = 0
    while written < total:
        # Cap per-call slice to 1 GiB (Linux write(2) max is 0x7ffff000)
        n = os.write(fd, mv[written : written + (1 << 30)])
        if n <= 0:
            raise OSError("short write(2) returned 0")
        written += n


def pwrite_all_raw(fd: int, base_addr: int, length: int, offset: int, chunk: int = 16 * 1024 * 1024) -> None:
    if _LIBC is None or not hasattr(_LIBC, "pwrite"):
        raise RuntimeError("libc pwrite unavailable")
    done = 0
    while done < length:
        take = min(chunk, length - done)
        n = _LIBC.pwrite(fd, ctypes.c_void_p(base_addr + done), take, offset + done)
        if n <= 0:
            err = ctypes.get_errno()
            raise OSError(err, os.strerror(err))
        done += int(n)


def settle(do_settle: bool, secs: float = 2.0) -> None:
    if do_settle:
        os.sync()
        time.sleep(secs)


def make_synthetic_kv_pool(payload_mode: str, num_blocks: int = 256) -> list[np.ndarray]:
    """Create 47 synthetic paged MLA KV layers `(num_blocks, 64, 576)` uint16."""
    rng = np.random.default_rng(42)
    if payload_mode == "incompressible":
        base = rng.integers(0, 65536, size=(num_blocks, BLOCK_SIZE, HEAD_DIM), dtype=np.uint16)
    elif payload_mode == "bf16-kv":
        # Realistic MLA bf16 distribution: random sign, clustered exponent 118..129, random 7-bit mantissa
        r = rng.integers(0, 65536, size=(num_blocks, BLOCK_SIZE, HEAD_DIM), dtype=np.uint16)
        sign = r & np.uint16(0x8000)
        exp_off = ((r >> np.uint16(7)) & np.uint16(0x7)) + ((r >> np.uint16(10)) & np.uint16(0x3))
        exp = (np.uint16(118) + exp_off) << np.uint16(7)
        mant = r & np.uint16(0x007F)
        base = (sign | exp | mant).astype(np.uint16)
    else:
        raise ValueError(f"Unsupported payload mode: {payload_mode}")
    return [base ^ np.uint16((l * 997 + 13) & 0xFFFF) for l in range(NUM_LAYERS)]


def make_shard_slots(num_blocks: int = 256) -> list[tuple[int, np.ndarray, np.ndarray, np.ndarray]]:
    out = []
    for s_idx, n_toks in enumerate(SHARD_TOKENS):
        n_blks = n_toks // BLOCK_SIZE
        blk_ids = (np.arange(n_blks, dtype=np.int64) * 3 + s_idx) % num_blocks
        offs = np.arange(BLOCK_SIZE, dtype=np.int64)
        slots = (blk_ids[:, None] * BLOCK_SIZE + offs[None, :]).reshape(-1)
        out.append((n_toks, blk_ids, slots // BLOCK_SIZE, slots % BLOCK_SIZE))
    return out


def bench_python_staging(
    kv_layers: list[np.ndarray],
    shard_slots: list[tuple[int, np.ndarray, np.ndarray, np.ndarray]],
) -> tuple[dict[str, Any], list[np.ndarray]]:
    """Benchmark current 3-copy Python connector staging vs pre-faulted 1D slab."""
    gc.collect()

    # 1. Token-level fancy gather (cowrie_kv_connector.py L986, 47*3 = 141 calls)
    f0 = minflt()
    t0 = time.perf_counter()
    staged: list[tuple[int, list[tuple[str, np.ndarray]]]] = []
    for n_toks, _, blk_idx, blk_off in shard_slots:
        items = []
        for l_idx in range(NUM_LAYERS):
            sliced = kv_layers[l_idx][blk_idx, blk_off, :].reshape(n_toks, HEAD_DIM)
            items.append((f"model.layers.{l_idx:02d}.self_attn.attn", sliced))
        staged.append((n_toks, items))
    dt_gather = time.perf_counter() - t0
    flt_gather = minflt() - f0

    # 2. torch.stack equivalent (L1056)
    f0 = minflt()
    t0 = time.perf_counter()
    stacked_list: list[np.ndarray] = []
    for _, items in staged:
        items.sort(key=lambda kv: kv[0])
        stacked_list.append(np.ascontiguousarray(np.stack([t for _, t in items], axis=0)))
    dt_stack = time.perf_counter() - t0
    flt_stack = minflt() - f0
    del staged
    gc.collect()

    # 3. .view(uint8).numpy().tobytes() (L1058)
    f0 = minflt()
    t0 = time.perf_counter()
    bytes_list = [s.view(np.uint8).tobytes() for s in stacked_list]
    dt_tobytes = time.perf_counter() - t0
    flt_tobytes = minflt() - f0
    del bytes_list
    gc.collect()

    # 4. Proposed flat 1D pre-faulted reusable slab (zero stack, zero tobytes, C-contiguous prefix view)
    max_slab_bytes = max(SHARD_BYTES)
    slab_u8 = np.empty(max_slab_bytes, dtype=np.uint8)
    slab_u8[:] = 0  # pre-fault once (mirrors reusable pinned slab pool)

    f0 = minflt()
    t0 = time.perf_counter()
    for s_idx, (n_toks, blk_ids, _, _) in enumerate(shard_slots):
        n_blks = n_toks // BLOCK_SIZE
        req_bytes = SHARD_BYTES[s_idx]
        slab_view = slab_u8[:req_bytes].view(np.uint16).reshape(NUM_LAYERS, n_blks, BLOCK_SIZE, HEAD_DIM)
        for l_idx in range(NUM_LAYERS):
            np.take(kv_layers[l_idx], blk_ids, axis=0, out=slab_view[l_idx])
        # Verify zero-copy C-contiguous writable memoryview contract
        mv = memoryview(slab_u8[:req_bytes])
        assert not mv.readonly and mv.c_contiguous
    dt_slab = time.perf_counter() - t0
    flt_slab = minflt() - f0
    del slab_u8

    res = {
        "gather_ms": dt_gather * 1e3,
        "gather_minflt": flt_gather,
        "stack_ms": dt_stack * 1e3,
        "stack_minflt": flt_stack,
        "tobytes_ms": dt_tobytes * 1e3,
        "tobytes_minflt": flt_tobytes,
        "current_total_ms": (dt_gather + dt_stack + dt_tobytes) * 1e3,
        "slab_gather_ms": dt_slab * 1e3,
        "slab_minflt": flt_slab,
    }
    return res, stacked_list


def bench_rust_and_os_stages(
    work_dir: Path,
    stacked_list: list[np.ndarray],
    do_settle: bool,
) -> dict[str, Any]:
    """Measure live cowrie.save_statepage, isolated Merkle/HMAC, OS write/fsync/dir-fsync, and load."""
    payload_mvs = [memoryview(s.view(np.uint8).ravel()) for s in stacked_list]
    has_durable_kw = "durable" in inspect.signature(cowrie.save_statepage).parameters

    # Warm up Rust SHA-NI worker pool once
    warm_p = work_dir / "_warm.state.cowrie"
    cowrie.save_statepage(
        str(warm_p), MODEL_SHA, "f" * 64, 64, payload_mvs[0][: 16 * 1024 * 1024],
        kv_quant=KV_QUANT_BF16, ssm_dtype=0, runtime_id=RUNTIME_ID, layout_ver=LAYOUT_VER,
    )
    warm_p.unlink(missing_ok=True)

    # 1. Live cowrie.save_statepage (sequential 1T, current default durable=True)
    settle(do_settle)
    live_paths: list[Path] = []
    t0 = time.perf_counter()
    for i, (n_toks, mv) in enumerate(zip(SHARD_TOKENS, payload_mvs)):
        p = work_dir / f"live_seq_{i}.state.cowrie"
        p.unlink(missing_ok=True)
        cowrie.save_statepage(
            str(p), MODEL_SHA, f"{100 + i:064x}", n_toks, mv,
            kv_quant=KV_QUANT_BF16, ssm_dtype=0, runtime_id=RUNTIME_ID, layout_ver=LAYOUT_VER,
        )
        live_paths.append(p)
    dt_live_seq = time.perf_counter() - t0

    # 2. Isolate Rust HMAC+header parse (verify_hash=False) and Rust parallel 4 MiB SHA-NI Merkle
    #    (verify_hash=True minus verify_hash=False) on warm page-cache shards.
    t0 = time.perf_counter()
    for i, p in enumerate(live_paths):
        with cowrie.MappedStatePageView(
            str(p), expected_model_sha=MODEL_SHA, expected_doc_cid=f"{100 + i:064x}",
            expected_runtime_id=RUNTIME_ID, expected_kv_quant=KV_QUANT_BF16, verify_hash=False,
        ) as mp:
            assert mp.hmac_verified and mp.state_len == SHARD_BYTES[i]
    dt_open_hmac_only = time.perf_counter() - t0

    t0 = time.perf_counter()
    for i, p in enumerate(live_paths):
        with cowrie.MappedStatePageView(
            str(p), expected_model_sha=MODEL_SHA, expected_doc_cid=f"{100 + i:064x}",
            expected_runtime_id=RUNTIME_ID, expected_kv_quant=KV_QUANT_BF16, verify_hash=True,
        ) as mp:
            assert mp.hmac_verified and mp.state_len == SHARD_BYTES[i]
    dt_load_warm = time.perf_counter() - t0
    dt_merkle_isolated = max(0.0, dt_load_warm - dt_open_hmac_only)

    # 3. Cold NVMe verified load (post POSIX_FADV_DONTNEED)
    for p in live_paths:
        evict_file_cache(p)
    t0 = time.perf_counter()
    for i, p in enumerate(live_paths):
        with cowrie.MappedStatePageView(
            str(p), expected_model_sha=MODEL_SHA, expected_doc_cid=f"{100 + i:064x}",
            expected_runtime_id=RUNTIME_ID, expected_kv_quant=KV_QUANT_BF16, verify_hash=True,
        ) as mp:
            assert mp.state_len == SHARD_BYTES[i]
    dt_load_cold = time.perf_counter() - t0
    for p in live_paths:
        p.unlink(missing_ok=True)

    # 4. Exact OS write-path stage breakdown (matching shard.rs L691-725 syscalls 1:1)
    settle(do_settle)
    page0 = bytes(PAGE_ALIGN)
    footer = bytes(FOOTER_BYTES)
    t_open = 0.0
    t_write = 0.0
    t_fsync = 0.0
    t_rename = 0.0
    t_dir_fsync = 0.0
    os_paths: list[Path] = []
    for i, mv in enumerate(payload_mvs):
        tmp_p = work_dir / f".stage_{i}.tmp"
        fin_p = work_dir / f"stage_{i}.state.cowrie"
        tmp_p.unlink(missing_ok=True)
        fin_p.unlink(missing_ok=True)
        pad_len = align_16kb(len(mv)) - len(mv)
        pad_zeros = bytes(pad_len) if pad_len > 0 else b""

        ts = time.perf_counter()
        fd = os.open(str(tmp_p), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        t_open += time.perf_counter() - ts

        ts = time.perf_counter()
        write_all_fd(fd, page0)
        write_all_fd(fd, mv)
        if pad_len > 0:
            write_all_fd(fd, pad_zeros)
        write_all_fd(fd, footer)
        t_write += time.perf_counter() - ts

        ts = time.perf_counter()
        os.fsync(fd)
        t_fsync += time.perf_counter() - ts
        os.close(fd)

        ts = time.perf_counter()
        os.rename(str(tmp_p), str(fin_p))
        t_rename += time.perf_counter() - ts

        ts = time.perf_counter()
        dfd = os.open(str(work_dir), os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
        t_dir_fsync += time.perf_counter() - ts
        os_paths.append(fin_p)
    for p in os_paths:
        p.unlink(missing_ok=True)

    # 5. Live cowrie.save_statepage with 2-worker ThreadPoolExecutor (exact _io_pool(max_workers=2))
    settle(do_settle)
    def _save_one(idx: int) -> float:
        p = work_dir / f"live_2w_{idx}.state.cowrie"
        p.unlink(missing_ok=True)
        ts = time.perf_counter()
        cowrie.save_statepage(
            str(p), MODEL_SHA, f"{200 + idx:064x}", SHARD_TOKENS[idx], payload_mvs[idx],
            kv_quant=KV_QUANT_BF16, ssm_dtype=0, runtime_id=RUNTIME_ID, layout_ver=LAYOUT_VER,
        )
        d = time.perf_counter() - ts
        p.unlink(missing_ok=True)
        return d

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=2) as pool:
        per_shard_durs = list(pool.map(_save_one, range(3)))
    dt_live_2w_wall = time.perf_counter() - t0
    dt_live_2w_summed = sum(per_shard_durs)

    # 6. Fast path durable=False (live API if available, else 3-worker syscall+Merkle preview)
    settle(do_settle)
    dt_fast_1t = None
    dt_fast_3t_wall = None
    if has_durable_kw:
        t0 = time.perf_counter()
        for i, (n_toks, mv) in enumerate(zip(SHARD_TOKENS, payload_mvs)):
            p = work_dir / f"fast_1t_{i}.state.cowrie"
            p.unlink(missing_ok=True)
            cowrie.save_statepage(
                str(p), MODEL_SHA, f"{300 + i:064x}", n_toks, mv,
                kv_quant=KV_QUANT_BF16, ssm_dtype=0, runtime_id=RUNTIME_ID, layout_ver=LAYOUT_VER,
                durable=False,
            )
            p.unlink(missing_ok=True)
        dt_fast_1t = time.perf_counter() - t0

        settle(do_settle)
        def _fast_one(idx: int) -> None:
            p = work_dir / f"fast_3t_{idx}.state.cowrie"
            p.unlink(missing_ok=True)
            cowrie.save_statepage(
                str(p), MODEL_SHA, f"{400 + idx:064x}", SHARD_TOKENS[idx], payload_mvs[idx],
                kv_quant=KV_QUANT_BF16, ssm_dtype=0, runtime_id=RUNTIME_ID, layout_ver=LAYOUT_VER,
                durable=False,
            )
            p.unlink(missing_ok=True)

        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(_fast_one, range(3)))
        dt_fast_3t_wall = time.perf_counter() - t0
    else:
        # Pre-patch preview: parallel 3T buffered write+rename (no fsync) + isolated Merkle cost
        def _write_nodur(idx: int) -> None:
            tmp_p = work_dir / f".nodur_{idx}.tmp"
            fin_p = work_dir / f"nodur_{idx}.state.cowrie"
            tmp_p.unlink(missing_ok=True)
            fin_p.unlink(missing_ok=True)
            mv = payload_mvs[idx]
            pad_len = align_16kb(len(mv)) - len(mv)
            fd = os.open(str(tmp_p), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            write_all_fd(fd, page0)
            write_all_fd(fd, mv)
            if pad_len > 0:
                write_all_fd(fd, bytes(pad_len))
            write_all_fd(fd, footer)
            os.close(fd)
            os.rename(str(tmp_p), str(fin_p))
            fin_p.unlink(missing_ok=True)

        t0 = time.perf_counter()
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(_write_nodur, range(3)))
        dt_fast_3t_wall = (time.perf_counter() - t0) + dt_merkle_isolated

    return {
        "has_durable_kw": has_durable_kw,
        "merkle_ms": dt_merkle_isolated * 1e3,
        "open_hmac_parse_ms": dt_open_hmac_only * 1e3,
        "os_open_ms": t_open * 1e3,
        "os_write_ms": t_write * 1e3,
        "os_fsync_ms": t_fsync * 1e3,
        "os_rename_ms": t_rename * 1e3,
        "os_dir_fsync_ms": t_dir_fsync * 1e3,
        "os_plus_merkle_sum_ms": (dt_merkle_isolated + t_open + t_write + t_fsync + t_rename + t_dir_fsync) * 1e3,
        "os_plus_merkle_nodurable_1t_ms": (dt_merkle_isolated + t_open + t_write + t_rename) * 1e3,
        "live_save_1t_ms": dt_live_seq * 1e3,
        "live_save_2w_wall_ms": dt_live_2w_wall * 1e3,
        "live_save_2w_summed_ms": dt_live_2w_summed * 1e3,
        "fast_durable_false_1t_ms": dt_fast_1t * 1e3 if dt_fast_1t is not None else None,
        "fast_durable_false_3t_ms": dt_fast_3t_wall * 1e3 if dt_fast_3t_wall is not None else None,
        "load_warm_ms": dt_load_warm * 1e3,
        "load_cold_ms": dt_load_cold * 1e3,
    }


def bench_disk_ceiling(work_dir: Path, payload_mode: str, do_settle: bool) -> dict[str, Any]:
    """Measure raw sequential write ceiling of a single 679,182,336 B file."""
    aligned_len = align_16kb(TOTAL_BYTES)
    # Allocate page-aligned anonymous mmap with +PAGE_ALIGN slack so we can guarantee 16 KB alignment
    mm = mmap.mmap(-1, aligned_len + PAGE_ALIGN)
    base_raw = ctypes.addressof((ctypes.c_char * 1).from_buffer(mm))
    pad = (PAGE_ALIGN - (base_raw % PAGE_ALIGN)) % PAGE_ALIGN
    aligned_addr = base_raw + pad

    # Fill aligned region with realistic payload bytes
    arr = np.frombuffer(mm, dtype=np.uint8, count=aligned_len, offset=pad)
    rng = np.random.default_rng(1337)
    # Fill 16 MiB seed and tile with XOR per block (fast setup, incompressible per 16 MiB)
    seed_blk = rng.integers(0, 256, size=16 * 1024 * 1024, dtype=np.uint8)
    for idx, off in enumerate(range(0, aligned_len, len(seed_blk))):
        take = min(len(seed_blk), aligned_len - off)
        arr[off : off + take] = seed_blk[:take] ^ np.uint8((idx * 37 + 11) & 0xFF)
    if payload_mode == "bf16-kv":
        u16 = arr.view(np.uint16)
        u16[:] = (u16 & np.uint16(0x807F)) | ((np.uint16(118) + ((u16 >> np.uint16(7)) & np.uint16(0x7))) << np.uint16(7))

    res: dict[str, Any] = {}

    # 1. Buffered write() only (page cache, 1T)
    settle(do_settle)
    p = work_dir / "ceil_buf.bin"
    p.unlink(missing_ok=True)
    t0 = time.perf_counter()
    fd = os.open(str(p), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    write_all_fd(fd, memoryview(arr)[:TOTAL_BYTES])
    dt_buf_w = time.perf_counter() - t0
    t1 = time.perf_counter()
    os.fsync(fd)
    dt_buf_fs = time.perf_counter() - t1
    os.close(fd)
    p.unlink(missing_ok=True)
    res["buf_write_ms"] = dt_buf_w * 1e3
    res["buf_fsync_ms"] = dt_buf_fs * 1e3
    res["buf_total_ms"] = (dt_buf_w + dt_buf_fs) * 1e3

    # 2. O_DIRECT 1T + fsync
    o_direct = getattr(os, "O_DIRECT", 0)
    if o_direct and _LIBC is not None and hasattr(_LIBC, "pwrite"):
        settle(do_settle)
        p = work_dir / "ceil_od1t.bin"
        p.unlink(missing_ok=True)
        try:
            fd = os.open(str(p), os.O_WRONLY | os.O_CREAT | os.O_EXCL | o_direct, 0o600)
            t0 = time.perf_counter()
            pwrite_all_raw(fd, aligned_addr, aligned_len, 0)
            dt_od1_w = time.perf_counter() - t0
            t1 = time.perf_counter()
            os.fsync(fd)
            dt_od1_fs = time.perf_counter() - t1
            os.close(fd)
            p.unlink(missing_ok=True)
            res["odirect_1t_write_ms"] = dt_od1_w * 1e3
            res["odirect_1t_total_ms"] = (dt_od1_w + dt_od1_fs) * 1e3

            # 3. O_DIRECT 4T + fsync (NVMe multi-queue hardware ceiling)
            settle(do_settle)
            p4 = work_dir / "ceil_od4t.bin"
            p4.unlink(missing_ok=True)
            fd4 = os.open(str(p4), os.O_WRONLY | os.O_CREAT | os.O_EXCL | o_direct, 0o600)
            stripe = align_16kb(aligned_len // 4)
            jobs = []
            for t in range(4):
                st = t * stripe
                if st >= aligned_len:
                    break
                ln = min(stripe, aligned_len - st)
                jobs.append((st, ln))
            t0 = time.perf_counter()
            with ThreadPoolExecutor(max_workers=4) as pool:
                futs = [pool.submit(pwrite_all_raw, fd4, aligned_addr + st, ln, st) for st, ln in jobs]
                for f in futs:
                    f.result()
            dt_od4_w = time.perf_counter() - t0
            t1 = time.perf_counter()
            os.fsync(fd4)
            dt_od4_fs = time.perf_counter() - t1
            os.close(fd4)
            p4.unlink(missing_ok=True)
            res["odirect_4t_write_ms"] = dt_od4_w * 1e3
            res["odirect_4t_total_ms"] = (dt_od4_w + dt_od4_fs) * 1e3
        except OSError as e:
            res["odirect_error"] = str(e)
            p.unlink(missing_ok=True)

    del arr
    mm.close()
    return res


def median(vals: list[float]) -> float:
    s = sorted(vals)
    m = len(s) // 2
    return s[m] if len(s) % 2 == 1 else 0.5 * (s[m - 1] + s[m])


def print_table(
    mnt: dict[str, str],
    work_dir: Path,
    payload_mode: str,
    rounds: int,
    py_agg: dict[str, float],
    os_agg: dict[str, float],
    has_durable_kw: bool,
    ceil_agg: dict[str, Any] | None,
) -> None:
    print("=" * 106)
    print("COWRIE WRITE-PATH BENCHMARK (3 shards, 47 layers, MLA bf16, 12,544 tokens = 679,182,336 B)")
    print(f"  CPU:        {get_cpu_model()} ({os.cpu_count()} logical CPUs, SHA-NI={cowrie.has_shani()})")
    print(f"  Path:       {work_dir}  (fs={mnt['fstype']}, dev={mnt['source']}, opts={mnt['options']})")
    print(f"  Payload:    {payload_mode} | HMAC-SHA256=ON | rounds={rounds} (median reported) | durable_kw={has_durable_kw}")
    print("=" * 106)

    hdr = f"{'Stage':<48} | {'ms':>9} | {'MB/s':>9} | {'Method / Scope'}"
    print(hdr)
    print("-" * 106)

    def row(label: str, ms: float | None, note: str = "") -> None:
        if ms is None:
            print(f"{label:<48} | {'n/a':>9} | {'n/a':>9} | {note}")
        else:
            rate = mb_s(TOTAL_BYTES, ms / 1e3)
            print(f"{label:<48} | {ms:9.2f} | {rate:9.1f} | {note}")

    print("--- A. Python Connector Staging (outside save_ms_total; CPU-only simulation on host DRAM) ---")
    row("1a. gather fancy (141x L986, fresh alloc)", py_agg["gather_ms"], f"minflt~{int(py_agg['gather_minflt'])}")
    row("1b. stack (3x L1056, fresh alloc)", py_agg["stack_ms"], f"minflt~{int(py_agg['stack_minflt'])}")
    row("1c. tobytes (3x L1058, fresh alloc)", py_agg["tobytes_ms"], f"minflt~{int(py_agg['tobytes_minflt'])}")
    row("Subtotal: current Python staging (1a+1b+1c)", py_agg["current_total_ms"], "foreground tax (3x 679 MB alloc+copy)")
    row("Proposed: pre-faulted 1D slab + memoryview", py_agg["slab_gather_ms"], f"0 stack, 0 tobytes, minflt~{int(py_agg['slab_minflt'])}")

    print("-" * 106)
    print("--- B. Inside cowrie.save_statepage (the exact scope of save_ms_total) ---")
    row("2a. Merkle SHA-NI parallel 4 MiB (Rust)", os_agg["merkle_ms"], "isolated via MappedStatePageView delta")
    row("2b. Header + HMAC-SHA256 (3x 308 B, Rust)", os_agg["open_hmac_parse_ms"], "includes open+mmap+parse+HMAC")
    row("2c. open O_CREAT|O_EXCL + atomic rename", os_agg["os_open_ms"] + os_agg["os_rename_ms"], "3 shards")
    row("2d. write() to OS page cache (1T, 3 shards)", os_agg["os_write_ms"], "4 write(2) syscalls/shard")
    row("2e. file fsync() (3 shards)", os_agg["os_fsync_ms"], "shard.rs L705")
    row("2f. parent dir fsync() (3 shards)", os_agg["os_dir_fsync_ms"], "shard.rs L723")
    row("Sum of isolated save_statepage stages (2a..2f)", os_agg["os_plus_merkle_sum_ms"], "reconciles with live 1T save below")
    row("TOTAL live cowrie.save_statepage (1T seq)", os_agg["live_save_1t_ms"], "actual C-ABI call, durable=True")
    row("TOTAL live cowrie.save_statepage (2W wall)", os_agg["live_save_2w_wall_ms"], "_io_pool(max_workers=2) wall clock")
    row("TOTAL live cowrie.save_statepage (2W summed)", os_agg["live_save_2w_summed_ms"], "matches connector save_ms_total metric")

    print("-" * 106)
    print("--- C. Fast-Path (durable=False, full Merkle+HMAC kept) & Verified Load Reference ---")
    row("No-fsync 1T (Merkle + write + rename)", os_agg["os_plus_merkle_nodurable_1t_ms"], "live API" if has_durable_kw else "stage sum (pre-patch)")
    if os_agg.get("fast_durable_false_1t_ms") is not None:
        row("TOTAL live save_statepage(durable=False) 1T", os_agg["fast_durable_false_1t_ms"], "actual C-ABI call")
    fast_3t_note = "actual C-ABI 3T wall" if has_durable_kw else "3T write+rename + Merkle (pre-patch preview)"
    row("Fast-path durable=False (3T concurrent wall)", os_agg["fast_durable_false_3t_ms"], fast_3t_note)
    row("Verified load warm (MappedStatePageView)", os_agg["load_warm_ms"], "page cache mmap + full Merkle + HMAC")
    row("Verified load cold (NVMe post-fadvise)", os_agg["load_cold_ms"], "POSIX_FADV_DONTNEED + mmap + Merkle + HMAC")

    if ceil_agg is not None:
        print("-" * 106)
        print("--- D. Raw Sequential Disk Write Ceiling (single 679,182,336 B file on same fs) ---")
        row("Raw buffered write() only (page cache, 1T)", ceil_agg.get("buf_write_ms"), "1 file, no fsync")
        row("Raw buffered write() + fsync() (1T)", ceil_agg.get("buf_total_ms"), f"fsync={ceil_agg.get('buf_fsync_ms', 0):.1f} ms")
        row("Raw O_DIRECT 1T write + fsync (16 MiB)", ceil_agg.get("odirect_1t_total_ms"), "bypasses page cache")
        row("Raw O_DIRECT 4T write + fsync (16 MiB)", ceil_agg.get("odirect_4t_total_ms"), "NVMe multi-queue hardware ceiling")

    print("=" * 106)


def main() -> int:
    ap = argparse.ArgumentParser(description="GPU-free Cowrie StatePage write-path stage benchmark")
    ap.add_argument(
        "--dir",
        type=Path,
        default=Path.home() / ".cache" / "cowrie-write-bench",
        help="Target directory on real NVMe filesystem (default: ~/.cache/cowrie-write-bench)",
    )
    ap.add_argument("--payload", choices=("incompressible", "bf16-kv"), default="incompressible")
    ap.add_argument("--rounds", type=int, default=1, help="Number of measurement rounds (median reported)")
    ap.add_argument("--allow-tmpfs", action="store_true", help="Allow benchmarking on tmpfs/ramfs")
    ap.add_argument("--skip-ceiling", action="store_true", help="Skip raw disk ceiling tests")
    ap.add_argument("--no-settle", action="store_true", help="Skip os.sync()+sleep(2) between I/O stages")
    ap.add_argument("--json", type=Path, default=None, help="Optional path to write JSON report")
    args = ap.parse_args()

    work_dir: Path = args.dir.expanduser().resolve()
    probe_parent = work_dir
    while not probe_parent.exists() and probe_parent != probe_parent.parent:
        probe_parent = probe_parent.parent
    mnt = get_mount_info(probe_parent)
    if mnt["fstype"] in ("tmpfs", "ramfs") and not args.allow_tmpfs:
        print(
            f"ERROR: {work_dir} is on {mnt['fstype']} (RAM-backed). Pass a real NVMe path via --dir "
            f"(e.g. ~/.cache/cowrie-write-bench) or pass --allow-tmpfs explicitly.",
            file=sys.stderr,
        )
        return 2
    work_dir.mkdir(parents=True, exist_ok=True)
    mnt = get_mount_info(work_dir)

    os.environ.setdefault("COWRIE_HMAC_KEY", secrets.token_hex(32))
    do_settle = not args.no_settle

    kv_layers = make_synthetic_kv_pool(args.payload)
    shard_slots = make_shard_slots()

    py_runs: list[dict[str, Any]] = []
    os_runs: list[dict[str, Any]] = []
    ceil_runs: list[dict[str, Any]] = []

    try:
        for _ in range(args.rounds):
            py_res, stacked_list = bench_python_staging(kv_layers, shard_slots)
            py_runs.append(py_res)
            os_res = bench_rust_and_os_stages(work_dir, stacked_list, do_settle)
            os_runs.append(os_res)
            del stacked_list
            gc.collect()
            if not args.skip_ceiling:
                ceil_runs.append(bench_disk_ceiling(work_dir, args.payload, do_settle))
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)

    py_agg = {k: median([float(r[k]) for r in py_runs]) for k in py_runs[0]}
    os_agg: dict[str, Any] = {}
    for k in os_runs[0]:
        if k == "has_durable_kw":
            continue
        vals = [r[k] for r in os_runs if r[k] is not None]
        os_agg[k] = median([float(v) for v in vals]) if vals else None
    has_durable_kw = bool(os_runs[0]["has_durable_kw"])

    ceil_agg = None
    if ceil_runs:
        ceil_agg = {}
        for k in ceil_runs[0]:
            if isinstance(ceil_runs[0][k], (int, float)):
                ceil_agg[k] = median([float(r[k]) for r in ceil_runs if k in r])
            else:
                ceil_agg[k] = ceil_runs[0][k]

    print_table(mnt, work_dir, args.payload, args.rounds, py_agg, os_agg, has_durable_kw, ceil_agg)

    if args.json is not None:
        report = {
            "cpu": get_cpu_model(),
            "logical_cpus": os.cpu_count(),
            "shani": cowrie.has_shani(),
            "dir": str(work_dir),
            "mount": mnt,
            "payload_mode": args.payload,
            "payload_bytes": TOTAL_BYTES,
            "shard_tokens": list(SHARD_TOKENS),
            "shard_bytes": list(SHARD_BYTES),
            "rounds": args.rounds,
            "has_durable_kw": has_durable_kw,
            "python_staging": py_agg,
            "rust_os_stages": os_agg,
            "disk_ceiling": ceil_agg,
        }
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"Wrote JSON report to {args.json}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
