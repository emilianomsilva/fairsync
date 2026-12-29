#!/usr/bin/env python3
"""Benchmark FairSync (installed Rust build) against the Blood rebuild.

Creates the datasets on first use, then runs the same command lines for both
binaries with fresh destination directories and state databases, alternating
order each round and reporting the median wall time.
"""
import argparse
import os
import shutil
import statistics
import subprocess
import sys
import time


def make_datasets(root: str) -> None:
    os.makedirs(root, exist_ok=True)
    small = os.path.join(root, "src_many")
    if not os.path.isdir(small):
        os.makedirs(small, exist_ok=True)
        data = b"x" * 8192
        for i in range(2000):
            d = os.path.join(small, f"d{i % 20:02d}")
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f"f{i:05d}.bin"), "wb") as f:
                f.write(data)
    large = os.path.join(root, "src_large")
    big = os.path.join(large, "big.bin")
    if not os.path.isfile(big):
        os.makedirs(large, exist_ok=True)
        chunk = b"z" * (1024 * 1024)
        with open(big, "wb") as f:
            for _ in range(1024):
                f.write(chunk)


def tree_stats(root: str):
    files = 0
    size = 0
    for dp, _dn, fns in os.walk(root):
        for fn in fns:
            files += 1
            size += os.path.getsize(os.path.join(dp, fn))
    return files, size


def run_once(binary: str, src: str, dst: str, db: str, workers: str, checksum: bool):
    shutil.rmtree(dst, ignore_errors=True)
    os.makedirs(dst, exist_ok=True)
    for suffix in ("", "-wal", "-shm", "-journal"):
        try:
            os.remove(db + suffix)
        except FileNotFoundError:
            pass
    cmd = [binary, "copy", src, dst, "--quiet", "--db", db, "--workers", workers]
    if checksum:
        cmd.append("--checksum")
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    elapsed = time.perf_counter() - t0
    if proc.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed ({proc.returncode}): {proc.stderr}")
    got = tree_stats(dst)
    want = tree_stats(src)
    if got != want:
        raise RuntimeError(f"tree mismatch after {cmd}: got {got}, want {want}")
    return elapsed


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rust", default="/home/emiliano/.local/bin/fairsync")
    ap.add_argument("--blood", default="/tmp/opencode/fairsync-blood")
    ap.add_argument("--workdir", default="/home/emiliano/fairsync-bench")
    ap.add_argument("--rounds", type=int, default=3)
    args = ap.parse_args()
    make_datasets(args.workdir)

    cases = [
        ("small_2000_copy_w4", "src_many", "4", False),
        ("small_2000_checksum_w4", "src_many", "4", True),
        ("small_2000_copy_auto", "src_many", "auto", False),
        ("large_1gib_copy_w4", "src_large", "4", False),
        ("large_1gib_copy_auto", "src_large", "auto", False),
    ]
    results = {}
    for name, srcdir, workers, checksum in cases:
        src = os.path.join(args.workdir, srcdir)
        rust_times = []
        blood_times = []
        for r in range(args.rounds):
            order = [("rust", args.rust), ("blood", args.blood)]
            if r % 2 == 1:
                order.reverse()
            for label, binary in order:
                dst = os.path.join(args.workdir, f"dst_{label}_{name}_{r}")
                db = os.path.join(args.workdir, f"state_{label}.db")
                t = run_once(binary, src, dst, db, workers, checksum)
                if label == "rust":
                    rust_times.append(t)
                else:
                    blood_times.append(t)
                shutil.rmtree(dst, ignore_errors=True)
        results[name] = (rust_times, blood_times)
        print(f"{name}:")
        print("  rust : " + ", ".join(f"{x:.3f}s" for x in rust_times) + f"  median={statistics.median(rust_times):.3f}s")
        print("  blood: " + ", ".join(f"{x:.3f}s" for x in blood_times) + f"  median={statistics.median(blood_times):.3f}s")
        ratio = statistics.median(rust_times) / statistics.median(blood_times)
        print(f"  blood/rust speedup: {ratio:.2f}x")
    return 0


if __name__ == "__main__":
    sys.exit(main())
