#!/usr/bin/env python3
"""Massive read/write performance benchmark for zilog-fs."""

import argparse
import os
import shutil
import statistics
import subprocess
import tempfile
import time


def run_cmd(cmd):
    t0 = time.perf_counter()
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    dt = time.perf_counter() - t0
    if res.returncode != 0:
        raise RuntimeError(f"Command failed ({' '.join(cmd)}):\n{res.stderr}")
    return dt


def percentile(values, pct):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, int(len(s) * pct / 100.0))
    return s[idx]


def main():
    parser = argparse.ArgumentParser(description="Benchmark massive read/write on zilog-fs")
    parser.add_argument("--bin", default="zilog-fs", help="Path to zilog-fs binary")
    parser.add_argument(
        "--config",
        default=None,
        help="Existing zilog-fs.toml (if omitted, creates an isolated temp 2-disk cluster)",
    )
    parser.add_argument("--files", type=int, default=200, help="Number of small files to put/get/rm")
    parser.add_argument("--small-kb", type=int, default=16, help="Size of each small file in KiB")
    parser.add_argument("--large-mb", type=int, default=64, help="Size of large sequential file in MiB")
    args = parser.parse_args()

    workdir = tempfile.mkdtemp(prefix="zilog_bench_")
    try:
        if args.config is None:
            cfg = os.path.join(workdir, "bench.toml")
            d1 = os.path.join(workdir, "d1")
            d2 = os.path.join(workdir, "d2")
            print(f"[setup] Initializing temp 2-disk cluster in {workdir}")
            run_cmd([
                args.bin, "--config", cfg, "init",
                "--replication", "2", "--min-replication", "1",
                "--disk", f"d1={d1}", "--disk", f"d2={d2}",
            ])
        else:
            cfg = args.config
            print(f"[setup] Using existing cluster config: {cfg}")

        small_bytes = args.small_kb * 1024
        small_src = os.path.join(workdir, "small.bin")
        with open(small_src, "wb") as f:
            f.write(os.urandom(small_bytes))
        small_out = os.path.join(workdir, "small_out.bin")

        # 1. Massive small-file WRITE
        put_lat = []
        t_start = time.perf_counter()
        for i in range(args.files):
            dt = run_cmd([args.bin, "--config", cfg, "put", small_src, f"__bench__/f_{i}.bin"])
            put_lat.append(dt * 1000.0)
        put_total = time.perf_counter() - t_start
        put_mb = (args.files * small_bytes) / (1024 * 1024)
        print(
            f"[small PUT] {args.files} files x {args.small_kb} KiB = {put_mb:.2f} MiB in {put_total:.2f}s | "
            f"{args.files / put_total:.1f} ops/s | {put_mb / put_total:.2f} MiB/s | "
            f"lat avg={statistics.mean(put_lat):.1f}ms p95={percentile(put_lat, 95):.1f}ms"
        )

        # 2. Massive small-file READ
        get_lat = []
        t_start = time.perf_counter()
        for i in range(args.files):
            dt = run_cmd([args.bin, "--config", cfg, "get", f"__bench__/f_{i}.bin", small_out])
            get_lat.append(dt * 1000.0)
        get_total = time.perf_counter() - t_start
        print(
            f"[small GET] {args.files} files x {args.small_kb} KiB = {put_mb:.2f} MiB in {get_total:.2f}s | "
            f"{args.files / get_total:.1f} ops/s | {put_mb / get_total:.2f} MiB/s | "
            f"lat avg={statistics.mean(get_lat):.1f}ms p95={percentile(get_lat, 95):.1f}ms"
        )

        # 3. Massive small-file DELETE
        t_start = time.perf_counter()
        for i in range(args.files):
            run_cmd([args.bin, "--config", cfg, "rm", f"__bench__/f_{i}.bin"])
        rm_total = time.perf_counter() - t_start
        print(f"[small RM ] {args.files} files in {rm_total:.2f}s | {args.files / rm_total:.1f} ops/s")

        # 4. Large sequential WRITE & READ
        if args.large_mb > 0:
            large_src = os.path.join(workdir, "large.bin")
            large_out = os.path.join(workdir, "large_out.bin")
            chunk = os.urandom(1024 * 1024)
            with open(large_src, "wb") as f:
                for _ in range(args.large_mb):
                    f.write(chunk)

            dt_put = run_cmd([args.bin, "--config", cfg, "put", large_src, "__bench__/large.bin"])
            print(f"[large PUT] {args.large_mb} MiB in {dt_put:.2f}s | {args.large_mb / dt_put:.2f} MiB/s")

            dt_get = run_cmd([args.bin, "--config", cfg, "get", "__bench__/large.bin", large_out])
            print(f"[large GET] {args.large_mb} MiB in {dt_get:.2f}s | {args.large_mb / dt_get:.2f} MiB/s")

            run_cmd([args.bin, "--config", cfg, "rm", "__bench__/large.bin"])
            print("[cleanup  ] Removed __bench__/large.bin")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    main()
