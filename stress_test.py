#!/usr/bin/env python3
"""Repeated put -> get (SHA-256 verify) -> delete stress test for zilog-fs."""

import argparse
import hashlib
import os
import statistics
import subprocess
import tempfile
import time


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def run_cmd(cmd: list[str]) -> float:
    t0 = time.perf_counter()
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    dt = time.perf_counter() - t0
    if res.returncode != 0:
        raise RuntimeError(f"Command failed ({' '.join(cmd)}):\n{res.stderr.strip()}")
    return dt


def main():
    parser = argparse.ArgumentParser(description="Stress test zilog-fs with repeated put/get/rm")
    parser.add_argument("--file", default="/root/test.mp4", help="Local file to stress test")
    parser.add_argument("--rounds", type=int, default=20, help="Number of put/get/rm rounds")
    parser.add_argument("--config", default="/etc/zilog-fs/zilog-fs.toml", help="Config path")
    parser.add_argument("--bin", default="zilog-fs", help="zilog-fs binary")
    parser.add_argument("--use-trash", action="store_true", help="Use .Trash + empty-trash instead of rm -f")
    args = parser.parse_args()

    if not os.path.exists(args.file):
        raise SystemExit(f"Source file not found: {args.file}")

    size_bytes = os.path.getsize(args.file)
    size_mib = size_bytes / (1024 * 1024)
    expected_sha = sha256_file(args.file)
    fname = os.path.basename(args.file)

    print(f"Stress test: file={args.file} ({size_mib:.2f} MiB, sha256={expected_sha[:12]}), rounds={args.rounds}")

    put_times = []
    get_times = []
    rm_times = []
    failures = 0

    with tempfile.TemporaryDirectory(prefix="zilog_stress_") as tmpdir:
        out_path = os.path.join(tmpdir, fname)

        for r in range(1, args.rounds + 1):
            vpath = f"__stress__/r{r}_{fname}"
            try:
                dt_put = run_cmd([args.bin, "--config", args.config, "put", args.file, vpath])
                dt_get = run_cmd([args.bin, "--config", args.config, "get", vpath, out_path])

                got_sha = sha256_file(out_path)
                if got_sha != expected_sha:
                    raise RuntimeError(f"SHA-256 mismatch: expected {expected_sha}, got {got_sha}")

                if args.use_trash:
                    dt_rm = run_cmd([args.bin, "--config", args.config, "rm", vpath])
                    dt_rm += run_cmd([args.bin, "--config", args.config, "empty-trash"])
                else:
                    dt_rm = run_cmd([args.bin, "--config", args.config, "rm", "-f", vpath])

                put_times.append(dt_put)
                get_times.append(dt_get)
                rm_times.append(dt_rm)

                put_mbps = size_mib / dt_put if dt_put > 0 else 0.0
                get_mbps = size_mib / dt_get if dt_get > 0 else 0.0
                print(
                    f"[{r:02d}/{args.rounds}] OK  put={dt_put:.3f}s ({put_mbps:.1f} MiB/s) | "
                    f"get={dt_get:.3f}s ({get_mbps:.1f} MiB/s) | rm={dt_rm:.3f}s"
                )
            except Exception as e:
                failures += 1
                print(f"[{r:02d}/{args.rounds}] FAIL: {e}")

    print("\n--- Summary ---")
    print(f"Rounds: {args.rounds} | Passed: {args.rounds - failures} | Failed: {failures}")
    if put_times:
        avg_put = statistics.mean(put_times)
        avg_get = statistics.mean(get_times)
        avg_rm = statistics.mean(rm_times)
        print(
            f"PUT avg: {avg_put:.3f}s ({size_mib / avg_put:.2f} MiB/s) | "
            f"min={min(put_times):.3f}s max={max(put_times):.3f}s"
        )
        print(
            f"GET avg: {avg_get:.3f}s ({size_mib / avg_get:.2f} MiB/s) | "
            f"min={min(get_times):.3f}s max={max(get_times):.3f}s"
        )
        print(f"RM  avg: {avg_rm:.3f}s | min={min(rm_times):.3f}s max={max(rm_times):.3f}s")


if __name__ == "__main__":
    main()
