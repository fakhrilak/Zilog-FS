#!/usr/bin/env python3
"""
Deduplicate identical `sha256:<64-hex>` blob files in a directory tree (e.g. OpenShift
`oc-mirror` / container registry repos on Zilog-FS NFSv3) by atomically replacing duplicate
copies with POSIX hardlinks (`os.link` + `os.replace`), freeing duplicate blocks immediately
without re-transferring any data.

Usage:
  python3 dedup_hardlinks.py /mnt/zilog-fs/repo/clouderaruntimerepo           # dry-run (default)
  python3 dedup_hardlinks.py /mnt/zilog-fs/repo/clouderaruntimerepo --apply   # apply hardlinks
  python3 dedup_hardlinks.py /mnt/zilog-fs/repo/clouderaruntimerepo --apply --clean-rsync-tmp
"""
import argparse
import os
import sys
from collections import defaultdict


def is_sha256_blob(name: str) -> bool:
    if not name.startswith("sha256:") or len(name) != 71:
        return False
    hex_part = name[7:]
    return all(c in "0123456789abcdefABCDEF" for c in hex_part)


def is_hidden_rsync_tmp(name: str) -> bool:
    return name.startswith(".") and len(name) > 8 and name[-7] == "."


def main() -> int:
    ap = argparse.ArgumentParser(description="Atomically deduplicate sha256:* blobs via hardlinks.")
    ap.add_argument("root", help="Target directory to scan")
    ap.add_argument("--apply", action="store_true", help="Apply hardlinks (default is dry-run)")
    ap.add_argument(
        "--clean-rsync-tmp",
        action="store_true",
        help="Also remove leftover hidden rsync temp files (.name.XXXXXX)",
    )
    args = ap.parse_args()

    root = os.path.abspath(args.root)
    if not os.path.isdir(root):
        print(f"Error: directory not found: {root}", file=sys.stderr)
        return 1

    by_blob: dict[tuple[str, int], list[tuple[str, int]]] = defaultdict(list)
    hidden_temps: list[tuple[str, int]] = []
    total_files = 0
    total_bytes = 0

    for dp, _, fns in os.walk(root):
        for fn in fns:
            p = os.path.join(dp, fn)
            try:
                st = os.lstat(p)
            except OSError:
                continue
            if not os.path.isfile(p) or os.path.islink(p):
                continue
            total_files += 1
            total_bytes += st.st_size
            if is_hidden_rsync_tmp(fn):
                hidden_temps.append((p, st.st_size))
            elif is_sha256_blob(fn) and st.st_size > 0:
                by_blob[(fn, st.st_size)].append((p, st.st_ino))

    linked = 0
    saved_bytes = 0
    errors = 0

    for (_fn, sz), items in by_blob.items():
        if len(items) < 2:
            continue
        # Deterministic canonical master copy
        items.sort(key=lambda x: x[0])
        master_path, master_ino = items[0]
        for dup_path, dup_ino in items[1:]:
            if dup_ino == master_ino:
                continue
            if args.apply:
                tmp_link = f"{dup_path}.zilog_hl_tmp"
                try:
                    if os.path.lexists(tmp_link):
                        os.unlink(tmp_link)
                    os.link(master_path, tmp_link)
                    os.replace(tmp_link, dup_path)
                    linked += 1
                    saved_bytes += sz
                except OSError as e:
                    errors += 1
                    print(f"ERROR linking {dup_path} -> {master_path}: {e}", file=sys.stderr)
                    try:
                        if os.path.lexists(tmp_link):
                            os.unlink(tmp_link)
                    except OSError:
                        pass
            else:
                linked += 1
                saved_bytes += sz

    removed_tmps = 0
    removed_tmp_bytes = 0
    if args.clean_rsync_tmp:
        for tp, sz in hidden_temps:
            if args.apply:
                try:
                    os.unlink(tp)
                    removed_tmps += 1
                    removed_tmp_bytes += sz
                except OSError as e:
                    errors += 1
                    print(f"ERROR removing temp {tp}: {e}", file=sys.stderr)
            else:
                removed_tmps += 1
                removed_tmp_bytes += sz

    mode = "APPLIED" if args.apply else "DRY-RUN"
    print(f"[{mode}] Scanned {total_files} files ({total_bytes / 1024**3:.2f} GiB) under {root}")
    print(f"[{mode}] Hardlinked duplicates: {linked} files, saved: {saved_bytes / 1024**3:.2f} GiB")
    if args.clean_rsync_tmp:
        print(
            f"[{mode}] Removed rsync temp files: {removed_tmps} files "
            f"({removed_tmp_bytes / 1024**2:.1f} MiB)"
        )
    if errors:
        print(f"[{mode}] Errors: {errors}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
