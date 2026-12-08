#!/usr/bin/env python3
"""Stream-copy a slice of Docker Hub images to Aliyun ACR via `crane copy` (zero unpack)."""

from __future__ import annotations

import concurrent.futures
import os
import subprocess
import sys
import time


def main() -> None:
    manifest = os.environ["MANIFEST"]
    start = int(os.environ["START_IDX"])
    batch = int(os.environ["BATCH_SIZE"])
    reg = os.environ["ACR_REG"].strip().rstrip("/")
    ns = (os.environ.get("ACR_NS") or "sciagent-rollout").strip("/")
    if not ns:
        ns = "sciagent-rollout"
    workers = int(os.environ["CONCURRENCY"])

    rows: list[dict[str, str]] = []
    with open(manifest, encoding="utf-8") as f:
        hdr = f.readline().rstrip("\r\n").split("\t")
        for ln in f:
            if not ln.strip():
                continue
            vals = ln.rstrip("\r\n").split("\t")
            row = dict(zip(hdr, vals))
            idx = int(row["idx"])
            if start <= idx < start + batch:
                rows.append(row)

    print(f"Syncing {len(rows)} images (idx {start}..{start + batch - 1}) -> {reg}/{ns}/...", flush=True)
    if not rows:
        print("No rows matched the requested index range.", flush=True)
        return

    def sync_one(r: dict[str, str]) -> tuple[str, str, str]:
        src = r["source_image"]
        dst = f"{reg}/{ns}/{r['acr_repo']}:{r['acr_tag']}"
        chk = subprocess.run(["crane", "digest", dst], capture_output=True, text=True)
        if chk.returncode == 0 and chk.stdout.strip().startswith("sha256:"):
            return (r["idx"], "cached", dst)
        last_err = ""
        for attempt in range(1, 4):
            t0 = time.time()
            p = subprocess.run(
                ["crane", "copy", "--platform", "linux/amd64", src, dst],
                capture_output=True,
                text=True,
            )
            if p.returncode == 0:
                return (r["idx"], f"copied({time.time() - t0:.1f}s)", dst)
            last_err = (p.stderr or p.stdout).strip().replace("\n", " | ")[-240:]
            time.sleep(5 * attempt)
        return (r["idx"], f"FAILED: {last_err}", dst)

    ok, fail = 0, 0
    t_all = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for idx, status, dst in ex.map(sync_one, rows):
            print(f"[{idx}] {status} -> {dst}", flush=True)
            if status.startswith("FAILED"):
                fail += 1
            else:
                ok += 1
    print(f"Batch complete in {time.time() - t_all:.1f}s: ok={ok}, fail={fail}", flush=True)
    if fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
