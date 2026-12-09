#!/usr/bin/env python3
"""Stream-copy a slice of Docker Hub images to Aliyun ACR via `crane copy` (zero unpack).

Upgraded for multi-thousand-image waves:
- Pre-fetches existing tags per ACR repo via `crane ls` (fast O(1) cache skip)
- Strict per-attempt timeout (prevents silent cross-Pacific TCP stalls from hanging 20+ min)
- `as_completed` streaming progress + jittered exponential backoff on transient 429/5xx
"""

from __future__ import annotations

import concurrent.futures
import os
import random
import subprocess
import sys
import time


def list_existing_tags(reg: str, ns: str, repos: set[str]) -> dict[str, set[str]]:
    existing: dict[str, set[str]] = {}
    for repo in sorted(repos):
        p = subprocess.run(["crane", "ls", f"{reg}/{ns}/{repo}"], capture_output=True, text=True, timeout=60)
        if p.returncode == 0:
            existing[repo] = {ln.strip() for ln in p.stdout.splitlines() if ln.strip()}
        else:
            existing[repo] = set()
    return existing


def main() -> None:
    manifest = os.environ["MANIFEST"]
    start = int(os.environ["START_IDX"])
    batch = int(os.environ["BATCH_SIZE"])
    reg = os.environ["ACR_REG"].strip().rstrip("/")
    ns = (os.environ.get("ACR_NS") or "sciagent-rollout").strip("/")
    if not ns:
        ns = "sciagent-rollout"
    workers = max(1, int(os.environ["CONCURRENCY"]))
    is_mimo = "mimo" in manifest.lower()
    # Cross-Pacific US->Shanghai single-TCP throughput is ~350-500 KB/s (BDP-limited), so a 131 MB blob
    # legitimately takes 5-7 min and a 1 GB MiMo blob takes 35-45 min. Never kill healthy uploads early!
    timeouts = [2400, 3000, 3600] if is_mimo else [900, 1200, 1800]
    crane_env = os.environ.copy()
    crane_env["GODEBUG"] = "http2client=0"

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

    print(
        f"Syncing {len(rows)} images (idx {start}..{start + batch - 1}) -> {reg}/{ns}/... "
        f"(workers={workers}, timeouts={timeouts}, http2=off)",
        flush=True,
    )
    if not rows:
        print("No rows matched the requested index range.", flush=True)
        return

    if os.environ.get("DIAG_MODE") == "1" and len(rows) == 1:
        r = rows[0]
        src = r["source_image"]
        dst = f"{reg}/{ns}/{r['acr_repo']}:{r['acr_tag']}"
        print(f"=== DIAGNOSTIC MODE (1 image): {src} -> {dst} ===", flush=True)
        t0 = time.time()
        p1 = subprocess.run(["crane", "pull", "--platform", "linux/amd64", src, "/tmp/img.tar"], capture_output=True, text=True, timeout=180)
        sz = os.path.getsize("/tmp/img.tar") / (1024**2) if os.path.exists("/tmp/img.tar") else 0
        print(f"PULL rc={p1.returncode} time={time.time()-t0:.1f}s size={sz:.1f}MB err={(p1.stderr or '')[-300:]}", flush=True)
        t1 = time.time()
        proc = subprocess.Popen(["crane", "-v", "push", "/tmp/img.tar", dst], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=crane_env)
        try:
            for ln in iter(proc.stdout.readline, ""):
                if any(k in ln for k in ["-->", "<--", "Error", "error", "WARN", "200", "201", "202", "40", "50", "Location", "Content-Length", "pushed"]):
                    print(f"[{time.time()-t1:5.1f}s] {ln.rstrip()[:200]}", flush=True)
                if time.time() - t1 > 120:
                    print(f"[{time.time()-t1:5.1f}s] DIAG TIMEOUT 120s — killing crane push", flush=True)
                    proc.kill()
                    break
            proc.wait(timeout=10)
        except Exception as e:
            print("DIAG ERR:", e, flush=True)
        print(f"PUSH rc={proc.returncode} time={time.time()-t1:.1f}s", flush=True)
        return

    repos = {r["acr_repo"] for r in rows}
    existing = list_existing_tags(reg, ns, repos)
    already = sum(1 for r in rows if r["acr_tag"] in existing.get(r["acr_repo"], set()))
    print(f"Pre-check across {len(repos)} ACR repos: {already}/{len(rows)} already cached.", flush=True)

    def sync_one(r: dict[str, str]) -> tuple[str, str, str]:
        src = r["source_image"]
        dst = f"{reg}/{ns}/{r['acr_repo']}:{r['acr_tag']}"
        if r["acr_tag"] in existing.get(r["acr_repo"], set()):
            return (r["idx"], "cached", dst)
        last_err = ""
        for attempt, copy_timeout in enumerate(timeouts, 1):
            t0 = time.time()
            try:
                p = subprocess.run(
                    ["crane", "copy", "--platform", "linux/amd64", src, dst],
                    capture_output=True,
                    text=True,
                    timeout=copy_timeout,
                    env=crane_env,
                )
            except subprocess.TimeoutExpired:
                last_err = f"timeout({copy_timeout}s)"
                print(f"[{r['idx']}] retry {attempt}/{len(timeouts)}: {last_err}", flush=True)
                time.sleep(3 * attempt + random.uniform(0.5, 2.0))
                continue
            if p.returncode == 0:
                return (r["idx"], f"copied({time.time() - t0:.1f}s)", dst)
            last_err = (p.stderr or p.stdout).strip().replace("\n", " | ")[-240:]
            if "MANIFEST_UNKNOWN" in last_err or "NAME_UNKNOWN" in last_err or "404" in last_err:
                return (r["idx"], f"FAILED_404: {last_err}", dst)
            print(f"[{r['idx']}] retry {attempt}/{len(timeouts)}: {last_err}", flush=True)
            backoff = (12 if "TOOMANYREQUESTS" in last_err or "429" in last_err else 5) * attempt
            time.sleep(backoff + random.uniform(1.0, 3.0))
        return (r["idx"], f"FAILED: {last_err}", dst)

    ok, cached, fail = 0, 0, 0
    t_all = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(sync_one, r) for r in rows]
        for fut in concurrent.futures.as_completed(futs):
            idx, status, dst = fut.result()
            if status == "cached":
                cached += 1
                ok += 1
            elif status.startswith("FAILED"):
                fail += 1
                print(f"[{idx}] {status} -> {dst}", flush=True)
            else:
                ok += 1
                if ok <= 3 or ok % 5 == 0 or (ok + fail) == len(rows):
                    print(f"[{idx}] {status} ({ok}/{len(rows)} ok, {fail} fail) -> {dst}", flush=True)
    print(f"Batch complete in {time.time() - t_all:.1f}s: ok={ok} (cached={cached}), fail={fail}", flush=True)
    if fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
