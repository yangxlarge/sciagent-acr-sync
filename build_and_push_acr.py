#!/usr/bin/env python3
"""Build Terminal-Bench / Harbor Dockerfiles natively on GitHub Actions (BuildKit)
and upload OCI blobs+manifest to Aliyun Shanghai ACR via chunked 4MB PATCH."""
from __future__ import annotations

import csv
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path

import requests
import sync_batch as sb


def acr_tag_exists(sess: requests.Session, reg: str, full_repo: str, tag: str, acr_auth: str | None) -> bool:
    try:
        tok = sb.TOKENS.get(sess, reg, full_repo, acr_auth, actions="pull")
        r = sess.head(
            f"https://{reg}/v2/{full_repo}/manifests/{tag}",
            headers={"Authorization": f"Bearer {tok}", "Accept": sb.MANIFEST_ACCEPT},
            timeout=20,
        )
        return r.status_code == 200
    except Exception:
        return False


def ensure_repo(cache_root: Path, repo_name: str, repo_url: str, repo_sha: str) -> Path:
    rdir = cache_root / repo_name
    if (rdir / ".git").exists():
        return rdir
    rdir.mkdir(parents=True, exist_ok=True)
    print(f"[REPO] cloning {repo_name} ({repo_url} @ {repo_sha[:12]})...", flush=True)
    subprocess.run(["git", "init", "-q"], cwd=str(rdir), check=True)
    subprocess.run(["git", "remote", "add", "origin", repo_url], cwd=str(rdir), check=True)
    r = subprocess.run(["git", "fetch", "--depth", "1", "origin", repo_sha], cwd=str(rdir))
    if r.returncode != 0:
        subprocess.run(["git", "fetch", "origin"], cwd=str(rdir), check=True)
    subprocess.run(["git", "checkout", "-q", repo_sha], cwd=str(rdir), check=True)
    return rdir


def push_oci_dir_to_acr(oci_dir: Path, reg: str, ns: str, acr_repo: str, acr_tag: str, acr_auth: str | None) -> tuple[int, float]:
    full_repo = f"{ns}/{acr_repo}"
    sess = requests.Session()
    idx = json.loads((oci_dir / "index.json").read_text(encoding="utf-8"))
    top_desc = idx["manifests"][0]
    top_hex = top_desc["digest"].split(":", 1)[1]
    top_obj = json.loads((oci_dir / "blobs/sha256" / top_hex).read_text(encoding="utf-8"))

    # Unwrap OCI image index -> amd64 manifest if buildx produced a multi-arch/attestation index
    if "manifests" in top_obj:
        cand = None
        for m in top_obj["manifests"]:
            plat = m.get("platform") or {}
            if plat.get("architecture") == "amd64" and plat.get("os", "linux") == "linux":
                cand = m
                break
        if cand is None:
            cand = top_obj["manifests"][0]
        mf_hex = cand["digest"].split(":", 1)[1]
        mf_path = oci_dir / "blobs/sha256" / mf_hex
        mf_bytes = mf_path.read_bytes()
        mf_obj = json.loads(mf_bytes.decode("utf-8"))
        mf_ct = cand.get("mediaType") or mf_obj.get("mediaType") or "application/vnd.oci.image.manifest.v1+json"
    else:
        mf_path = oci_dir / "blobs/sha256" / top_hex
        mf_bytes = mf_path.read_bytes()
        mf_obj = top_obj
        mf_ct = top_desc.get("mediaType") or mf_obj.get("mediaType") or "application/vnd.oci.image.manifest.v1+json"

    blobs = [mf_obj["config"]] + [ly for ly in mf_obj.get("layers", []) if "foreign" not in ly.get("mediaType", "")]
    uploaded_mb = 0.0
    dedup = 0
    for b in blobs:
        dg = b["digest"]
        hx = dg.split(":", 1)[1]
        bpath = oci_dir / "blobs/sha256" / hx
        sz = bpath.stat().st_size
        if sb.acr_blob_exists(sess, reg, full_repo, dg, acr_auth):
            dedup += 1
            continue
        max_blob_s = min(9000.0, max(1800.0, (sz / (1024 * 1024)) * 6.0))
        sb.upload_blob_chunked(sess, reg, full_repo, dg, bpath, acr_auth, verbose=False, max_blob_s=max_blob_s)
        uploaded_mb += sz / (1024 * 1024)

    for m_try in range(1, 5):
        tok = sb.TOKENS.get(sess, reg, full_repo, acr_auth, force=(m_try > 1), actions="pull,push")
        pr = requests.put(
            f"https://{reg}/v2/{full_repo}/manifests/{acr_tag}",
            data=mf_bytes,
            headers={"Authorization": f"Bearer {tok}", "Content-Type": mf_ct, "Connection": "close"},
            timeout=60,
        )
        if pr.status_code in (200, 201):
            return dedup, uploaded_mb
        if m_try == 4:
            raise RuntimeError(f"PUT manifest HTTP {pr.status_code}: {pr.text[:200]}")
        time.sleep(3 * m_try)
    return dedup, uploaded_mb


def main() -> int:
    manifest = Path(os.environ.get("MANIFEST", "sciagent_tb_build_tail105.tsv"))
    start_idx = int(os.environ.get("START_IDX", "0"))
    batch_size = int(os.environ.get("BATCH_SIZE", "10"))
    reg = os.environ.get("ACR_REG", "crpi-me4h0ledv7sgyo29.cn-shanghai.personal.cr.aliyuncs.com")
    ns = os.environ.get("ACR_NS", "sciagent-rollout")

    acr_auth = sb.load_docker_auth(reg)
    if not acr_auth:
        print(f"ERROR: No docker auth found for {reg}", file=sys.stderr)
        return 1

    with manifest.open("r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    chunk = rows[start_idx : start_idx + batch_size]
    print(f"=== BUILD SHARD: rows[{start_idx}:{start_idx+len(chunk)}] ({len(chunk)} tasks) -> {reg}/{ns} ===", flush=True)

    repo_cache = Path("/tmp/tb_repos")
    repo_cache.mkdir(parents=True, exist_ok=True)
    sess = requests.Session()
    ok = skip = fail = 0

    for r in chunk:
        idx = r["idx"]
        suite = r["suite"]
        tid = r["task_id"]
        acr_repo = r["acr_repo"]
        acr_tag = r["acr_tag"]
        full_repo = f"{ns}/{acr_repo}"

        if acr_tag_exists(sess, reg, full_repo, acr_tag, acr_auth):
            print(f"[{idx}] SKIP (already in ACR): {suite}/{tid} -> {acr_tag}", flush=True)
            skip += 1
            continue

        t0 = time.time()
        tmp_work = Path(tempfile.mkdtemp(prefix=f"tbb_{idx}_", dir="/tmp"))
        oci_tar = tmp_work / "image.tar"
        oci_dir = tmp_work / "oci"
        try:
            rdir = ensure_repo(repo_cache, r["repo_name"], r["repo_url"], r["repo_sha"])
            ctx = rdir / r["ctx_rel"]
            df = rdir / r["df_rel"]
            print(f"[{idx}] BUILD START: {suite}/{tid} (df={r['df_rel']})", flush=True)
            cmd = [
                "docker", "buildx", "build",
                "--platform", "linux/amd64",
                "--provenance=false", "--sbom=false",
                "--output", f"type=oci,dest={oci_tar}",
                "-f", str(df),
                str(ctx),
            ]
            p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=2400)
            if p.returncode != 0:
                tail = (p.stdout or "")[-800:].replace("\n", " | ")
                raise RuntimeError(f"docker buildx rc={p.returncode}: {tail}")

            oci_dir.mkdir(parents=True, exist_ok=True)
            with tarfile.open(oci_tar, "r") as tf:
                tf.extractall(oci_dir)
            oci_tar.unlink(missing_ok=True)

            dedup, up_mb = push_oci_dir_to_acr(oci_dir, reg, ns, acr_repo, acr_tag, acr_auth)
            dt = time.time() - t0
            print(f"[{idx}] OK: {suite}/{tid} -> {acr_repo}:{acr_tag} (up={up_mb:.1f}MB dedup={dedup} {dt:.1f}s)", flush=True)
            ok += 1
        except Exception as e:
            dt = time.time() - t0
            print(f"[{idx}] FAIL ({dt:.1f}s): {suite}/{tid} -> {str(e)[:400]}", flush=True)
            fail += 1
        finally:
            shutil.rmtree(tmp_work, ignore_errors=True)
            subprocess.run(["docker", "buildx", "prune", "-af"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    print(f"=== SHARD SUMMARY: ok={ok}, skip={skip}, fail={fail} ===", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
