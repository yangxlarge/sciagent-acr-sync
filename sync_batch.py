#!/usr/bin/env python3
"""Chunked Registry v2 image sync: Docker Hub -> Aliyun ACR (zero unpack, 8 MB resumable PATCH chunks).

Why chunked PATCH instead of monolithic `crane copy`:
- Cross-Pacific US->Shanghai monolithic PATCH (>50 MB) stalls silently mid-stream on Aliyun SLB/GFW.
- Splitting blobs into 8 MB Content-Range PATCH chunks finishes each chunk in seconds, survives
  transient drops, refreshes ACR Bearer tokens mid-upload (critical for 1-3.5 GB MiMo layers),
  deduplicates blobs across concurrent workers via per-(repo,digest) locks, and preserves exact
  upstream manifest bytes & SHA-256 digests.
"""

from __future__ import annotations

import base64
import concurrent.futures
import json
import os
import random
import re
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urljoin

try:
    import requests
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "requests"], check=True)
    import requests


CHUNK_SIZE = 4 * 1024 * 1024  # 4 MB per PATCH chunk (proven zero-error cross-Pacific up to 2.04 MB/s)
ROTATE_CHUNKS = 15            # Keep fast ECMP sockets up to 60 MB; slow sockets (>12s/chunk) rotate immediately
MANIFEST_ACCEPT = ", ".join([
    "application/vnd.docker.distribution.manifest.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.index.v1+json",
])
SINGLE_MANIFEST_ACCEPT = ", ".join([
    "application/vnd.docker.distribution.manifest.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
])


def load_docker_auth(reg: str) -> str | None:
    cfg_path = Path.home() / ".docker" / "config.json"
    if not cfg_path.exists():
        return None
    data = json.loads(cfg_path.read_text(encoding="utf-8"))
    auths = data.get("auths", {})
    for key in (reg, f"https://{reg}", f"https://{reg}/v1/", f"https://{reg}/v2/"):
        entry = auths.get(key)
        if entry and entry.get("auth"):
            return entry["auth"]
    for k, entry in auths.items():
        if reg in k and entry and entry.get("auth"):
            return entry["auth"]
    return None


def parse_image_ref(ref: str) -> tuple[str, str, str]:
    ref = ref.strip()
    if "@" in ref:
        name, tag = ref.split("@", 1)
    else:
        last_slash = ref.rfind("/")
        last_colon = ref.rfind(":")
        if last_colon > last_slash:
            name, tag = ref[:last_colon], ref[last_colon + 1 :]
        else:
            name, tag = ref, "latest"
    parts = name.split("/")
    if len(parts) == 1:
        return "registry-1.docker.io", f"library/{parts[0]}", tag
    if "." in parts[0] or ":" in parts[0] or parts[0] == "localhost":
        host = parts[0]
        repo = "/".join(parts[1:])
        if host in ("docker.io", "index.docker.io"):
            host = "registry-1.docker.io"
            if "/" not in repo:
                repo = f"library/{repo}"
        return host, repo, tag
    return "registry-1.docker.io", name, tag


class TokenCache:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, str], tuple[str, float]] = {}
        self._realm_cache: dict[str, tuple[str, str]] = {}

    def get(self, sess: requests.Session, reg: str, repo: str, basic_b64: str | None, force: bool = False, actions: str = "pull") -> str:
        key = (reg, f"{repo}:{actions}")
        now = time.time()
        if not force:
            with self._lock:
                hit = self._cache.get(key)
                if hit and hit[1] > now + 60:
                    return hit[0]
        last_err: Exception | None = None
        for attempt in range(1, 5):
            try:
                if reg == "registry-1.docker.io":
                    url = f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:{actions}"
                    hdrs = {"Connection": "close"}
                    if basic_b64:
                        hdrs["Authorization"] = f"Basic {basic_b64}"
                    r = requests.get(url, headers=hdrs, timeout=25)
                    r.raise_for_status()
                    tok = r.json().get("token") or r.json().get("access_token")
                else:
                    with self._lock:
                        rs = self._realm_cache.get(reg)
                    if rs is None or attempt > 2:
                        probe = requests.get(f"https://{reg}/v2/", headers={"Connection": "close"}, timeout=20)
                        wa = probe.headers.get("Www-Authenticate", "")
                        mr = re.search(r'realm="([^"]+)"', wa)
                        ms = re.search(r'service="([^"]+)"', wa)
                        if not mr:
                            raise RuntimeError(f"No Bearer realm from {reg}/v2/: status={probe.status_code} wa={wa}")
                        rs = (mr.group(1), ms.group(1) if ms else "")
                        with self._lock:
                            self._realm_cache[reg] = rs
                    realm, svc = rs
                    sep = "&" if "?" in realm else "?"
                    url = f"{realm}{sep}service={svc}&scope=repository:{repo}:{actions}"
                    hdrs = {"Connection": "close"}
                    if basic_b64:
                        hdrs["Authorization"] = f"Basic {basic_b64}"
                    r = requests.get(url, headers=hdrs, timeout=25)
                    r.raise_for_status()
                    tok = r.json().get("token") or r.json().get("access_token")
                ttl = 180 if reg == "registry-1.docker.io" else 420
                with self._lock:
                    self._cache[key] = (tok, time.time() + ttl)
                return tok
            except Exception as e:
                last_err = e
                if attempt == 4:
                    raise RuntimeError(f"token fetch ({reg}/{repo}) failed: {e}") from e
                time.sleep(2.5 * attempt + random.uniform(0.3, 1.2))
        raise RuntimeError(f"token fetch ({reg}/{repo}) failed: {last_err}")


TOKENS = TokenCache()
BLOB_LOCKS_GUARD = threading.Lock()
BLOB_LOCKS: dict[tuple[str, str], threading.Lock] = {}
KNOWN_BLOBS: set[tuple[str, str]] = set()


def get_blob_lock(acr_repo: str, digest: str) -> threading.Lock:
    k = (acr_repo, digest)
    with BLOB_LOCKS_GUARD:
        lk = BLOB_LOCKS.get(k)
        if lk is None:
            lk = threading.Lock()
            BLOB_LOCKS[k] = lk
        return lk


def list_existing_tags(reg: str, ns: str, repos: set[str], acr_auth: str | None) -> dict[str, set[str]]:
    sess = requests.Session()
    existing: dict[str, set[str]] = {}
    for repo in sorted(repos):
        full_repo = f"{ns}/{repo}"
        try:
            tok = TOKENS.get(sess, reg, full_repo, acr_auth, actions="pull")
            r = sess.get(f"https://{reg}/v2/{full_repo}/tags/list", headers={"Authorization": f"Bearer {tok}"}, timeout=30)
            if r.status_code == 200:
                existing[repo] = set(r.json().get("tags") or [])
            else:
                existing[repo] = set()
        except Exception:
            existing[repo] = set()
    return existing


def acr_blob_exists(sess: requests.Session, reg: str, full_repo: str, digest: str, acr_auth: str | None) -> bool:
    if (full_repo, digest) in KNOWN_BLOBS:
        return True
    for attempt in range(1, 4):
        try:
            tok = TOKENS.get(sess, reg, full_repo, acr_auth, force=(attempt > 1), actions="pull,push")
            r = requests.head(
                f"https://{reg}/v2/{full_repo}/blobs/{digest}",
                headers={"Authorization": f"Bearer {tok}", "Connection": "close"},
                timeout=25,
            )
            if r.status_code == 401:
                continue
            if r.status_code == 200:
                KNOWN_BLOBS.add((full_repo, digest))
                return True
            return False
        except Exception:
            if attempt == 3:
                return False
            time.sleep(2 * attempt)
    return False


def download_blob_to_file(sess: requests.Session, src_reg: str, src_repo: str, digest: str, expected_size: int, dh_auth: str | None, path: Path) -> None:
    for attempt in range(1, 5):
        try:
            tok = TOKENS.get(sess, src_reg, src_repo, dh_auth, force=(attempt > 1), actions="pull")
            url = f"https://{src_reg}/v2/{src_repo}/blobs/{digest}"
            with sess.get(url, headers={"Authorization": f"Bearer {tok}"}, stream=True, timeout=(20, 120)) as r:
                if r.status_code == 401:
                    continue
                r.raise_for_status()
                got = 0
                with path.open("wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            got += len(chunk)
            if expected_size > 0 and got != expected_size:
                raise RuntimeError(f"size mismatch got={got} expected={expected_size}")
            return
        except Exception as e:
            if attempt == 4:
                raise RuntimeError(f"download {digest[:19]} failed: {e}") from e
            time.sleep(3 * attempt)


def upload_blob_chunked(
    sess: requests.Session,
    reg: str,
    full_repo: str,
    digest: str,
    path: Path,
    acr_auth: str | None,
    verbose: bool = False,
    max_blob_s: float = 1200.0,
) -> float:
    total_size = path.stat().st_size
    t_start = time.time()
    cur_chunk_size = (16 * 1024 * 1024) if total_size >= 512 * 1024 * 1024 else CHUNK_SIZE

    for session_try in range(1, 2 if verbose else 4):
        if time.time() - t_start > max_blob_s:
            raise RuntimeError(f"blob wall-clock limit ({max_blob_s:.0f}s) exceeded for {digest[:19]}")
        base_url = f"https://{reg}/v2/{full_repo}/blobs/uploads/"
        try:
            tok = TOKENS.get(sess, reg, full_repo, acr_auth, force=(session_try > 1), actions="pull,push")
            r = requests.post(base_url, headers={"Authorization": f"Bearer {tok}", "Connection": "close"}, timeout=30)
            if r.status_code == 401:
                tok = TOKENS.get(sess, reg, full_repo, acr_auth, force=True, actions="pull,push")
                r = requests.post(base_url, headers={"Authorization": f"Bearer {tok}", "Connection": "close"}, timeout=30)
        except Exception as e:
            if session_try == 3:
                raise RuntimeError(f"POST upload init exc: {e}") from e
            time.sleep(5 * session_try)
            continue
        if r.status_code not in (200, 202):
            if session_try == 3:
                raise RuntimeError(f"POST upload init HTTP {r.status_code}: {r.text[:160]}")
            time.sleep(5 * session_try)
            continue

        loc = urljoin(base_url, r.headers["Location"])
        if verbose:
            print(f"  POST init HTTP {r.status_code} loc={loc.split('?')[0]} (has_q={'?' in loc})", flush=True)
        offset = 0
        next_log_mb = 256
        session_failed = False
        bytes_on_sock = 0
        up_sess = requests.Session()

        with path.open("rb") as f:
            while offset < total_size:
                if time.time() - t_start > max_blob_s:
                    up_sess.close()
                    raise RuntimeError(f"blob wall-clock limit ({max_blob_s:.0f}s) exceeded at {offset}/{total_size}")
                chunk_ok = False
                last_err = ""

                if bytes_on_sock >= 64 * 1024 * 1024:
                    up_sess.close()
                    up_sess = requests.Session()
                    bytes_on_sock = 0

                for c_try in range(1, 5):
                    # Re-read using current adaptive chunk size (steps down 24MB -> 12MB -> 4MB on transient stall)
                    f.seek(offset)
                    chunk = f.read(cur_chunk_size)
                    if not chunk:
                        chunk_ok = True
                        break
                    end = offset + len(chunk) - 1
                    try:
                        hdrs = {
                            "Authorization": f"Bearer {tok}",
                            "Content-Type": "application/octet-stream",
                            "Content-Range": f"{offset}-{end}",
                            "Content-Length": str(len(chunk)),
                        }
                        ct0 = time.time()
                        pr = up_sess.patch(loc, data=chunk, headers=hdrs, timeout=(240, 240))
                        if pr.status_code == 401:
                            tok = TOKENS.get(sess, reg, full_repo, acr_auth, force=True, actions="pull,push")
                            continue
                        if pr.status_code in (200, 202):
                            if "Location" in pr.headers:
                                loc = urljoin(loc, pr.headers["Location"])
                            offset += len(chunk)
                            bytes_on_sock += len(chunk)
                            chunk_ok = True
                            dt = max(time.time() - ct0, 0.01)
                            mb = len(chunk) / (1024 * 1024)
                            if (mb / dt) < 0.35:
                                # Socket started slowing down early; rotate immediately before next chunk
                                bytes_on_sock = 64 * 1024 * 1024
                            if verbose:
                                print(
                                    f"  chunk {offset/(1024*1024):6.1f}/{total_size/(1024*1024):.1f}MB "
                                    f"({mb/dt:.2f} MB/s, {dt:.1f}s, csz={cur_chunk_size//(1024*1024)}MB)",
                                    flush=True,
                                )
                            elif total_size >= 256 * 1024 * 1024 and offset >= next_log_mb * 1024 * 1024:
                                el = max(time.time() - t_start, 0.1)
                                print(
                                    f"  blob {digest[:16]} {offset/(1024*1024):.0f}/{total_size/(1024*1024):.0f}MB "
                                    f"(avg {offset/(1024*1024)/el:.2f} MB/s, last {mb/dt:.2f} MB/s, {el:.0f}s, csz={cur_chunk_size//(1024*1024)}MB, sess={session_try})",
                                    flush=True,
                                )
                                next_log_mb += 256
                            break
                        if pr.status_code == 416:
                            # Range already partially/fully applied on server; query upload status
                            sr = requests.get(loc, headers={"Authorization": f"Bearer {tok}", "Connection": "close"}, timeout=20)
                            if sr.status_code == 204 and "Range" in sr.headers:
                                srv_end = int(sr.headers["Range"].split("-")[-1])
                                offset = srv_end + 1
                                if "Location" in sr.headers:
                                    loc = urljoin(loc, sr.headers["Location"])
                                chunk_ok = True
                                break
                            last_err = f"HTTP 416 (status={sr.status_code})"
                            break
                        if pr.status_code in (404, 400):
                            last_err = f"HTTP {pr.status_code} ({time.time()-ct0:.1f}s): {pr.text[:140]}"
                            if verbose:
                                print(f"  chunk {offset} try {c_try}: {last_err}", flush=True)
                            break
                        last_err = f"HTTP {pr.status_code} ({time.time()-ct0:.1f}s): {pr.text[:140]}"
                        if verbose:
                            print(f"  chunk {offset} try {c_try}: {last_err}", flush=True)
                    except Exception as e:
                        last_err = f"EXC ({time.time()-ct0:.1f}s, csz={cur_chunk_size//(1024*1024)}MB): {str(e)[:160]}"
                        if verbose:
                            print(f"  chunk {offset} try {c_try}: {last_err}", flush=True)
                        up_sess.close()
                        up_sess = requests.Session()
                        bytes_on_sock = 0
                        # Check whether the chunk actually completed on server before retrying
                        try:
                            sr = requests.get(loc, headers={"Authorization": f"Bearer {tok}", "Connection": "close"}, timeout=20)
                            if sr.status_code == 204 and "Range" in sr.headers:
                                srv_end = int(sr.headers["Range"].split("-")[-1])
                                if "Location" in sr.headers:
                                    loc = urljoin(loc, sr.headers["Location"])
                                if srv_end >= end:
                                    offset = srv_end + 1
                                    chunk_ok = True
                                    break
                        except Exception:
                            pass
                        # Step down chunk size if larger chunk stalled mid-flight (24MB -> 12MB -> 4MB)
                        if cur_chunk_size > CHUNK_SIZE:
                            cur_chunk_size = max(CHUNK_SIZE, cur_chunk_size // 2)
                            print(f"  blob {digest[:16]} stepping down chunk size -> {cur_chunk_size//(1024*1024)}MB after: {last_err}", flush=True)
                    time.sleep(3 * c_try + random.uniform(0.5, 2.0))

                if not chunk_ok:
                    print(
                        f"  blob {digest[:16]} session {session_try}/3 failed at "
                        f"{offset/(1024*1024):.1f}/{total_size/(1024*1024):.1f}MB ({time.time()-t_start:.0f}s): {last_err}",
                        flush=True,
                    )
                    session_failed = True
                    break
        up_sess.close()

        if session_failed:
            time.sleep(4 * session_try)
            continue

        # Finalize blob with PUT ?digest=... (fresh connection avoids stale keep-alive BrokenPipeError)
        sep = "&" if "?" in loc else "?"
        put_url = f"{loc}{sep}digest={digest}"
        for p_try in range(1, 5):
            try:
                tok = TOKENS.get(sess, reg, full_repo, acr_auth, force=(p_try > 1), actions="pull,push")
                fr = requests.put(put_url, headers={"Authorization": f"Bearer {tok}", "Content-Length": "0", "Connection": "close"}, timeout=60)
            except Exception as e:
                if p_try == 4:
                    raise RuntimeError(f"PUT finalize exc: {e}") from e
                time.sleep(3 * p_try)
                continue
            if fr.status_code in (200, 201):
                KNOWN_BLOBS.add((full_repo, digest))
                return time.time() - t_start
            if fr.status_code == 401:
                continue
            if p_try == 4:
                raise RuntimeError(f"PUT finalize HTTP {fr.status_code}: {fr.text[:160]}")
            time.sleep(3 * p_try)

    raise RuntimeError(f"chunked upload failed after 3 sessions for {digest[:19]} ({total_size/(1024*1024):.1f}MB)")


def sync_image_chunked(
    r: dict[str, str],
    reg: str,
    ns: str,
    acr_auth: str | None,
    dh_auth: str | None,
    verbose: bool = False,
) -> tuple[str, str, str]:
    src = r["source_image"]
    acr_repo = r["acr_repo"]
    acr_tag = r["acr_tag"]
    full_repo = f"{ns}/{acr_repo}"
    dst = f"{reg}/{full_repo}:{acr_tag}"
    src_reg, src_repo, src_tag = parse_image_ref(src)
    src_auth = dh_auth if src_reg == "registry-1.docker.io" else None

    sess = requests.Session()
    t0 = time.time()

    # 1. Fetch source manifest (resolve amd64 if multi-arch index; auto-refresh on 401, retry on transient drop)
    mr = None
    for mf_try in range(1, 4):
        try:
            src_tok = TOKENS.get(sess, src_reg, src_repo, src_auth, force=(mf_try > 1), actions="pull")
            mr = requests.get(
                f"https://{src_reg}/v2/{src_repo}/manifests/{src_tag}",
                headers={"Authorization": f"Bearer {src_tok}", "Accept": MANIFEST_ACCEPT, "Connection": "close"},
                timeout=30,
            )
            if mr.status_code == 401:
                continue
            if mr.status_code == 404:
                return (r["idx"], f"FAILED_404: {src}", dst)
            mr.raise_for_status()
            break
        except Exception as e:
            if mf_try == 3:
                raise RuntimeError(f"GET manifest exc: {e}") from e
            time.sleep(2 * mf_try)
    assert mr is not None
    mf_bytes = mr.content
    mf_ct = mr.headers.get("Content-Type", "application/vnd.docker.distribution.manifest.v2+json")
    mf = mr.json()

    if "manifests" in mf:
        cand = None
        for m in mf["manifests"]:
            plat = m.get("platform") or {}
            if plat.get("architecture") == "amd64" and plat.get("os", "linux") == "linux":
                cand = m["digest"]
                break
        if not cand:
            cand = mf["manifests"][0]["digest"]
        mr2 = requests.get(
            f"https://{src_reg}/v2/{src_repo}/manifests/{cand}",
            headers={"Authorization": f"Bearer {src_tok}", "Accept": SINGLE_MANIFEST_ACCEPT, "Connection": "close"},
            timeout=30,
        )
        mr2.raise_for_status()
        mf_bytes = mr2.content
        mf_ct = mr2.headers.get("Content-Type", "application/vnd.docker.distribution.manifest.v2+json")
        mf = mr2.json()

    # 2. Collect config + all layers
    blobs = []
    if mf.get("config"):
        blobs.append(mf["config"])
    for layer in mf.get("layers", []):
        if "foreign" in layer.get("mediaType", ""):
            continue
        blobs.append(layer)

    uploaded_mb = 0.0
    dedup_cnt = 0
    for b in blobs:
        digest = b["digest"]
        size = int(b.get("size") or 0)
        if acr_blob_exists(sess, reg, full_repo, digest, acr_auth):
            dedup_cnt += 1
            continue
        lk = get_blob_lock(full_repo, digest)
        with lk:
            if acr_blob_exists(sess, reg, full_repo, digest, acr_auth):
                dedup_cnt += 1
                continue
            with tempfile.NamedTemporaryFile(prefix="sci_blob_", suffix=".bin", delete=False) as tf:
                tmp_path = Path(tf.name)
            try:
                if verbose:
                    print(f"[{r['idx']}] pulling {digest[:19]} ({size/(1024*1024):.2f}MB)...", flush=True)
                download_blob_to_file(sess, src_reg, src_repo, digest, size, src_auth, tmp_path)
                if verbose:
                    print(f"[{r['idx']}] uploading {digest[:19]} ({size/(1024*1024):.2f}MB) in {CHUNK_SIZE//(1024*1024)}MB chunks...", flush=True)
                max_blob_s = min(16000.0, max(2400.0, (size / (1024 * 1024)) * 6.0))
                upload_blob_chunked(sess, reg, full_repo, digest, tmp_path, acr_auth, verbose=verbose, max_blob_s=max_blob_s)
                uploaded_mb += size / (1024 * 1024)
            finally:
                try:
                    tmp_path.unlink(missing_ok=True)
                except Exception:
                    pass

    # 3. PUT manifest (fresh connection avoids stale keep-alive BrokenPipeError after long blob uploads)
    for m_try in range(1, 5):
        try:
            tok = TOKENS.get(sess, reg, full_repo, acr_auth, force=(m_try > 1), actions="pull,push")
            pr = requests.put(
                f"https://{reg}/v2/{full_repo}/manifests/{acr_tag}",
                data=mf_bytes,
                headers={"Authorization": f"Bearer {tok}", "Content-Type": mf_ct, "Connection": "close"},
                timeout=60,
            )
        except Exception as e:
            if m_try == 4:
                raise RuntimeError(f"PUT manifest exc: {e}") from e
            time.sleep(3 * m_try)
            continue
        if pr.status_code in (200, 201):
            dt = time.time() - t0
            return (r["idx"], f"copied({dt:.1f}s, ul={uploaded_mb:.1f}MB, dedup={dedup_cnt}/{len(blobs)})", dst)
        if pr.status_code == 401:
            continue
        if m_try == 4:
            raise RuntimeError(f"PUT manifest HTTP {pr.status_code}: {pr.text[:200]}")
        time.sleep(3 * m_try)
    raise RuntimeError("PUT manifest exhausted retries")


def main() -> None:
    manifest = os.environ["MANIFEST"]
    start = int(os.environ["START_IDX"])
    batch = int(os.environ["BATCH_SIZE"])
    reg = os.environ["ACR_REG"].strip().rstrip("/")
    ns = (os.environ.get("ACR_NS") or "sciagent-rollout").strip("/") or "sciagent-rollout"
    workers = max(1, int(os.environ["CONCURRENCY"]))

    acr_auth = load_docker_auth(reg)
    dh_auth = load_docker_auth("index.docker.io") or load_docker_auth("registry-1.docker.io")
    if not acr_auth:
        raise RuntimeError(f"Missing ACR auth for {reg} in ~/.docker/config.json")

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
        f"Chunked-sync {len(rows)} images (idx {start}..{start + batch - 1}) -> {reg}/{ns}/... "
        f"(workers={workers}, chunk={CHUNK_SIZE // (1024*1024)}MB)",
        flush=True,
    )
    if not rows:
        return

    repos = {r["acr_repo"] for r in rows}
    existing = list_existing_tags(reg, ns, repos, acr_auth)
    already = sum(1 for r in rows if r["acr_tag"] in existing.get(r["acr_repo"], set()))
    print(f"Pre-check across {len(repos)} ACR repos: {already}/{len(rows)} already cached.", flush=True)

    verbose_small = len(rows) <= 5

    def worker(r: dict[str, str]) -> tuple[str, str, str]:
        dst = f"{reg}/{ns}/{r['acr_repo']}:{r['acr_tag']}"
        if r["acr_tag"] in existing.get(r["acr_repo"], set()):
            return (r["idx"], "cached", dst)
        last_err = ""
        max_att = 1 if verbose_small else (2 if "mimo" in r["source_image"].lower() else 3)
        for attempt in range(1, max_att + 1):
            try:
                return sync_image_chunked(r, reg, ns, acr_auth, dh_auth, verbose=verbose_small)
            except Exception as e:
                last_err = str(e).replace("\n", " | ")[:240]
                print(f"[{r['idx']}] retry {attempt}/{max_att}: {last_err}", flush=True)
                backoff = (15 if "429" in last_err or "TOOMANYREQUESTS" in last_err else 6) * attempt
                time.sleep(backoff + random.uniform(1.0, 3.0))
        return (r["idx"], f"FAILED: {last_err}", dst)

    ok, cached, fail = 0, 0, 0
    t_all = time.time()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(worker, r) for r in rows]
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
                if ok <= 5 or ok % 5 == 0 or (ok + fail) == len(rows):
                    print(f"[{idx}] {status} ({ok}/{len(rows)} ok, {fail} fail) -> {dst}", flush=True)

    print(f"Batch complete in {time.time() - t_all:.1f}s: ok={ok} (cached={cached}), fail={fail}", flush=True)
    if fail:
        sys.exit(1)


if __name__ == "__main__":
    main()
