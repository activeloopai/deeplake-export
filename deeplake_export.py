#!/usr/bin/env python3
"""
deeplake_export.py: save your Deep Lake datasets from app.activeloop.ai before the
hosted platform shuts down on 2027-01-18, and check that the copies work without it.

Requirements: Python >= 3.9 and

    pip install "deeplake==4.7.7" boto3

Quick start:

    export ACTIVELOOP_TOKEN=...      # app.activeloop.ai -> your profile -> API tokens
    python deeplake_export.py inventory --org my-org
    python deeplake_export.py export --org my-org --dest ./deeplake-exports
    python deeplake_export.py verify ./deeplake-exports/my-org/my-dataset

What "export" does for each dataset (details in README.md):
  1. Copies every file of the dataset, byte for byte, with all versions, branches and tags.
     Re-running resumes; each file is checked by size and MD5.
  2. Makes the copy independent of the platform: the copy is opened with the Activeloop
     backend switched off, and every branch and tag must match the source.
  3. Audits link columns: every linked URL is listed, grouped by bucket or host, and a
     sample of each group is read with your own credentials only. Links that only the
     platform can read are downloaded and a standalone dataset pointing at the local files
     is built, because they will be unreachable after the shutdown.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import contextlib
import datetime as dt
import hashlib
import json
import logging
import os
import random
import re
import shutil
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

TOOL_VERSION = "1.0.0"
DEFAULT_API = "https://app.activeloop.ai"
SHUTDOWN_DATE = "2027-01-18"
MIN_DEEPLAKE = (4, 7, 7)
# Nothing listens on the discard port: an SDK call that still needs the backend fails at once.
DEAD_ENDPOINT = "http://127.0.0.1:9"
API_VERSION_HEADER = "2024-10-01"  # the value deeplake 4.x sends
LOG_DIR = "_deeplake_log"
HOSTED_REPO_TYPES = {"protected", "db_engine", "public", "private"}
OWN_BUCKET_REPO_TYPES = {"s3", "s3:role", "gcs", "gcs_federated", "azure"}

log = logging.getLogger("deeplake_export")


# --------------------------------------------------------------------------- utilities


class ExportError(Exception):
    """An error with a message meant for the user."""


def human_bytes(n: Optional[float]) -> str:
    if n is None:
        return "?"
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} TB"


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


_SAFE = re.compile(r"[^A-Za-z0-9._-]")


def safe_name(name: str) -> str:
    cleaned = _SAFE.sub("_", name).strip(".")
    if not cleaned:
        raise ExportError(f"Cannot make a folder name from {name!r}")
    return cleaned


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True, default=str))
    os.replace(tmp, path)


def read_json(path: Path, default: Any = None) -> Any:
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return default


def parse_al_url(url: str) -> Tuple[str, str]:
    m = re.fullmatch(r"(?:al|hub)://([^/]+)/([^/]+)/?", url.strip())
    if not m:
        raise ExportError(f"{url!r} is not a platform dataset path like al://org/dataset")
    return m.group(1), m.group(2)


def parse_bucket_url(url: str) -> Tuple[str, str, str]:
    """('s3'|'gcs'|'azure'|..., bucket, key prefix without leading slash)"""
    p = urllib.parse.urlparse(url)
    scheme = {"gs": "gcs", "gcp": "gcs", "az": "azure"}.get(p.scheme, p.scheme)
    return scheme, p.netloc, p.path.lstrip("/")


def version_tuple(v: str) -> Tuple[int, ...]:
    out = []
    for part in v.split("."):
        m = re.match(r"\d+", part)
        out.append(int(m.group(0)) if m else 0)
    return tuple(out)


class Redacted(str):
    """Keeps a secret out of reprs and logs."""

    def __repr__(self) -> str:
        return "'***'"


# --------------------------------------------------------------------------- deeplake


_deeplake = None


def dl():
    """Imports deeplake on first use, so that --help works without it."""
    global _deeplake
    if _deeplake is None:
        try:
            import deeplake  # noqa: F401
        except ImportError:
            raise ExportError('deeplake is not installed: pip install "deeplake==4.7.7"')
        if version_tuple(deeplake.__version__) < MIN_DEEPLAKE:
            raise ExportError(
                f"deeplake {deeplake.__version__} is installed; this tool needs "
                f"{'.'.join(map(str, MIN_DEEPLAKE))} or later. Older 4.x releases cannot "
                "list link URLs and silently misread some link columns. Install it in a "
                'separate environment (Python >= 3.9): pip install "deeplake==4.7.7"'
            )
        if version_tuple(deeplake.__version__)[0] != 4:
            raise ExportError(f"deeplake {deeplake.__version__} is not a 4.x release")
        _deeplake = deeplake
    return _deeplake


class Backend:
    """Switches the deeplake SDK between the platform and 'no backend at all'."""

    def __init__(self, api: str, token: Optional[str]):
        self.api = api.rstrip("/")
        self.token = Redacted(token) if token else None

    @contextlib.contextmanager
    def online(self):
        deeplake = dl()
        saved = deeplake.client.endpoint, os.environ.get("ACTIVELOOP_TOKEN")
        deeplake.client.endpoint = self.api
        if self.token:
            os.environ["ACTIVELOOP_TOKEN"] = str(self.token)
        try:
            yield
        finally:
            deeplake.client.endpoint = saved[0]
            _restore_env("ACTIVELOOP_TOKEN", saved[1])

    @staticmethod
    @contextlib.contextmanager
    def offline():
        """Every SDK call in this block runs as it will after the shutdown."""
        deeplake = dl()
        saved = deeplake.client.endpoint, os.environ.pop("ACTIVELOOP_TOKEN", None)
        deeplake.client.endpoint = DEAD_ENDPOINT
        try:
            yield
        finally:
            deeplake.client.endpoint = saved[0]
            _restore_env("ACTIVELOOP_TOKEN", saved[1])


def _restore_env(name: str, value: Optional[str]) -> None:
    if value is None:
        os.environ.pop(name, None)
    else:
        os.environ[name] = value


def prefetcher(view, raw_columns: Iterable[str], batch_size: int = 256):
    """deeplake's own batch reader, as deeplake.convert uses it. A column in raw_columns
    comes back as stored: the URL for a link, the encoded file for an image."""
    return dl()._deeplake._Prefetcher(view, batch_size=batch_size, raw_columns=set(raw_columns))


def column_kinds(view) -> Dict[str, Dict[str, Any]]:
    deeplake = dl()
    kinds = {}
    raw_kinds = {deeplake.types.TypeKind.Image, deeplake.types.TypeKind.SegmentMask, deeplake.types.TypeKind.Medical}
    # The same set deeplake.convert reads undecoded.
    for c in view.schema.columns:
        d = c.dtype
        kinds[c.name] = {
            "dtype": str(d),
            "is_link": bool(d.is_link),
            "raw": (not d.is_link) and d.kind in raw_kinds,
        }
    return kinds


def quote_column(name: str) -> str:
    if '"' in name:
        raise ExportError(f"column name {name!r} contains a double quote, which a query cannot name")
    return '"' + name + '"'


def non_link_view(view):
    """(view of the non-link columns, their names); link columns are read separately: reading
    them with the rest triggers SDK bugs for columns whose rows were updated in place."""
    names = [c.name for c in view.schema.columns if not c.dtype.is_link]
    if not names:
        return None, []
    if len(names) == len(view.schema.columns):
        return view, names
    return view.query("SELECT " + ", ".join(quote_column(n) for n in names)), names


def raw_read_columns(view) -> List[str]:
    """Columns to read undecoded: link columns (or the SDK would fetch every linked file)
    and encoded media (or it would decode and lose the original bytes)."""
    return [n for n, k in column_kinds(view).items() if k["is_link"] or k["raw"]]


# --------------------------------------------------------------------------- dataset log


def _lz4_block_decompress(src: bytes, size: int) -> bytes:
    """Plain-Python LZ4 block decoder, used when the lz4 package is not installed."""
    dst = bytearray()
    i, n = 0, len(src)
    while i < n:
        token = src[i]
        i += 1
        lit = token >> 4
        if lit == 15:
            while True:
                b = src[i]
                i += 1
                lit += b
                if b != 255:
                    break
        dst += src[i : i + lit]
        i += lit
        if i >= n:
            break
        offset = src[i] | (src[i + 1] << 8)
        i += 2
        mlen = token & 15
        if mlen == 15:
            while True:
                b = src[i]
                i += 1
                mlen += b
                if b != 255:
                    break
        mlen += 4
        start = len(dst) - offset
        if offset == 0 or start < 0:
            raise ValueError("corrupt LZ4 block")
        for k in range(mlen):
            dst.append(dst[start + k])
    if len(dst) != size:
        raise ValueError(f"LZ4 block decoded to {len(dst)} bytes, expected {size}")
    return bytes(dst)


def read_log_text(path: Path) -> str:
    data = path.read_bytes()
    if path.name.endswith(".lz4"):
        size = int.from_bytes(data[:4], "little")
        try:
            import lz4.block  # type: ignore

            data = lz4.block.decompress(data[4:], uncompressed_size=size)
        except ImportError:
            data = _lz4_block_decompress(data[4:], size)
    return data.decode("utf-8")


def log_files(root: Path) -> List[Path]:
    base = root / LOG_DIR
    return sorted(
        p for p in base.rglob("*") if p.is_file() and (p.name.endswith(".jsonl") or p.name.endswith(".jsonl.lz4"))
    )


def scan_v4_log(root: Path) -> Dict[str, Any]:
    """What the dataset log says, in both dialects (4.0-4.6: long keys; 4.7+: short keys)."""
    info: Dict[str, Any] = {
        "releases": set(),
        "creds_keys": [],
        "dataset_links": [],
        "columns": {},
        "updated_column_ids": set(),
        "unreadable_files": [],
    }
    for p in log_files(root):
        rel = str(p.relative_to(root))
        try:
            lines = read_log_text(p).splitlines()
        except Exception as e:  # noqa: BLE001
            info["unreadable_files"].append({"file": rel, "error": str(e)})
            continue
        for lineno, line in enumerate(lines):
            if not line.strip():
                continue
            try:
                obj = json.loads(line)
            except ValueError:
                info["unreadable_files"].append({"file": rel, "error": f"line {lineno} is not JSON"})
                continue
            for op, body in obj.items():
                body = body if isinstance(body, dict) else {}
                where = {"file": rel, "line": lineno, "compressed": p.name.endswith(".lz4")}
                if op == "commit" and body.get("release"):
                    info["releases"].add(body["release"])
                elif op == "addCredsKey":
                    info["creds_keys"].append({**where, "key": body.get("creds_key", body.get("c"))})
                elif op == "linkTag":
                    info["dataset_links"].append({**where, "name": body.get("name"), "target": body.get("target")})
                elif op == "createColumn":
                    t = body.get("type", body.get("t")) or {}
                    cid = body.get("id", body.get("i"))
                    col = info["columns"].setdefault(cid, {"names": []})
                    col["kind"] = t.get("kind", t.get("k"))
                    col["written_before_4_7"] = "id" in body  # deeplake < 4.7 wrote long keys
                    col["names"].append(body.get("name", body.get("n")))
                elif op == "renameColumn":
                    cid = body.get("id", body.get("i"))
                    info["columns"].setdefault(cid, {"names": [], "kind": None})
                    info["columns"][cid]["names"].append(body.get("name", body.get("n")))
                elif op == "updateData":
                    info["updated_column_ids"].add(body.get("columnId", body.get("c")))
    return info


def updated_link_column_names(info: Dict[str, Any]) -> List[str]:
    """Link columns created by deeplake < 4.7 whose rows were later updated in place. Every 4.x
    release tested (4.2.6, 4.7.7) misreads them: slices and queries return the links the rows had
    before the update, and ds.batches()/pytorch() return no rows at all. Reading row by row,
    get_linked_bytes and the raw link listing are correct."""
    names = set()
    for cid in info["updated_column_ids"]:
        col = info["columns"].get(cid)
        if col and col.get("kind") == "link" and col.get("written_before_4_7"):
            names.update(n for n in col["names"] if n)
    return sorted(names)


def detach_creds_keys(root: Path, backup_root: Path) -> List[Dict[str, Any]]:
    """Removes the platform link-credentials entry (addCredsKey) from the plain-text log files.

    deeplake 4.0-4.6 refuses to open any copy that carries one ("not connected to Activeloop
    platform"); 4.7+ ignores it outside al:// paths. Without it, link columns read with your
    own cloud credentials. Each changed file is backed up first, and nothing else changes.
    Entries in compressed (.lz4) log files are left alone: only 4.7+ writes those, and 4.7+
    can open the dataset with them.
    """
    changed = []
    for p in log_files(root):
        if p.name.endswith(".lz4"):
            continue
        raw = p.read_bytes()
        lines = raw.split(b"\n")
        keep, removed = [], []
        for line in lines:
            s = line.strip()
            if s:
                obj = json.loads(s)
                if list(obj.keys()) == ["addCredsKey"]:
                    removed.append(obj["addCredsKey"])
                    continue
            keep.append(line)
        if not removed:
            continue
        backup = backup_root / p.relative_to(root)
        backup.parent.mkdir(parents=True, exist_ok=True)
        if not backup.exists():
            shutil.copy2(p, backup)
        tmp = p.with_name(p.name + ".export-tmp")
        tmp.write_bytes(b"\n".join(keep))
        os.replace(tmp, p)
        changed.append({"file": str(p.relative_to(root)), "removed": removed, "backup": str(backup)})
    return changed


def restore_backups(root: Path, backup_root: Path) -> None:
    for b in backup_root.rglob("*"):
        if b.is_file():
            target = root / b.relative_to(backup_root)
            shutil.copy2(b, target)


def rewrite_dataset_link_targets(root: Path, mapping: Dict[str, str], backup_root: Path) -> List[Dict[str, Any]]:
    """Points a linked dataset (deeplake.link) at the exported copy of its target."""
    changed = []
    for p in log_files(root):
        if p.name.endswith(".lz4"):
            continue
        lines = p.read_bytes().split(b"\n")
        out, hits = [], []
        for line in lines:
            s = line.strip()
            if s:
                obj = json.loads(s)
                body = obj.get("linkTag")
                if isinstance(body, dict) and body.get("target") in mapping:
                    hits.append({"from": body["target"], "to": mapping[body["target"]]})
                    body["target"] = mapping[body["target"]]
                    line = json.dumps(obj, separators=(",", ":")).encode()
            out.append(line)
        if hits:
            backup = backup_root / p.relative_to(root)
            backup.parent.mkdir(parents=True, exist_ok=True)
            if not backup.exists():
                shutil.copy2(p, backup)
            tmp = p.with_name(p.name + ".export-tmp")
            tmp.write_bytes(b"\n".join(out))
            os.replace(tmp, p)
            changed.append({"file": str(p.relative_to(root)), "changes": hits})
    return changed


def dataset_format(root: Path) -> str:
    if (root / LOG_DIR).is_dir():
        return "v4"
    if (root / "dataset_meta.json").is_file():
        return "v3"
    return "unknown"


# --------------------------------------------------------------------------- platform API


class ApiError(ExportError):
    def __init__(self, status: Optional[int], message: str, path: str):
        self.status = status
        self.path = path
        super().__init__(f"{path}: {'HTTP ' + str(status) + ': ' if status else ''}{message}")


class Api:
    """The few platform endpoints the export needs, with your token. Read-only."""

    def __init__(self, base: str, token: str, timeout: int = 60):
        self.base = base.rstrip("/")
        self.token = Redacted(token)
        self.timeout = timeout

    def get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        delay = 2.0
        for attempt in range(6):
            req = urllib.request.Request(
                url,
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Activeloop-Api-Version": API_VERSION_HEADER,
                    "Accept": "application/json",
                    "User-Agent": f"deeplake-export/{TOOL_VERSION}",
                },
            )
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as r:
                    body = r.read()
                    return json.loads(body) if body else None
            except urllib.error.HTTPError as e:
                body = e.read()[:4000].decode("utf-8", "replace")
                if e.code in (429, 500, 502, 503, 504) and attempt < 5:
                    time.sleep(delay + random.random())
                    delay *= 2
                    continue
                raise ApiError(e.code, _error_message(e.code, body), path) from None
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as e:
                if attempt < 5:
                    time.sleep(delay + random.random())
                    delay *= 2
                    continue
                raise ApiError(None, f"cannot reach {self.base}: {e}", path) from None
        raise ApiError(None, "gave up after retries", path)

    def my_orgs(self) -> List[Dict[str, Any]]:
        return self.get("/api/organizations/my") or []

    def datasets(self, org: str) -> List[Dict[str, Any]]:
        """Every dataset of the org that you can see. Sorted by name, so that pages are stable."""
        out, seen, skip, page = [], set(), 0, 1000
        while True:
            res = self.get("/api/datasets/new", {"organization": org, "limit": page, "skip": skip, "sortby": "name", "sortdir": "asc"}) or {}
            items = res.get("items", []) if isinstance(res, dict) else res
            for i in items:
                key = (i.get("organization", org), i.get("name"))
                if key[0] == org and key not in seen:
                    seen.add(key)
                    out.append(i)
            skip += page
            if len(items) < page or (isinstance(res, dict) and skip >= res.get("count", 0)):
                return out

    def dataset_creds(self, org: str, ds: str) -> Dict[str, Any]:
        q = urllib.parse.quote
        return self.get(f"/api/org/{q(org, safe='')}/ds/{q(ds, safe='')}/creds", {"no_cache": "true", "mode": "r"})


def _error_message(status: int, body: str) -> str:
    detail: Any = body
    with contextlib.suppress(ValueError):
        detail = json.loads(body).get("detail", body)
    if isinstance(detail, dict):
        code = str(detail.get("code", ""))
        text = detail.get("description") or json.dumps(detail)[:300]
        if "AGREEMENT" in code.upper():
            text += " Open the dataset on app.activeloop.ai, accept its agreement, then run again."
        return text
    if status == 401:
        return "the token was refused. Create a new API token on app.activeloop.ai and set ACTIVELOOP_TOKEN."
    if status == 404:
        return f"not found or scheduled for deletion ({str(detail)[:200]})"
    return str(detail)[:300]


# --------------------------------------------------------------------------- file copy


class SourceChanged(Exception):
    """A file differs from its listing: it changed during the copy."""


class S3Source:
    """Reads a dataset's files from S3-compatible storage (all Activeloop-hosted datasets,
    and datasets connected from S3) with the short-lived read credentials the platform
    issues. Credentials are renewed before they expire."""

    def __init__(self, fetch: Callable[[], Dict[str, Any]], workers: int):
        self._fetch = fetch
        self._workers = workers
        self._lock = threading.Lock()
        self._client = None
        self._expires = 0.0
        self.bucket = self.prefix = ""
        self.path = ""
        self._refresh()

    def _refresh(self) -> None:
        try:
            import boto3  # type: ignore
            from botocore.config import Config  # type: ignore
        except ImportError:
            raise ExportError("boto3 is not installed (pip install boto3), or use --engine deeplake")
        resp = self._fetch()
        path, creds = resp.get("path") or "", resp.get("creds") or {}
        region = creds.get("region") or creds.get("aws_region") or "us-east-1"
        scheme, bucket, prefix = parse_bucket_url(path)
        if scheme != "s3":
            raise ExportError(f"not S3 storage: {path}")
        if self.path and path.rstrip("/") != self.path.rstrip("/"):
            log.info("  the platform now serves this dataset from %s (another region replica)", path)
        self.path, self.bucket, self.prefix = path, bucket, (prefix.rstrip("/") + "/") if prefix else ""
        self._client = boto3.session.Session().client(
            "s3",
            aws_access_key_id=creds.get("aws_access_key_id"),
            aws_secret_access_key=creds.get("aws_secret_access_key"),
            aws_session_token=creds.get("aws_session_token"),
            # Explicit, so that an AWS_ENDPOINT_URL set for your own storage is not used here.
            endpoint_url=creds.get("endpoint_url") or creds.get("endpoint") or f"https://s3.{region}.amazonaws.com",
            region_name=region,
            config=Config(
                retries={"max_attempts": 10, "mode": "adaptive"},
                max_pool_connections=max(10, self._workers * 2),
                connect_timeout=30,
                read_timeout=300,
            ),
        )
        exp = creds.get("expiration")
        try:
            self._expires = float(exp) if exp not in (None, "") else time.time() + 3600
        except (TypeError, ValueError):
            with contextlib.suppress(ValueError):
                self._expires = dt.datetime.fromisoformat(str(exp).replace("Z", "+00:00")).timestamp()

    def client(self, force: bool = False):
        with self._lock:
            if force or time.time() > self._expires - 600:
                self._refresh()
            return self._client

    def list(self) -> List[Dict[str, Any]]:
        out, token = [], None
        while True:
            kw = {"Bucket": self.bucket, "Prefix": self.prefix, "MaxKeys": 1000}
            if token:
                kw["ContinuationToken"] = token
            res = self._call(lambda c: c.list_objects_v2(**kw))
            for o in res.get("Contents", []):
                rel = o["Key"][len(self.prefix) :]
                if not rel or rel.endswith("/"):
                    continue
                out.append({"key": rel, "size": o["Size"], "etag": o.get("ETag", "").strip('"')})
            if not res.get("IsTruncated"):
                return out
            token = res["NextContinuationToken"]

    def download(self, rel: str, dest: Path, size: int, etag: str) -> str:
        def fetch(c):
            r = c.get_object(Bucket=self.bucket, Key=self.prefix + rel)
            md5 = hashlib.md5()
            tmp = dest.with_name(dest.name + ".part")
            got = 0
            with open(tmp, "wb") as f:
                for chunk in r["Body"].iter_chunks(1 << 20):
                    f.write(chunk)
                    md5.update(chunk)
                    got += len(chunk)
            digest = md5.hexdigest()
            # The ETag is the MD5 of the content, except for multipart uploads (it then contains
            # a "-") and for objects encrypted with KMS or customer keys.
            plain = r.get("ServerSideEncryption") in (None, "AES256") and not r.get("SSECustomerAlgorithm")
            if got != size or (plain and re.fullmatch(r"[0-9a-f]{32}", etag) and digest != etag):
                tmp.unlink()
                if r.get("ETag", "").strip('"') != etag or r.get("ContentLength") != size:
                    raise SourceChanged(rel)
                raise IOError(f"{rel}: received {got} bytes with MD5 {digest}; the source lists {size} bytes, ETag {etag}")
            os.replace(tmp, dest)
            return digest

        dest.parent.mkdir(parents=True, exist_ok=True)
        return self._call(fetch)

    def _call(self, fn):
        from botocore.exceptions import BotoCoreError, ClientError  # type: ignore

        delay = 2.0
        for attempt in range(6):
            try:
                return fn(self.client(force=False))
            except ClientError as e:
                code = e.response.get("Error", {}).get("Code", "")
                if code in ("ExpiredToken", "ExpiredTokenException", "InvalidAccessKeyId", "AccessDenied", "TokenRefreshRequired") and attempt < 5:
                    self.client(force=True)
                    continue
                if attempt < 5 and code in ("SlowDown", "InternalError", "ServiceUnavailable", "RequestTimeout"):
                    time.sleep(delay)
                    delay *= 2
                    continue
                raise
            except (BotoCoreError, IOError, ConnectionError) as e:
                if attempt < 5:
                    log.debug("retrying after %s", e)
                    time.sleep(delay)
                    delay *= 2
                    continue
                raise


def _safe_target(base: Path, rel: str) -> Path:
    target = (base / rel).resolve()
    if base.resolve() not in target.parents and target != base.resolve():
        raise ExportError(f"refusing a file key that leaves the dataset folder: {rel!r}")
    return target


def _case_collisions(keys: Iterable[str]) -> List[Tuple[str, str]]:
    seen: Dict[str, str] = {}
    out = []
    for k in keys:
        low = k.lower()
        if low in seen and seen[low] != k:
            out.append((seen[low], k))
        seen.setdefault(low, k)
    return out


def _fs_is_case_insensitive(folder: Path) -> bool:
    folder.mkdir(parents=True, exist_ok=True)
    probe = folder / ".CaseProbe-export"
    probe.write_text("x")
    try:
        return (folder / ".caseprobe-export").exists()
    finally:
        probe.unlink()


def copy_s3(src: S3Source, target: Path, journal_path: Path, workers: int) -> Dict[str, Any]:
    """Copies all objects; resumable through the journal; repeats until the listing is stable."""
    journal: Dict[str, Dict[str, Any]] = {}
    if journal_path.exists():
        for line in journal_path.read_text().splitlines():
            with contextlib.suppress(ValueError):
                e = json.loads(line)
                journal[e["key"]] = e
    stats = {"rounds": 0, "files": 0, "bytes": 0, "downloaded_files": 0, "downloaded_bytes": 0}
    jlock = threading.Lock()
    for round_no in range(1, 6):
        objs = src.list()
        if round_no == 1:
            if not objs:
                raise ExportError(f"no files at {src.path}: the dataset is empty or was deleted")
            collisions = _case_collisions(o["key"] for o in objs)
            if collisions and _fs_is_case_insensitive(target):
                raise ExportError(
                    f"this dataset has file names that differ only by case (e.g. {collisions[0]}) and "
                    f"{target} is on a case-insensitive file system. Export to a case-sensitive volume."
                )
        todo = []
        for o in objs:
            dest = _safe_target(target, o["key"])
            j = journal.get(o["key"])
            if j and j["size"] == o["size"] and j["etag"] == o["etag"] and dest.exists() and dest.stat().st_size == o["size"]:
                continue
            todo.append((o, dest))
        if round_no == 1:
            need = sum(o["size"] for o, _ in todo)
            free = shutil.disk_usage(target).free
            if need * 1.05 > free:
                raise ExportError(f"not enough disk space: {human_bytes(need)} left to copy, {human_bytes(free)} free")
        stats["rounds"] = round_no
        stats["files"] = len(objs)
        stats["bytes"] = sum(o["size"] for o in objs)
        if not todo:
            break
        total = sum(o["size"] for o, _ in todo)
        log.info("  round %d: copying %d of %d files (%s)", round_no, len(todo), len(objs), human_bytes(total))
        done_bytes = [0]
        last = [time.time()]
        start = time.time()

        changed: List[str] = []

        def one(item):
            o, dest = item
            try:
                digest = src.download(o["key"], dest, o["size"], o["etag"])
            except SourceChanged:
                with jlock:
                    changed.append(o["key"])
                return
            with jlock:
                entry = {"key": o["key"], "size": o["size"], "etag": o["etag"], "md5": digest}
                journal[o["key"]] = entry
                with open(journal_path, "a") as jf:
                    jf.write(json.dumps(entry) + "\n")
                done_bytes[0] += o["size"]
                stats["downloaded_files"] += 1
                stats["downloaded_bytes"] += o["size"]
                if time.time() - last[0] > 10:
                    last[0] = time.time()
                    rate = done_bytes[0] / max(1e-6, time.time() - start)
                    eta = (total - done_bytes[0]) / rate if rate else 0
                    log.info("    %s of %s, %s/s, about %d min left", human_bytes(done_bytes[0]), human_bytes(total), human_bytes(rate), eta // 60)

        with cf.ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(one, item) for item in todo]
            try:
                for f in cf.as_completed(futures):
                    f.result()
            except BaseException:
                for f in futures:
                    f.cancel()
                raise
        if changed:
            log.info("  %d files changed while they were copied; listing again", len(changed))
    else:
        raise ExportError("the dataset kept changing while it was copied. Stop writing to it and run export again; it resumes.")
    # Files left over from an earlier, different state of the dataset would confuse readers.
    keys = {o["key"] for o in objs}
    for p in list(target.rglob("*")):
        if p.is_file() and str(p.relative_to(target)).replace(os.sep, "/") not in keys:
            log.info("  removing %s: it is no longer part of the dataset", p.relative_to(target))
            p.unlink()
    return stats


# --------------------------------------------------------------------------- stats and checks


def dataset_stats(ds) -> Dict[str, Any]:
    """What must be identical between the source and the copy."""
    out: Dict[str, Any] = {"version": ds.version, "rows": len(ds), "branches": {}, "tags": {}}
    out["schema"] = [[c.name, str(c.dtype)] for c in ds.schema.columns]
    out["indexes"] = {c.name: sorted(str(i) for i in ds[c.name].indexes) for c in ds.schema.columns}
    out["metadata_keys"] = sorted(ds.metadata.keys())
    hist = [v.id for v in ds.history]
    out["history"] = {"count": len(hist), "sha256": hashlib.sha256("\n".join(hist).encode()).hexdigest()}
    for name in ds.branches.names():
        b = ds.branches[name]
        entry: Dict[str, Any] = {}
        if getattr(b, "is_link", False):
            entry["link_target"] = b.link_target
        try:
            bd = b.open()
            entry.update(version=bd.version, rows=len(bd), schema=[[c.name, str(c.dtype)] for c in bd.schema.columns])
        except Exception as e:  # noqa: BLE001
            entry["error"] = f"{type(e).__name__}: {e}"
        out["branches"][name] = entry
    for name in ds.tags.names():
        t = ds.tags[name]
        entry = {"version": t.version}
        try:
            entry["rows"] = len(t.open())
        except Exception as e:  # noqa: BLE001
            entry["error"] = f"{type(e).__name__}: {e}"
        out["tags"][name] = entry
    return out


def compare_stats(src: Dict[str, Any], dst: Dict[str, Any]) -> List[str]:
    problems = []
    for key in ("version", "rows", "schema", "indexes", "metadata_keys", "history"):
        if src.get(key) != dst.get(key):
            problems.append(f"{key}: source {src.get(key)!r}, copy {dst.get(key)!r}")
    for kind in ("branches", "tags"):
        s, d = src.get(kind, {}), dst.get(kind, {})
        if set(s) != set(d):
            problems.append(f"{kind}: source {sorted(s)}, copy {sorted(d)}")
        for name in set(s) & set(d):
            for f in ("version", "rows", "schema"):
                if s[name].get(f) != d[name].get(f):
                    problems.append(f"{kind[:-1]} {name!r} {f}: source {s[name].get(f)!r}, copy {d[name].get(f)!r}")
            if d[name].get("error") and not s[name].get("error"):  # messages differ by path: compare presence
                problems.append(f"{kind[:-1]} {name!r} does not open in the copy: {d[name]['error']}")
    return problems


def sample_rows(n: int, k: int, seed: int = 7) -> List[int]:
    if n <= 0:
        return []
    picks = {0, n - 1, n // 2}
    rnd = random.Random(seed)
    while len(picks) < min(n, k):
        picks.add(rnd.randrange(n))
    return sorted(picks)


def check_readable(view, full: bool, samples: int) -> List[str]:
    """Reads values the way user code does; link columns are checked separately."""
    problems = []
    kinds = column_kinds(view)
    n = len(view)
    for name, k in kinds.items():
        if k["is_link"]:
            continue
        for i in sample_rows(n, samples):
            try:
                view[name][i]
            except Exception as e:  # noqa: BLE001
                problems.append(f"column {name!r} row {i}: {type(e).__name__}: {e}")
                break
    if full and n:
        # The training-loop path. It ends quietly when a read fails, so count the rows.
        # Link columns are checked by the link audit.
        nv, names = non_link_view(view)
        if nv is not None:
            seen = 0
            for batch in prefetcher(nv, raw_read_columns(nv), batch_size=512):
                seen += len(batch[names[0]])
            if seen != n:
                problems.append(f"reading all rows in batches returned {seen} of {n} rows")
    return problems


def verify_v4_copy(path: Path, source: Optional[Dict[str, Any]], full: bool, samples: int) -> Dict[str, Any]:
    deeplake = dl()
    with Backend.offline():
        ds = deeplake.open_read_only(str(path))
        stats = dataset_stats(ds)
        problems = compare_stats(source, stats) if source else []
        for name in ds.branches.names():
            b = ds.branches[name]
            if getattr(b, "is_link", False):
                continue
            for p in check_readable(b.open(), full, samples):
                problems.append(f"branch {name!r}: {p}")
    return {"stats": stats, "problems": problems, "checked_at": utc_now(), "full": full}


# --------------------------------------------------------------------------- link columns


def _to_str(v: Any) -> Optional[str]:
    if v is None:
        return None
    if isinstance(v, (bytes, bytearray)):
        v = bytes(v).decode("utf-8")
    if not isinstance(v, str):
        raise ExportError(f"a link value is a {type(v).__name__}, not text")
    return v or None


def link_urls(view, column: str) -> List[Optional[str]]:
    """The stored URL of every row, without fetching anything. Rows match view's rows."""
    n = len(view)
    try:
        source, raw = view.query("SELECT " + quote_column(column)), [column]
    except Exception:  # noqa: BLE001  (a name a query cannot quote): read all columns, links raw
        source, raw = view, raw_read_columns(view)
    out: List[Optional[str]] = []
    for batch in prefetcher(source, raw, batch_size=10000):
        vals = batch[column]
        if not isinstance(vals, list):
            raise ExportError(f"cannot list the links of column {column!r}: the SDK returned {type(vals).__name__}")
        out.extend(_to_str(v) for v in vals)
    if len(out) != n:
        raise ExportError(f"listed {len(out)} links of column {column!r}, expected {n}")
    return out


def link_group(url: Optional[str]) -> str:
    if not url:
        return "null"
    p = urllib.parse.urlparse(url)
    scheme = {"gs": "gcs", "gcp": "gcs", "az": "azure", "https": "http"}.get(p.scheme, p.scheme)
    if scheme in ("s3", "gcs", "azure", "http"):
        return f"{scheme}://{p.netloc}"
    if scheme in ("al", "hub"):
        return f"activeloop://{p.netloc}"
    if scheme == "file" or url.startswith("/") or re.match(r"^[A-Za-z]:[\\/]", url):
        return "local-file"
    return "relative-path"


def _short_error(e: Exception) -> str:
    text = f"{type(e).__name__}: {e}"
    return text.strip()[:240]


def probe_links(view, column: str, rows: List[int]) -> List[Dict[str, Any]]:
    """Reads the linked files of some rows; get_linked_bytes returns them unchanged."""
    out = []
    for i in rows:
        try:
            data = view[column].get_linked_bytes(i)
            if data is None:
                out.append({"row": i, "ok": False, "error": "no data returned"})
            else:
                out.append({"row": i, "ok": True, "bytes": len(data)})
        except Exception as e:  # noqa: BLE001
            out.append({"row": i, "ok": False, "error": _short_error(e)})
    return out


LOCAL_GROUPS = ("local-file", "relative-path")
_MISSING = re.compile(r"NoSuchKey|status=404|\b404\b|Not ?Found|does not exist|BlobNotFound|No such file", re.I)


def _is_missing(error: str) -> bool:
    """The storage answered that the file does not exist (as opposed to access or network errors)."""
    return bool(_MISSING.search(error)) and "NoSuchBucket" not in error


def audit_links(view, column: str, probes: int, known: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Groups the links of a column by bucket or host and reads some of each group (probes=0:
    every row) in the current backend mode. Groups in `known` (already probed for another
    branch or tag) are not probed again: access depends on the bucket or host."""
    urls = link_urls(view, column)
    groups: Dict[str, List[int]] = {}
    for i, u in enumerate(urls):
        groups.setdefault(link_group(u), []).append(i)
    report: Dict[str, Any] = {"rows": len(urls), "groups": {}}
    for g, rows in sorted(groups.items()):
        entry: Dict[str, Any] = {"rows": len(rows), "distinct_urls": len({urls[r] for r in rows}), "examples": [urls[r] for r in rows[:3]]}
        if g == "null":
            entry["verdict"] = "empty"
        elif known and g in known:
            prev = known[g]
            entry.update({k: prev[k] for k in ("verdict", "probe", "platform_probe") if k in prev})
            entry["probed_with"] = prev.get("probed_with", "")
            avg = prev.get("avg_bytes")
            if avg is not None:
                entry["avg_bytes"] = avg
                entry["estimated_bytes"] = int(avg * entry["distinct_urls"])
        else:
            picks = rows if probes <= 0 else [rows[j] for j in sample_rows(len(rows), probes)]
            probe = probe_links(view, column, picks)
            failed = [p for p in probe if not p["ok"]]
            entry["probe"] = {"read": len(probe), "failed": len(failed), "failures": failed[:20],
                              "avg_bytes": int(sum(p["bytes"] for p in probe if p["ok"]) / max(1, len(probe) - len(failed)))}
            if not failed:
                entry["verdict"] = "ok_without_platform"
            elif g in LOCAL_GROUPS:
                entry["verdict"] = "local_paths"
            else:
                entry["verdict"] = "unreadable_offline"
        report["groups"][g] = entry
    return report


_EXT = re.compile(r"\.(png|jpe?g|bmp|gif|tiff?|webp|dcm|nii(?:\.gz)?|npy|mp4|avi|mov|wav|mp3|flac|json|txt|pdf|las|ply)$", re.I)


def _ext_for(url: str, data: bytes) -> str:
    m = _EXT.search(urllib.parse.urlparse(url).path)
    if m:
        return "." + m.group(1).lower()
    sniff = [
        (b"\x89PNG", ".png"),
        (b"\xff\xd8\xff", ".jpg"),
        (b"GIF8", ".gif"),
        (b"II*\x00", ".tif"),
        (b"MM\x00*", ".tif"),
        (b"BM", ".bmp"),
        (b"\x1f\x8b", ".gz"),
    ]
    for magic, ext in sniff:
        if data.startswith(magic):
            return ext
    if data[128:132] == b"DICM":
        return ".dcm"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp"
    return ""


class FileStore:
    """Downloaded linked files, named by content (identical files are stored once)."""

    def __init__(self, root: Path):
        self.root = root
        self.index_path = root / "index.jsonl"
        self.url_to_path: Dict[str, str] = {}
        if self.index_path.exists():
            for line in self.index_path.read_text().splitlines():
                with contextlib.suppress(ValueError):
                    e = json.loads(line)
                    if Path(e["path"]).exists():
                        self.url_to_path[e["url"]] = e["path"]
        self._lock = threading.Lock()

    def put(self, url: str, data: bytes) -> str:
        digest = hashlib.sha256(data).hexdigest()
        path = self.root / digest[:2] / (digest + _ext_for(url, data))
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_name(path.name + ".part")
            tmp.write_bytes(data)
            os.replace(tmp, path)
        with self._lock:
            self.url_to_path[url] = str(path.resolve())
            with open(self.index_path, "a") as f:
                f.write(json.dumps({"url": url, "path": str(path.resolve()), "sha256": digest, "bytes": len(data)}) + "\n")
        return str(path.resolve())


def download_links(views: List[Tuple[Any, bool]], column: str, rows: List[int], urls: List[Optional[str]], store: FileStore) -> Dict[int, str]:
    """Saves the linked file of each row (each URL once). views: (view, needs_platform) pairs,
    tried in order. Returns {row: error} for the rows whose file could not be read anywhere."""
    first_row_of: Dict[str, int] = {}
    for i in rows:
        u = urls[i]
        if u and u not in store.url_to_path and u not in first_row_of:
            first_row_of[u] = i
    todo = sorted(first_row_of.values())
    failures: Dict[int, str] = {}
    done = 0
    for attempt in (1, 2):
        pending: List[int] = todo
        failures = {}
        for view, online in views:
            if not pending:
                break
            still: List[int] = []
            with (contextlib.nullcontext() if online else Backend.offline()):
                for start in range(0, len(pending), 32):
                    chunk = pending[start : start + 32]
                    try:
                        datas = view[column].get_linked_bytes(chunk)
                        if not isinstance(datas, list) or len(datas) != len(chunk):
                            raise ExportError("unexpected batch result")
                        pairs = list(zip(chunk, datas))
                    except Exception:  # noqa: BLE001  one bad link fails the batch: go row by row
                        pairs = []
                        for i in chunk:
                            try:
                                pairs.append((i, view[column].get_linked_bytes(i)))
                            except Exception as e:  # noqa: BLE001
                                failures[i] = _short_error(e)
                                still.append(i)
                    for i, data in pairs:
                        if data is None:
                            failures[i] = "no data returned"
                            still.append(i)
                            continue
                        store.put(urls[i], bytes(data))
                        failures.pop(i, None)
                        done += 1
                        if done % 1000 == 0:
                            log.info("    %s: %d of %d files saved", column, done, len(todo))
            pending = still
        todo = pending
        if not todo:
            break
        if attempt == 1:
            log.info("    retrying %d files that failed", len(todo))
            time.sleep(5)
    # Rows sharing a URL share its outcome.
    by_url = {urls[i]: e for i, e in failures.items() if i in set(todo)}
    return {i: by_url[urls[i]] for i in rows if urls[i] in by_url}


def build_standalone(source_view, out_path: Path, link_map: Dict[str, Dict[Optional[str], Optional[str]]], note: str) -> Dict[str, Any]:
    """A new dataset with the rows of source_view in which each link URL u of column c is
    replaced by link_map[c][u] (other links are kept). Link columns are read with link_urls and
    the rest in batches; rows are appended, never updated in place, because deeplake < 4.7
    misreads link columns whose rows were updated."""
    deeplake = dl()
    if out_path.exists():
        shutil.rmtree(out_path)
    n = len(source_view)
    cols = [c for c in source_view.schema.columns]
    link_cols = [c.name for c in cols if c.dtype.is_link]
    links = {c: [link_map.get(c, {}).get(u, u) for u in link_urls(source_view, c)] for c in link_cols}
    out = deeplake.create(str(out_path))
    for c in cols:
        out.add_column(c.name, c.dtype)
    for k in source_view.metadata.keys():
        out.metadata[k] = source_view.metadata[k]
    for c in cols:
        for k in source_view[c.name].metadata.keys():
            out[c.name].metadata[k] = source_view[c.name].metadata[k]
    out.metadata["deeplake_export"] = note
    out.commit("standalone export: schema")
    nv, names = non_link_view(source_view)
    written = 0
    if nv is None:
        for start in range(0, n, 1000):
            out.append({c: links[c][start : start + 1000] for c in link_cols})
            written += min(1000, n - start)
    else:
        for batch in prefetcher(nv, raw_read_columns(nv), batch_size=256):
            rows = len(batch[names[0]])
            data = {k: batch[k] for k in names}
            for c in link_cols:
                data[c] = links[c][written : written + rows]
            out.append(data)
            written += rows
            if written % 100_000 < rows:
                out.commit(f"standalone export: {written} rows")
    if written != n:
        raise ExportError(f"wrote {written} of {n} rows to {out_path}")
    out.commit("standalone export: done")
    return {"rows": written, "path": str(out_path)}


# --------------------------------------------------------------------------- export steps


def find_sources(api: Api, args) -> List[Tuple[str, str]]:
    sources: List[Tuple[str, str]] = []
    for url in args.dataset or []:
        sources.append(parse_al_url(url))
    orgs = list(args.org or [])
    if getattr(args, "all_orgs", False):
        for o in api.my_orgs():
            oid = o.get("_id") or o.get("id") or o.get("name")
            if oid and oid not in orgs:
                orgs.append(oid)
    for org in orgs:
        items = api.datasets(org)
        log.info("%s: %d datasets", org, len(items))
        for it in items:
            sources.append((org, it.get("name") or str(it.get("_id", "")).split("/")[-1]))
    seen, unique = set(), []
    for s in sources:
        if s not in seen:
            seen.add(s)
            unique.append(s)
    if not unique:
        raise ExportError("nothing to export: give --dataset al://org/name, --org ORG or --all-orgs")
    return unique


def describe_source(api: Api, org: str, name: str) -> Dict[str, Any]:
    resp = api.dataset_creds(org, name)
    repo_type = resp.get("repository_type") or ""
    path = resp.get("path") or ""
    where = "hosted" if repo_type in HOSTED_REPO_TYPES else "own_bucket" if repo_type in OWN_BUCKET_REPO_TYPES else repo_type or "unknown"
    return {"al_url": f"al://{org}/{name}", "path": path, "repository_type": repo_type, "storage": where, "scheme": parse_bucket_url(path)[0] if "://" in path else "local"}


def export_one(api: Api, backend: Backend, org: str, name: str, args) -> Dict[str, Any]:
    deeplake = dl()
    dest_root = Path(args.dest).expanduser().resolve()
    org_dir = dest_root / safe_name(org)
    final = org_dir / safe_name(name)
    work = org_dir / (safe_name(name) + ".partial")
    meta_dir = org_dir / (safe_name(name) + ".export")
    manifest_path = meta_dir / "manifest.json"
    manifest = read_json(manifest_path, {}) or {}
    previous_status = manifest.get("status")
    manifest.update({"tool_version": TOOL_VERSION, "source": f"al://{org}/{name}", "started_at": utc_now()})
    manifest["warnings"] = []

    def warn(msg: str) -> None:
        log.warning("  ! %s", msg)
        if msg not in manifest["warnings"]:
            manifest["warnings"].append(msg)

    def save(status: Optional[str] = None) -> Dict[str, Any]:
        if status:
            manifest["status"] = status
        manifest["finished_at"] = utc_now()
        write_json(manifest_path, manifest)
        write_how_to_open(meta_dir / "HOW_TO_OPEN.md", final, manifest)
        return manifest

    log.info("== al://%s/%s", org, name)
    if not hasattr(args, "exporting"):
        args.exporting = set()
    args.exporting.add((org, name))
    info = describe_source(api, org, name)
    manifest["storage"] = info
    log.info("  stored at %s (%s)", info["path"] or "?", info["repository_type"] or "unknown")
    if info["storage"] == "own_bucket" and not args.copy_own_bucket:
        manifest["result"] = check_direct(info["path"], args)
        if not manifest["result"].get("ok"):
            warn(f"it does not open from {info['path']} without the platform yet: {manifest['result'].get('error') or manifest['result'].get('problems')}")
        return save("own_bucket_ok" if manifest["result"].get("ok") else "own_bucket_needs_attention")
    if info["scheme"] == "local" or not info["path"]:
        warn("the platform has no cloud copy of this dataset (it was registered from a local path); nothing to export")
        return save("skipped")

    if final.exists() and not args.force:
        if previous_status == "complete":
            log.info("  already exported to %s (--force exports it again)", final)
            return manifest
        if not manifest.get("copy_verified"):
            raise ExportError(f"{final} exists but this tool did not verify it ({previous_status}). Move it away or pass --force.")
        # The copy is verified; only the link checks are repeated.
        log.info("  already copied and verified; checking its link columns again")
        manifest["warnings"] = list(manifest.get("copy_warnings", []))
        manifest.pop("error", None)
        if manifest.get("format") == "v4":
            manifest["links"] = audit_dataset_links(backend, org, name, final, meta_dir, args, warn, manifest.get("updated_link_columns", []))
            return save("complete" if not manifest["links"].get("blocking") else "complete_with_link_problems")
        verify_v3(backend, org, name, final, meta_dir, manifest, args, warn)
        return save("complete" if not manifest.get("v3_link_problems") else "complete_with_link_problems")
    manifest["copy_verified"] = False
    if final.exists():
        shutil.rmtree(final)
    for extra in list(final.parent.glob(final.name + ".standalone*")) + [final.parent / (final.name + ".linked_files")]:
        if extra.exists():
            shutil.rmtree(extra)  # saved files may be outdated: they are saved again
    meta_dir.mkdir(parents=True, exist_ok=True)

    # 1. What the source looks like now, read through the platform.
    src_stats, fmt = None, None
    with backend.online():
        try:
            src_stats = dataset_stats(deeplake.open_read_only(f"al://{org}/{name}", token=str(backend.token)))
            fmt = "v4"
        except Exception as e:  # noqa: BLE001
            if "LogNotexists" in type(e).__name__ or "does not exist" in str(e):
                fmt = "v3"
            else:
                raise ExportError(f"cannot open al://{org}/{name} on the platform: {_short_error(e)}")
    manifest["source_stats"] = src_stats

    # 2. Copy the files into NAME.partial; it becomes NAME only once it is verified.
    engine = args.engine
    if engine == "auto":
        engine = "s3" if info["scheme"] == "s3" else "deeplake"
    log.info("  copying (%s) into %s", engine, work)
    t0 = time.time()
    if engine == "s3":
        try:
            src = S3Source(lambda: api.dataset_creds(org, name), args.workers)
            work.mkdir(parents=True, exist_ok=True)
            manifest["copy"] = copy_s3(src, work, meta_dir / "copied_files.jsonl", args.workers)
        except ExportError:
            raise
        except Exception as e:  # noqa: BLE001  e.g. credentials that may read but not list
            if args.engine == "s3":
                raise ExportError(f"the S3 copy failed: {_short_error(e)}")
            warn(f"the resumable S3 copy failed ({_short_error(e)}); copying with deeplake.copy instead")
            engine = "deeplake"
    if engine != "s3":
        if work.exists():
            shutil.rmtree(work)
        with backend.online():
            deeplake.copy(f"al://{org}/{name}", str(work), token=str(backend.token))
        files = [p for p in work.rglob("*") if p.is_file()]
        manifest["copy"] = {"files": len(files), "bytes": sum(p.stat().st_size for p in files), "engine": "deeplake.copy"}
    manifest["copy"]["seconds"] = round(time.time() - t0, 1)
    log.info("  copied: %d files, %s", manifest["copy"]["files"], human_bytes(manifest["copy"]["bytes"]))
    fmt = dataset_format(work)
    manifest["format"] = fmt

    # 3. Make it independent of the platform and verify it with the platform switched off.
    if fmt == "v4":
        def export_target(url: str) -> Optional[Path]:
            torg, tname = parse_al_url(url)
            if (torg, tname) in args.exporting:
                return None
            log.info("  it links to %s: exporting that first", url)
            m = export_one(api, backend, torg, tname, args)
            log.info("== back to al://%s/%s", org, name)
            tfinal = dest_root / safe_name(torg) / safe_name(tname)
            return tfinal if m.get("status", "").startswith("complete") and tfinal.exists() else None

        ok = prepare_and_verify_v4(backend, org, name, work, meta_dir, src_stats, manifest, args, warn, export_target)
    elif fmt == "v3":
        ok = verify_v3(backend, org, name, work, meta_dir, manifest, args, warn)
    else:
        warn("the copied files are not a Deep Lake dataset this tool recognises; they were copied but not checked")
        ok = False
    if not ok:
        return save("verification_failed")
    os.replace(work, final)
    log.info("  verified; the dataset is at %s", final)
    manifest["copy_verified"] = True
    manifest["copy_warnings"] = list(manifest["warnings"])

    # 4. Link columns.
    if fmt == "v4":
        manifest["links"] = audit_dataset_links(backend, org, name, final, meta_dir, args, warn, manifest.get("updated_link_columns", []))
        return save("complete" if not manifest["links"].get("blocking") else "complete_with_link_problems")
    return save("complete" if not manifest.get("v3_link_problems") else "complete_with_link_problems")


def prepare_and_verify_v4(backend, org, name, work: Path, meta_dir: Path, src_stats, manifest, args, warn,
                          export_target: Callable[[str], Optional[Path]]) -> bool:
    deeplake = dl()
    info = scan_v4_log(work)
    releases = sorted(info["releases"], key=version_tuple)
    manifest["written_by_sdk"] = releases
    if releases and version_tuple(releases[-1]) >= (4, 7):
        warn(f"last written by deeplake {releases[-1]}: open it with deeplake >= {releases[-1]}. Older 4.x releases refuse it or, worse, open it as an EMPTY dataset without an error.")
    for f in info["unreadable_files"]:
        warn(f"log file {f['file']} could not be read by this tool ({f['error']}); the SDK check below still applies")
    manifest["link_credentials_keys"] = sorted({c["key"] for c in info["creds_keys"] if c["key"]})
    manifest["updated_link_columns"] = updated_link_column_names(info)

    backup = meta_dir / "original_log_files"
    if backup.exists():
        shutil.rmtree(backup)
    manifest["detached"] = []
    if info["creds_keys"] and not args.keep_creds_key:
        manifest["detached"] = detach_creds_keys(work, backup)
        if manifest["detached"]:
            log.info("  removed the platform credentials key from %d log file(s); originals in %s", len(manifest["detached"]), backup)

    targets = [d for d in info["dataset_links"] if str(d.get("target", "")).startswith(("al://", "hub://"))]
    manifest["dataset_links"] = targets
    mapping = {}
    for t in targets:
        local_target = export_target(t["target"])
        if local_target:
            mapping[t["target"]] = str(local_target)
        else:
            warn(f"branch {t['name']!r} is a link to {t['target']}, which goes away with the platform, and it could not be exported. "
                 f"Export it, then run: python deeplake_export.py relink-dataset <this export> {t['target']} <its export>")
    if mapping:
        changed = rewrite_dataset_link_targets(work, mapping, backup)
        manifest["relinked"] = changed
        for c in changed:
            for h in c["changes"]:
                log.info("  the linked branch now points at the export of %s: %s", h["from"], h["to"])
        if len(changed) == 0:
            warn("the dataset links are in compressed log files this tool cannot rewrite; see README, 'Linked datasets'")

    log.info("  verifying the copy with the platform switched off")
    try:
        v = verify_v4_copy(work, src_stats, args.full_verify, args.samples)
        if v["problems"]:
            # The dataset may have changed since it was described: describe it again.
            with backend.online():
                again = dataset_stats(deeplake.open_read_only(f"al://{org}/{name}", token=str(backend.token)))
            if again != src_stats:
                manifest["source_stats"] = again
                v = verify_v4_copy(work, again, args.full_verify, args.samples)
    except Exception as e:  # noqa: BLE001
        if manifest["detached"]:
            restore_backups(work, backup)
        warn(f"the copy does not open without the platform: {_short_error(e)}")
        return False
    manifest["verification"] = v
    for p in v["problems"][:20]:
        warn(f"verification: {p}")
    if v["problems"]:
        warn("run the same export command again: it copies what changed and checks again")
    return not v["problems"]


def standalone_path(final: Path, kind: str, pname: str) -> Path:
    if kind == "branch" and pname == "main":
        return final.parent / (final.name + ".standalone")
    return final.parent / f"{final.name}.standalone.{kind}-{safe_name(pname)}"


def audit_dataset_links(backend, org, name, final: Path, meta_dir: Path, args, warn, updated_link_columns: List[str]) -> Dict[str, Any]:
    """Lists and test-reads the links of every branch and tag. Where links can be read only
    through the platform, saves their files; where they are misread by the SDK, rebuilds them.
    Both give a standalone copy of that branch or tag."""
    deeplake = dl()
    result: Dict[str, Any] = {"columns": {}, "blocking": [], "standalone": {}, "rows_by_verdict": {}}

    def open_point(ds, kind, pname):
        return ds.branches[pname].open() if kind == "branch" else ds.tags[pname].open()

    with Backend.offline():
        local = deeplake.open_read_only(str(final))
        points = [("branch", b) for b in local.branches.names() if not getattr(local.branches[b], "is_link", False)]
        points.sort(key=lambda p: (p[1] != "main", p[1]))
        points += [("tag", t) for t in sorted(local.tags.names())]
        has_links = {p: [c.name for c in open_point(local, *p).schema.columns if c.dtype.is_link] for p in points}
    if not any(has_links.values()):
        return result
    for col in updated_link_columns:
        warn(f"link column {col!r} was written by deeplake < 4.7 and has rows updated in place. Every deeplake 4.x "
             "release then returns the old links in slices and queries, and ds.batches()/pytorch() return no rows. "
             "Standalone copies without this problem are built next to the export.")
    online = None
    if args.platform_probes:
        with backend.online():
            try:
                online = deeplake.open_read_only(f"al://{org}/{name}", token=str(backend.token))
            except Exception as e:  # noqa: BLE001
                warn(f"cannot open the dataset on the platform to compare links: {_short_error(e)}")

    def online_point(kind, pname, lview):
        if online is None:
            return None
        with backend.online():
            try:
                oview = open_point(online, kind, pname)
            except Exception as e:  # noqa: BLE001
                log.debug("cannot open %s %s on the platform: %s", kind, pname, e)
                return None
            if oview.version != lview.version:
                warn(f"{kind} {pname!r} changed on the platform after the copy; run export again with --force")
                return None
            return oview

    to_save: Dict[Tuple[str, str], Dict[str, Dict[str, Any]]] = {}  # point -> column -> group -> entry
    probed: Dict[str, Dict[str, Dict[str, Any]]] = {}  # column -> group -> entry of its first probe
    for kind, pname in points:
        cols = has_links[(kind, pname)]
        if not cols:
            continue
        with Backend.offline():
            lview = open_point(local, kind, pname)
        oview = None
        for col in cols:
            log.info("  links: %s %s, column %s", kind, pname, col)
            known = probed.setdefault(col, {})
            with Backend.offline():
                rep = audit_links(lview, col, args.probes, known)
            for g, entry in rep["groups"].items():
                if g in known or entry["verdict"] == "empty":
                    continue
                entry["probed_with"] = f"{kind} {pname}"
                known[g] = entry
                if entry["verdict"] != "unreadable_offline":
                    continue
                if oview is None:
                    oview = online_point(kind, pname, lview)
                if oview is None:
                    continue
                rows = [p["row"] for p in entry["probe"]["failures"]]
                with backend.online():
                    plat = probe_links(oview, col, rows)
                entry["platform_probe"] = plat
                ok = [p for p in plat if p["ok"]]
                entry["verdict"] = "needs_platform" if len(ok) == len(plat) else "partly_broken" if ok else "broken"
                if ok:
                    entry["avg_bytes"] = sum(p["bytes"] for p in ok) / len(ok)
                    entry["estimated_bytes"] = int(entry["avg_bytes"] * entry["distinct_urls"])
            result["columns"].setdefault(col, {})[f"{kind}:{pname}"] = rep
            for g, entry in rep["groups"].items():
                v = entry["verdict"]
                result["rows_by_verdict"][v] = result["rows_by_verdict"].get(v, 0) + entry["rows"]
                where = f"column {col!r} of {kind} {pname!r}"
                if v in ("needs_platform", "partly_broken"):
                    to_save.setdefault((kind, pname), {}).setdefault(col, {})[g] = entry
                if v == "needs_platform":
                    warn(f"{entry['rows']} links in {where} point at {g}, which your credentials cannot read but the platform can.")
                elif v == "partly_broken":
                    warn(f"{entry['rows']} links in {where} point at {g}: some can be read only through the platform, some not at all.")
                elif v == "broken":
                    warn(f"{entry['rows']} links in {where} point at {g}, which cannot be read even through the platform: they were already broken. Failures are in links.json.")
                elif v == "local_paths":
                    warn(f"{entry['rows']} links in {where} are file paths ({entry['examples'][0]}) on the machine that wrote them; they work only where those files are.")
                elif v == "unreadable_offline":
                    warn(f"{entry['rows']} links in {where} point at {g}, which your credentials cannot read. Configure read access to it, then run: python deeplake_export.py verify {final}")
                    result["blocking"].append(f"{kind} {pname!r}: links in {col!r} to {g} cannot be read with your credentials")
    write_json(meta_dir / "links.json", result["columns"])

    # What to rebuild: branches and tags with links only the platform can read (their files are saved
    # and the links point at them), or with link columns that every 4.x release misreads.
    rebuild = {p: [c for c in has_links[p] if c in updated_link_columns] for p in points}
    targets = [p for p in points if p in to_save or rebuild[p]]
    if args.main_only:
        for p in targets:
            if p != ("branch", "main"):
                result["blocking"].append(f"{p[0]} {p[1]!r} needs a standalone copy too; run export again without --main-only")
        targets = [p for p in targets if p == ("branch", "main")]
    if not targets:
        return result

    # Size of the files to save: per bucket or host, the largest set any branch or tag links to.
    largest: Dict[Tuple[str, str], Tuple[int, float]] = {}
    for p in targets:
        for col, groups in to_save.get(p, {}).items():
            for g, entry in groups.items():
                avg = entry.get("avg_bytes") or (probed.get(col, {}).get(g) or {}).get("avg_bytes") or 0
                n, _ = largest.get((col, g), (0, 0.0))
                largest[(col, g)] = (max(n, entry["distinct_urls"]), avg)
    estimate = int(sum(n * avg for n, avg in largest.values()))
    if any(p in to_save for p in targets):
        groups_txt = ", ".join(sorted({g for _, g in largest}))
        advice = (f"If {groups_txt} is your own storage, giving this machine read access to it is enough (for S3: AWS_PROFILE "
                  f"or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY); then run: python deeplake_export.py verify {final}. "
                  "Otherwise the linked files must be saved before the shutdown")
        if args.materialize_links == "none":
            result["blocking"].append(f"links that only the platform can read were not saved (--materialize-links none). {advice}: run export again without --materialize-links none.")
            to_save = {}
        elif estimate > args.max_link_download_gb * (1 << 30):
            result["blocking"].append(
                f"saving the linked files that only the platform can read needs about {human_bytes(estimate)}, more than "
                f"--max-link-download-gb {args.max_link_download_gb:g}. {advice}: run export again with --max-link-download-gb {int(estimate / (1 << 30)) + 10}.")
            warn(result["blocking"][-1])
            to_save = {}
        else:
            log.info("  saving linked files that only the platform can read: about %s", human_bytes(estimate))

    files_dir = final.parent / (final.name + ".linked_files")
    store = FileStore(files_dir)
    for kind, pname in targets:
        cols = to_save.get((kind, pname), {})
        if not cols and not rebuild[(kind, pname)]:
            continue
        label = f"{kind} {pname!r}"
        with Backend.offline():
            lview = open_point(local, kind, pname)
        oview = online_point(kind, pname, lview) if cols else None
        link_map: Dict[str, Dict[Optional[str], Optional[str]]] = {}
        for col, groups in cols.items():
            with Backend.offline():
                urls = link_urls(lview, col)
            rows = [i for i, u in enumerate(urls) if u and link_group(u) in groups]
            log.info("  saving the linked files of %d rows of column %s (%s) into %s", len(rows), col, label, files_dir)
            # These groups failed with your credentials in the audit: read them through the platform.
            views: List[Tuple[Any, bool]] = [(oview, True)] if oview is not None else [(lview, False)]
            with (backend.online() if oview is not None else contextlib.nullcontext()):
                failed = download_links(views, col, rows, urls, store)
            link_map[col] = {u: store.url_to_path[u] for u in {urls[i] for i in rows} if u in store.url_to_path}
            # A link whose file could not be saved becomes empty in the standalone copy: ds.batches()
            # then returns None for it, instead of silently dropping the whole batch around it.
            for i in failed:
                link_map[col][urls[i]] = None
            if failed:
                path = meta_dir / f"links_not_saved_{kind}-{safe_name(pname)}_{safe_name(col)}.jsonl"
                with open(path, "w") as f:
                    for row, err in sorted(failed.items()):
                        f.write(json.dumps({"row": row, "url": urls[row], "missing": _is_missing(err), "error": err}) + "\n")
                missing = sum(1 for err in failed.values() if _is_missing(err))
                if missing:
                    warn(f"{label} column {col!r}: {missing} linked files do not exist (the storage answered 'not found'). Their links "
                         f"are empty in the standalone copy; the URLs are listed in {path.name}, and the original copy keeps them")
                if len(failed) > missing:
                    result["blocking"].append(f"{label} column {col!r}: {len(failed) - missing} linked files could not be read, even "
                                              f"through the platform; their links are empty in the standalone copy (URLs in {path.name}). "
                                              "Run export again to retry them.")
                    warn(result["blocking"][-1])
        out_path = standalone_path(final, kind, pname)
        log.info("  building %s%s", out_path, " (links point at the saved files)" if any(any(m.values()) for m in link_map.values()) else "")
        with Backend.offline():
            built = build_standalone(lview, out_path, link_map, f"built from al://{org}/{name} {kind} {pname} version {lview.version} on {utc_now()}")
            built["problems"] = verify_standalone(out_path, lview, link_map, args.samples)
        built.update(kind=kind, name=pname, saved_links=sum(1 for m in link_map.values() for v in m.values() if v),
                     emptied_links=sum(1 for m in link_map.values() for v in m.values() if v is None), rebuilt_columns=rebuild[(kind, pname)])
        result["standalone"][f"{kind}:{pname}"] = built
        for p in built["problems"]:
            result["blocking"].append(f"standalone {out_path.name}: {p}")
            warn(result["blocking"][-1])
    return result


def verify_standalone(path: Path, source_view, link_map, samples: int) -> List[str]:
    """Opens the standalone copy with the platform off and compares it with the source."""
    deeplake = dl()
    problems = []
    ds = deeplake.open_read_only(str(path))
    n = len(source_view)
    if len(ds) != n:
        return [f"{len(ds)} rows, the source has {n}"]
    src_schema = [[c.name, str(c.dtype)] for c in source_view.schema.columns]
    if [[c.name, str(c.dtype)] for c in ds.schema.columns] != src_schema:
        problems.append("its schema differs from the source")
    for c in source_view.schema.columns:
        before = sorted(str(i) for i in source_view[c.name].indexes)
        after = sorted(str(i) for i in ds[c.name].indexes)
        if before != after:
            problems.append(f"column {c.name!r} has indexes {after}, the source has {before}")
    rows = sample_rows(n, samples)
    for c in source_view.schema.columns:
        if c.dtype.is_link:
            mapping = link_map.get(c.name, {})
            src_urls, new_urls = link_urls(source_view, c.name), link_urls(ds, c.name)
            for i in range(n):
                expected = mapping.get(src_urls[i], src_urls[i])
                if new_urls[i] != expected:
                    problems.append(f"column {c.name!r} row {i}: link {new_urls[i]!r}, expected {expected!r}")
                    break
            saved = {v for v in mapping.values() if v}
            for i in rows:
                if new_urls[i] and new_urls[i] in saved:
                    try:
                        data = ds[c.name].get_linked_bytes(i)
                        digest = hashlib.sha256(bytes(data)).hexdigest()
                        if digest not in Path(new_urls[i]).name:
                            problems.append(f"column {c.name!r} row {i}: the saved file does not match its content hash")
                    except Exception as e:  # noqa: BLE001
                        problems.append(f"column {c.name!r} row {i}: {_short_error(e)}")
            continue
        raw = c.name in raw_read_columns(source_view)
        for i in rows:
            try:
                a = source_view[c.name].get_bytes(i) if raw else source_view[c.name][i]
                b = ds[c.name].get_bytes(i) if raw else ds[c.name][i]
                if not _same(a, b):
                    problems.append(f"column {c.name!r} row {i}: value differs from the source")
                    break
            except Exception as e:  # noqa: BLE001
                problems.append(f"column {c.name!r} row {i}: {_short_error(e)}")
                break
    return problems


def _same(a: Any, b: Any) -> bool:
    import numpy as np  # a deeplake dependency

    try:
        if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
            return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
        if isinstance(a, dict) and isinstance(b, dict):
            return a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
        if isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
            x, y = np.asarray(a), np.asarray(b)
            return x.shape == y.shape and bool(np.array_equal(x, y, equal_nan=x.dtype.kind == "f" and y.dtype.kind == "f"))
        return bool(a == b)
    except Exception:  # noqa: BLE001
        return False


def verify_v3(backend, org, name, work: Path, meta_dir: Path, manifest, args, warn) -> bool:
    """v3 datasets (written by deeplake < 4) stay in v3 format, which keeps every version and
    branch. deeplake 4 reads them only through deeplake.query; full access needs deeplake 3.x."""
    deeplake = dl()
    creds = read_json(work / "linked_creds.json", None)
    if creds:
        manifest["link_credentials_keys"] = creds.get("creds_keys", [])
        managed = creds.get("managed_creds_keys", [])
        if managed:
            warn(
                f"link credentials {managed} were managed by the platform. After deeplake.load(...) with deeplake 3.x, "
                "call ds.populate_creds('<key>', from_environment=True) (or pass a credentials dict) for each key."
            )
    vc = read_json(work / "version_control_info.json", {}) or {}
    manifest["branches"] = sorted((vc.get("branches") or {}).keys())
    with backend.online():
        src = deeplake.query(f'SELECT * FROM "al://{org}/{name}"', token=str(backend.token))
        src_rows, src_cols = len(src), [c.name for c in src.schema.columns]
    with Backend.offline():
        q = deeplake.query(f'SELECT * FROM "{work}"')
        rows, cols = len(q), [c.name for c in q.schema.columns]
        problems = []
        if (rows, cols) != (src_rows, src_cols):
            problems.append(f"latest version: source {src_rows} rows {src_cols}, copy {rows} rows {cols}")
        problems += check_readable(q, args.full_verify, args.samples)
        link_cols = [c.name for c in q.schema.columns if c.dtype.is_link]
        report: Dict[str, Any] = {}
        for col in link_cols:
            li = q[col]._links_info()
            by_group: Dict[str, List[str]] = {}
            for u in li.get("data", []):
                by_group.setdefault(link_group(u), []).append(u)
            report[col] = {"creds_key": li.get("key"), "groups": {g: probe_v3_group(g, us, args.probes) for g, us in sorted(by_group.items())}}
    manifest["verification"] = {"rows": rows, "columns": cols, "problems": problems, "checked_at": utc_now(),
                                "scope": "latest version of the default branch (deeplake 4 reads v3 only through deeplake.query)"}
    manifest["v3_link_problems"] = []
    if report:
        manifest["v3_links"] = report
        write_json(meta_dir / "links.json", report)
        for col, r in report.items():
            for g, e in r["groups"].items():
                if e["verdict"] not in ("ok_without_platform", "empty", "local_paths"):
                    manifest["v3_link_problems"].append(
                        f"v3 column {col!r}: {e['rows']} links to {g} could not be read with your credentials ({e.get('error', e['verdict'])}). "
                        "If this is your storage, configure access. If only Activeloop could read it, these files are not saved by this tool "
                        "(v3 datasets): copy them yourself before the shutdown.")
                    warn(manifest["v3_link_problems"][-1])
    for p in problems:
        warn(f"verification: {p}")
    return not problems


def probe_v3_group(group: str, urls: List[str], probes: int) -> Dict[str, Any]:
    """Reads the first byte of some files of a v3 link group with your own credentials, the way
    deeplake 3.x does after populate_creds(key, from_environment=True). S3 and http only."""
    entry: Dict[str, Any] = {"rows": len(urls), "examples": urls[:3]}
    if group == "null":
        return {**entry, "verdict": "empty"}
    if group in LOCAL_GROUPS:
        return {**entry, "verdict": "local_paths"}
    picks = [urls[i] for i in sample_rows(len(urls), probes)]
    errors = []
    for u in picks:
        try:
            p = urllib.parse.urlparse(u)
            if p.scheme == "s3":
                import boto3  # type: ignore

                boto3.session.Session().client("s3").get_object(Bucket=p.netloc, Key=p.path.lstrip("/"), Range="bytes=0-0")["Body"].read()
            elif p.scheme in ("http", "https"):
                with urllib.request.urlopen(urllib.request.Request(u, headers={"Range": "bytes=0-0"}), timeout=30) as r:
                    r.read(1)
            else:
                return {**entry, "verdict": "not_checked", "error": f"{p.scheme}:// links are not checked for v3 datasets; check them with deeplake 3.x"}
        except Exception as e:  # noqa: BLE001
            errors.append(_short_error(e))
    if not errors:
        return {**entry, "verdict": "ok_without_platform", "read": len(picks)}
    return {**entry, "verdict": "unreadable_offline", "read": len(picks), "failed": len(errors), "error": errors[0]}


def check_direct(path: str, args) -> Dict[str, Any]:
    """For a dataset in your own bucket: does it open from there with your credentials and no platform?"""
    deeplake = dl()
    res: Dict[str, Any] = {"path": path}
    with Backend.offline():
        try:
            ds = deeplake.open_read_only(path)
            res["format"] = "v4"
            res["stats"] = {"rows": len(ds), "version": ds.version, "branches": ds.branches.names()}
            res["problems"] = check_readable(ds, False, args.samples)
            res["ok"] = not res["problems"]
        except Exception as e:  # noqa: BLE001
            msg = _short_error(e)
            if "LogNotexists" in msg or "does not exist" in msg:
                try:
                    q = deeplake.query(f'SELECT * FROM "{path}"')
                    res.update(format="v3", ok=True, stats={"rows": len(q)})
                except Exception as e2:  # noqa: BLE001
                    res.update(ok=False, error=_short_error(e2))
            else:
                res.update(ok=False, error=msg)
    if res.get("ok"):
        log.info("  opens from %s with your own credentials and no platform: %s", path, res.get("stats"))
    else:
        log.warning(
            "  ! does not open from %s without the platform: %s\n    Configure read access to it "
            "(AWS_PROFILE / GOOGLE_APPLICATION_CREDENTIALS / AZURE_STORAGE_*) and run: python deeplake_export.py "
            "check-direct %s. Or pass --copy-own-bucket to copy it now.", path, res.get("error") or res.get("problems"), path
        )
    return res


def write_how_to_open(path: Path, final: Path, m: Dict[str, Any]) -> None:
    lines = [f"# {m.get('source')}", "", f"Exported {m.get('finished_at', '')} by deeplake_export.py {TOOL_VERSION}. Result: {STATUS_TEXT.get(m.get('status', ''), m.get('status'))}.", ""]
    status = m.get("status", "")
    if status.startswith("own_bucket"):
        p = (m.get("storage") or {}).get("path", "")
        lines += ["This dataset is stored in your own bucket and was not copied. After the shutdown, open it by its storage path",
                  "with your own credentials:", "", "```python", "import deeplake", f'ds = deeplake.open("{p}")', "```", ""]
    elif m.get("format") == "v4":
        sdk = max((m.get("written_by_sdk") or ["4.7.7"])[-1], "4.7.7", key=version_tuple)
        lines += ["```python", "import deeplake", f'ds = deeplake.open("{final}")   # deeplake >= {sdk}', "```", "",
                  "All versions, branches and tags are included: ds.branches, ds.tags, ds.history."]
        if m.get("link_credentials_keys"):
            lines += ["", f"Its link columns used the platform-managed credentials {m['link_credentials_keys']}. They now read files with "
                      "your own credentials: for S3 the AWS default chain (AWS_PROFILE, AWS_ACCESS_KEY_ID, ...), for GCS "
                      "GOOGLE_APPLICATION_CREDENTIALS, for Azure AZURE_STORAGE_ACCOUNT_NAME with a key or SAS token. "
                      "links.json shows which hosts were readable when it was exported."]
        for r in m.get("relinked") or []:
            for h in r.get("changes", []):
                lines += ["", f"A branch of this dataset is a link to {h['from']}; it now points at the export of that dataset: {h['to']}. "
                          "If you move that folder, run: python deeplake_export.py relink-dataset "
                          f"{final} {h['to']} <new location>"]
        for key, s in ((m.get("links") or {}).get("standalone") or {}).items():
            why = []
            if s.get("saved_links"):
                why.append(f"{s['saved_links']} links point at files saved from storage only the platform could read "
                           f"(in {final.name}.linked_files/)")
            if s.get("emptied_links"):
                why.append(f"{s['emptied_links']} links whose files could not be saved are empty, so that ds.batches() does not "
                           "silently skip rows (their URLs are listed in links_not_saved_*.jsonl; the full copy keeps them)")
            if s.get("rebuilt_columns"):
                why.append(f"column(s) {s['rebuilt_columns']} are rebuilt, because rows updated in place in link columns "
                           "written by deeplake < 4.7 are misread by every 4.x release")
            lines += ["", f"## Standalone copy of {s.get('kind', 'branch')} {s.get('name', key)!r}", "", "Use this copy for it: " + "; ".join(why) + ".", "",
                      "```python", f'ds = deeplake.open("{s["path"]}")', "```", "",
                      "Links to saved files are absolute paths. If you move the export folder, leave a symbolic link at the old location."]
        for n in (m.get("links") or {}).get("notes", []):
            lines += ["", "Note: " + n]
    elif m.get("format") == "v3":
        lines += ["This dataset is in the Deep Lake v3 format, with all its versions and branches.", "",
                  "```python", "# all versions and branches: pip install 'deeplake<4'   (Python 3.8 to 3.11)", "import deeplake",
                  f'ds = deeplake.load("{final}", read_only=True)']
        for k in m.get("link_credentials_keys", []):
            lines.append(f'ds.populate_creds("{k}", from_environment=True)   # or a dict: {{"aws_access_key_id": ..., ...}}')
        lines += ["", "# the latest version only, with deeplake 4.x:", f'view = deeplake.query(\'SELECT * FROM "{final}"\')', "```"]
    if (m.get("links") or {}).get("blocking"):
        lines += ["", "## To do", ""] + [f"- {w}" for w in m["links"]["blocking"]]
    if m.get("warnings"):
        lines += ["", "## Warnings", ""] + [f"- {w}" for w in m["warnings"]]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n")


# --------------------------------------------------------------------------- commands


def setup_logging(dest: Optional[Path], verbose: bool) -> None:
    log.setLevel(logging.DEBUG)
    h = logging.StreamHandler(sys.stdout)
    h.setLevel(logging.DEBUG if verbose else logging.INFO)
    h.setFormatter(logging.Formatter("%(message)s"))
    log.addHandler(h)
    if dest:
        dest.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(dest / "export.log")
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        log.addHandler(fh)


def get_token(args) -> str:
    token = args.token or os.environ.get("ACTIVELOOP_TOKEN")
    if not token:
        raise ExportError("no token: set ACTIVELOOP_TOKEN (create one on app.activeloop.ai, profile, API tokens)")
    return token


def cmd_inventory(args) -> int:
    api = Api(args.api, get_token(args))
    rows = []
    for org, name in find_sources(api, args):
        entry: Dict[str, Any] = {"dataset": f"al://{org}/{name}"}
        try:
            entry.update(describe_source(api, org, name))
            entry["action"] = {
                "hosted": "export: the data is in Activeloop storage and is deleted after the shutdown",
                "own_bucket": "check: the data is in your bucket; confirm it opens without the platform",
            }.get(entry["storage"], "check")
        except ApiError as e:
            entry["error"] = str(e)
        rows.append(entry)
        log.info("%-50s %-11s %-10s %s", entry["dataset"], entry.get("storage", "?"), entry.get("repository_type", ""), entry.get("path", entry.get("error", "")))
    if args.out:
        write_json(Path(args.out), rows)
        log.info("written to %s", args.out)
    return 0


def cmd_export(args) -> int:
    dest = Path(args.dest).expanduser().resolve()
    api = Api(args.api, get_token(args))
    backend = Backend(args.api, api.token)
    sources = find_sources(api, args)
    results = []
    for org, name in sources:
        try:
            m = export_one(api, backend, org, name, args)
        except (ExportError, Exception) as e:  # noqa: BLE001  one dataset's failure must not stop the others
            if not isinstance(e, ExportError):
                log.debug("unexpected error", exc_info=True)
                e = ExportError(f"unexpected error: {_short_error(e)} (details in export.log)")
            log.error("  FAILED: %s", e)
            m = {"source": f"al://{org}/{name}", "status": "failed", "error": str(e)}
            meta = dest / safe_name(org) / (safe_name(name) + ".export")
            prev = read_json(meta / "manifest.json", {}) or {}
            prev.update(m)
            write_json(meta / "manifest.json", prev)
        results.append(m)
    for org, name in sorted(getattr(args, "exporting", set()) - set(sources)):
        m = read_json(dest / safe_name(org) / (safe_name(name) + ".export") / "manifest.json", None)
        if m:
            results.append(m)
    write_report(dest, results)
    bad = [r for r in results if r.get("status") not in ("complete", "own_bucket_ok", "skipped")]
    log.info("\n%d datasets: %d done, %d need attention. See %s", len(results), len(results) - len(bad), len(bad), dest / "REPORT.md")
    return 1 if bad else 0


STATUS_TEXT = {
    "complete": "done",
    "complete_with_link_problems": "copied; LINKS NEED ATTENTION",
    "verification_failed": "COPY DID NOT VERIFY",
    "failed": "FAILED",
    "own_bucket_ok": "in your bucket; opens without the platform",
    "own_bucket_needs_attention": "in your bucket; DOES NOT OPEN without the platform yet",
    "skipped": "nothing to copy",
}


def write_report(dest: Path, results: List[Dict[str, Any]]) -> None:
    lines = ["# Deep Lake export report", "", f"{utc_now()}, deeplake_export.py {TOOL_VERSION}. "
             f"The platform shuts down on {SHUTDOWN_DATE}.", "",
             "| Dataset | Result | Where it is | What to do |", "|---|---|---|---|"]
    for r in results:
        src = r.get("source", "")
        status = r.get("status", "failed")
        if status.startswith("own_bucket"):
            where = (r.get("storage") or {}).get("path", "")
        elif status in ("failed", "skipped"):
            where = ""
        else:
            try:
                org, ds = parse_al_url(src)
                where = str(dest / safe_name(org) / safe_name(ds))
                n_copies = len((r.get("links") or {}).get("standalone") or {})
                if n_copies:
                    where += f" (+ {n_copies} standalone cop{'y' if n_copies == 1 else 'ies'}, see HOW_TO_OPEN.md)"
            except ExportError:
                where = ""
        todo = r.get("error") or "; ".join(((r.get("links") or {}).get("blocking") or []) + (r.get("v3_link_problems") or []) + [w for w in r.get("warnings", []) if "verification" in w or "DOES NOT" in w][:3])
        if not todo and status in ("complete", "own_bucket_ok"):
            todo = "nothing"
        lines.append(f"| {src} | {STATUS_TEXT.get(status, status)} | {where} | {todo.replace('|', '/')} |")
    lines += ["", "Each dataset folder has a NAME.export folder next to it with HOW_TO_OPEN.md, manifest.json and links.json.", ""]
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "REPORT.md").write_text("\n".join(lines) + "\n")


def _export_meta_dir(path: Path) -> Path:
    """NAME.export for NAME, NAME.standalone and NAME.standalone.<branch>."""
    base = re.sub(r"\.standalone(\..*)?$", "", path.name)
    return path.parent / (base + ".export")


def cmd_verify(args) -> int:
    path = Path(args.path).expanduser().resolve()
    meta_dir = _export_meta_dir(path)
    manifest = read_json(meta_dir / "manifest.json", {}) or {}
    known_missing = set()
    for f in meta_dir.glob("links_not_saved_*.jsonl"):
        for line in f.read_text().splitlines():
            with contextlib.suppress(ValueError):
                e = json.loads(line)
                if e.get("missing") and e.get("url"):
                    known_missing.add(e["url"])
    fmt = dataset_format(path)
    problems: List[str] = []
    notes: List[str] = []
    if fmt == "v4":
        source = manifest.get("source_stats") if manifest.get("source", "").startswith("al://") and ".standalone" not in path.name else None
        v = verify_v4_copy(path, source, args.full_verify, args.samples)
        problems += v["problems"]
        with Backend.offline():
            ds = dl().open_read_only(str(path))
            points = [("branch", b, ds.branches[b]) for b in ds.branches.names() if not getattr(ds.branches[b], "is_link", False)]
            points += [("tag", t, ds.tags[t]) for t in ds.tags.names()]
            for kind, pname, obj in points:
                view = obj.open()
                for col in [c.name for c in view.schema.columns if c.dtype.is_link]:
                    rep = audit_links(view, col, args.probes)
                    for g, e in rep["groups"].items():
                        where = f"{kind} {pname!r} column {col!r}: {e['rows']} links to {g}"
                        if e["verdict"] == "unreadable_offline":
                            group_urls = {u for u in link_urls(view, col) if link_group(u) == g} if known_missing else set()
                            if group_urls and group_urls <= known_missing:
                                notes.append(f"{where}: their files did not exist when the dataset was exported (see {meta_dir.name}/links_not_saved_*.jsonl)")
                            else:
                                problems.append(f"{where} cannot be read ({e['probe']['failures'][0]['error']})")
                        elif e["verdict"] == "local_paths":
                            notes.append(f"{where} are file paths that are not on this machine (e.g. {e['examples'][0]})")
                        elif e["verdict"] == "ok_without_platform":
                            notes.append(f"{where}: read {e['probe']['read']} of them")
    elif fmt == "v3":
        with Backend.offline():
            q = dl().query(f'SELECT * FROM "{path}"')
            problems = check_readable(q, args.full_verify, args.samples)
            notes.append(f"v3 dataset: checked the latest version through deeplake.query ({len(q)} rows); link columns need deeplake 3.x, see HOW_TO_OPEN.md")
    else:
        raise ExportError(f"{path} is not a Deep Lake dataset")
    copies = sorted(p.name for p in path.parent.glob(path.name + ".standalone*") if p.is_dir())
    if problems and copies:
        notes.append(f"standalone copies built by the export, without these problems: {', '.join(copies)} (verify them too)")
    for n in notes:
        log.info("  %s", n)
    for p in problems:
        log.warning("  ! %s", p)
    log.info("%s: %s", path, "OK: it works without the platform" if not problems else f"{len(problems)} problem(s)")
    return 1 if problems else 0


def cmd_check_direct(args) -> int:
    res = check_direct(args.path, args)
    return 0 if res.get("ok") else 1


def cmd_relink_dataset(args) -> int:
    path = Path(args.path).expanduser().resolve()
    target = str(Path(args.new_target).expanduser().resolve())
    changed = rewrite_dataset_link_targets(path, {args.old_target: target}, path.parent / (path.name + ".export") / "original_log_files")
    if not changed:
        raise ExportError(f"no branch of {path} links to {args.old_target} in a plain-text log file")
    with Backend.offline():
        ds = dl().open_read_only(str(path))
        log.info("relinked; %s now opens with %d rows", path, len(ds))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--api", default=os.environ.get("ACTIVELOOP_API", DEFAULT_API), help=argparse.SUPPRESS)
    p.add_argument("--token", help="Activeloop API token (default: $ACTIVELOOP_TOKEN)")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add_sources(sp):
        sp.add_argument("--dataset", action="append", metavar="al://ORG/NAME", help="a dataset (repeatable)")
        sp.add_argument("--org", action="append", help="every dataset of this organization (repeatable)")
        sp.add_argument("--all-orgs", action="store_true", help="every organization you belong to")

    def add_checks(sp):
        sp.add_argument("--full-verify", action="store_true", help="also read every row in batches, as a training loop does")
        sp.add_argument("--samples", type=int, default=25, help="rows read per column when checking (default 25)")
        sp.add_argument("--probes", type=int, default=5, help="linked files read per bucket or host (default 5)")

    s = sub.add_parser("inventory", help="list your datasets, where they are stored and what each needs")
    add_sources(s)
    s.add_argument("--out", help="write the list as JSON")
    s.set_defaults(func=cmd_inventory)

    s = sub.add_parser("export", help="copy datasets to a folder and check them")
    add_sources(s)
    add_checks(s)
    s.add_argument("--dest", required=True, help="folder for the exports")
    s.add_argument("--engine", choices=["auto", "s3", "deeplake"], default="auto", help="auto: resumable S3 copy where possible, else deeplake.copy")
    s.add_argument("--workers", type=int, default=16, help="parallel downloads (default 16)")
    s.add_argument("--copy-own-bucket", action="store_true", help="also copy datasets stored in your own bucket (default: only check them)")
    s.add_argument("--materialize-links", choices=["needed", "none"], default="needed",
                   help="needed (default): save the linked files that only the platform can read; none: only report them")
    s.add_argument("--main-only", action="store_true", help="save linked files and build standalone copies for the main branch only (default: every branch and tag)")
    s.add_argument("--max-link-download-gb", type=float, default=50, help="largest estimated download of linked files done without asking (default 50)")
    s.add_argument("--keep-creds-key", action="store_true", help="do not remove the platform credentials key (copies then need deeplake >= 4.7)")
    s.add_argument("--no-platform-probes", dest="platform_probes", action="store_false", help="do not read links through the platform when they fail without it")
    s.add_argument("--force", action="store_true", help="export again even if an export exists")
    s.set_defaults(func=cmd_export)

    s = sub.add_parser("verify", help="check an exported dataset with the platform switched off")
    s.add_argument("path")
    add_checks(s)
    s.set_defaults(func=cmd_verify)

    s = sub.add_parser("check-direct", help="check that a dataset in your own bucket opens without the platform")
    s.add_argument("path", help="s3://, gcs://, azure:// or local path")
    s.add_argument("--samples", type=int, default=25)
    s.set_defaults(func=cmd_check_direct)

    s = sub.add_parser("relink-dataset", help="point a linked dataset (deeplake.link) at the export of its target")
    s.add_argument("path")
    s.add_argument("old_target", help="e.g. al://org/source")
    s.add_argument("new_target", help="the exported copy of the target")
    s.set_defaults(func=cmd_relink_dataset)
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    setup_logging(Path(args.dest).expanduser().resolve() if getattr(args, "dest", None) else None, args.verbose)
    try:
        return args.func(args)
    except ExportError as e:
        log.error("error: %s", e)
        return 2
    except KeyboardInterrupt:
        log.error("interrupted; run the same command again to resume")
        return 130


if __name__ == "__main__":
    sys.exit(main())
