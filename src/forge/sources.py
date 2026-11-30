"""Sources: jsonl / json-array / csv / stdin / glob / http with retry+backoff.

Production ingest surface:
  - local files (jsonl, json array, csv), transparent .gz decompression
  - glob patterns merging many files (with optional _source_file lineage)
  - paginated HTTP/REST APIs: cursor, offset, or single-page; auth
    (bearer/header/basic via env vars), timeouts, gzip responses,
    per-page retry with Retry-After honoring, incremental cursors via
    runner state (resume where the last run stopped)
"""
from __future__ import annotations

import csv
import gzip
import io
import itertools
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Iterator, Optional


class SourceError(Exception):
    pass


def _retry(fn, attempts: int = 3, backoff_ms: int = 100,
           retry_on: tuple = (OSError, SourceError)):
    last = None
    for i in range(attempts):
        try:
            return fn()
        except retry_on as e:
            last = e
            if i < attempts - 1:
                time.sleep(backoff_ms * (2 ** i) / 1000.0)
    raise SourceError(f"failed after {attempts} attempts: {last}")


# ------------------------------------------------------------- local files --

def _open_text(path: Path, newline: Optional[str] = None):
    if str(path).endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", newline=newline)
    return open(path, encoding="utf-8", newline=newline)


def _rows_jsonl(path: Path) -> Iterator[dict]:
    with _open_text(path) as f:
        for i, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as e:
                raise SourceError(f"{path}:{i}: bad JSON: {e}")


def _rows_json_array(path: Path) -> Iterator[dict]:
    with _open_text(path) as f:
        data = json.load(f)
    if not isinstance(data, list):
        raise SourceError(f"{path}: top-level JSON must be an array")
    for r in data:
        yield r


def _rows_csv(path: Path) -> Iterator[dict]:
    with _open_text(path, newline="") as f:
        yield from csv.DictReader(f)


_FILE_READERS = {"jsonl": _rows_jsonl, "json": _rows_json_array,
                 "csv": _rows_csv}


def _rows_file(path: Path, stype: str) -> Iterator[dict]:
    reader = _FILE_READERS.get(stype)
    if reader is None:
        raise SourceError(f"unknown source type {stype!r}")
    yield from reader(path)


# ------------------------------------------------------------------ glob ----

def _rows_glob(cfg: dict) -> Iterator[dict]:
    """Merge files matching a pattern, sorted for determinism.
    cfg.annotate=true adds _source_file/_source_row lineage fields."""
    pattern = cfg["pattern"]
    import glob as _glob
    files = sorted(Path(p) for p in _glob.glob(pattern, recursive=True))
    if not files:
        raise SourceError(f"glob matched no files: {pattern}")
    annotate = bool(cfg.get("annotate"))
    for path in files:
        stype = cfg.get("format") or _stype_for(path)
        for i, row in enumerate(_rows_file(path, stype), 1):
            if annotate and isinstance(row, dict):
                row = {**row, "_source_file": str(path),
                       "_source_row": i}
            yield row


def _stype_for(path: Path) -> str:
    name = str(path)
    if name.endswith(".jsonl") or name.endswith(".jsonl.gz"):
        return "jsonl"
    if name.endswith(".json") or name.endswith(".json.gz"):
        return "json"
    if name.endswith(".csv") or name.endswith(".csv.gz"):
        return "csv"
    raise SourceError(f"cannot infer format for {path}; "
                      "set source.format")


# ------------------------------------------------------------------- http ---

def _dig(obj: Any, path: Optional[str]) -> Any:
    """Dot-path lookup: 'data.items' → obj['data']['items']."""
    if not path:
        return obj
    cur = obj
    for part in path.split("."):
        if isinstance(cur, dict):
            cur = cur.get(part)
        elif isinstance(cur, list) and part.isdigit():
            cur = cur[int(part)]
        else:
            return None
    return cur


def _auth_headers(cfg: dict) -> dict:
    auth = cfg.get("auth") or {}
    atype = auth.get("type", "bearer")
    token = ""
    if auth.get("token_env"):
        token = os.environ.get(auth["token_env"], "")
    elif auth.get("token"):
        token = auth["token"]
    if atype == "bearer":
        return {"Authorization": f"Bearer {token}"} if token else {}
    if atype == "header":
        name = auth.get("name", "X-Api-Key")
        return {name: token} if token else {}
    if atype == "basic":
        import base64
        u = os.environ.get(auth.get("user_env", ""), "")
        p = os.environ.get(auth.get("pass_env", ""), "")
        cred = base64.b64encode(f"{u}:{p}".encode()).decode()
        return {"Authorization": f"Basic {cred}"}
    return {}


def _http_get_json(url: str, headers: dict, timeout: float,
                   body: Optional[dict] = None) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method="POST" if data else "GET",
        headers={"Accept": "application/json",
                 "Content-Type": "application/json", **headers})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        if resp.headers.get("Content-Encoding", "") == "gzip":
            raw = gzip.decompress(raw)
        return json.loads(raw)


def _http_json_retry(url: str, headers: dict, timeout: float,
                     attempts: int, backoff_ms: int,
                     body: Optional[dict] = None) -> Any:
    """GET/POST JSON with retry; honors Retry-After on 429/5xx."""
    last = None
    for i in range(attempts):
        try:
            return _http_get_json(url, headers, timeout, body)
        except urllib.error.HTTPError as e:
            last = e
            retryable = e.code == 429 or e.code >= 500
            if not retryable or i == attempts - 1:
                raise SourceError(f"HTTP {e.code} from {url}: "
                                  f"{e.reason}") from e
            delay = backoff_ms * (2 ** i) / 1000.0
            ra = e.headers.get("Retry-After") if e.headers else None
            if ra and ra.replace(".", "", 1).isdigit():
                delay = max(delay, min(float(ra), 30.0))
            time.sleep(delay)
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = e
            if i == attempts - 1:
                raise SourceError(f"HTTP request failed: {e}") from e
            time.sleep(backoff_ms * (2 ** i) / 1000.0)
    raise SourceError(f"HTTP failed after {attempts} attempts: {last}")


def _rows_http(cfg: dict, state: Optional[dict] = None) -> Iterator[dict]:
    """Paginated REST ingest. cfg:

      url, headers{}, auth{type,token_env|token,name,user_env,pass_env},
      timeout_s, pagination{type: cursor|offset|none,
        cursor_param, cursor_path, cursor_in: query|body,
        offset_param, limit_param, page_size, items_path, max_pages},
      body (optional JSON POST body), incremental (seed cursor from state)

    state["cursor"] is updated as pages are consumed; on success the
    runner persists it for the next incremental run.
    """
    state = state if state is not None else {}
    retry = cfg.get("retry") or {}
    attempts = int(retry.get("attempts", 3))
    backoff = int(retry.get("backoff_ms", 500))
    timeout = float(cfg.get("timeout_s", 30))
    pag = cfg.get("pagination") or {"type": "none"}
    ptype = pag.get("type", "none")
    items_path = pag.get("items_path")
    max_pages = int(pag.get("max_pages", 1000))
    headers = {**_auth_headers(cfg), **(cfg.get("headers") or {})}
    base_url = cfg["url"]
    post_body = cfg.get("body")

    cursor = state.get("cursor") if cfg.get("incremental") else None
    offset = int(state.get("offset", 0)) if cfg.get("incremental") else 0

    for _page in range(max_pages):
        params = dict(pag.get("params") or {})
        body = dict(post_body) if isinstance(post_body, dict) else None
        if ptype == "cursor" and cursor:
            cp = pag.get("cursor_param", "cursor")
            if pag.get("cursor_in", "query") == "body" and body is not None:
                body[cp] = cursor
            else:
                params[cp] = cursor
        elif ptype == "offset":
            params[pag.get("offset_param", "offset")] = offset
            params[pag.get("limit_param", "limit")] = \
                int(pag.get("page_size", 100))

        url = base_url
        if params:
            sep = "&" if "?" in url else "?"
            url += sep + urllib.parse.urlencode(params)

        resp = _http_json_retry(url, headers, timeout, attempts,
                                backoff, body)
        items = _dig(resp, items_path)
        if items is None:
            items = resp if isinstance(resp, list) else []
        if not isinstance(items, list):
            raise SourceError(
                f"http source: items at {items_path!r} is not a list")
        yield from items

        if ptype == "cursor":
            nxt = _dig(resp, pag.get("cursor_path"))
            if not nxt or nxt == cursor:
                break
            cursor = nxt
            state["cursor"] = cursor
            state.pop("offset", None)
        elif ptype == "offset":
            offset += len(items)
            state["offset"] = offset
            state.pop("cursor", None)
            if len(items) < int(pag.get("page_size", 100)):
                break
        else:
            break
    state["done"] = True


# ------------------------------------------------------------------ stdin ---

def _rows_stdin(stdin_text: Optional[str]) -> Iterator[dict]:
    text = stdin_text if stdin_text is not None else sys.stdin.read()
    for line in io.StringIO(text):
        line = line.strip()
        if line:
            yield json.loads(line)


# ----------------------------------------------------------------- public ---

def read_records(cfg: dict, stdin_text: Optional[str] = None,
                 state: Optional[dict] = None) -> Iterator[dict]:
    """cfg: {type, path?|pattern?|url?, retry?{attempts,backoff_ms},
            pagination?, auth?, incremental?, format?, annotate?}

    `state` (optional dict) is mutated by http sources to carry the
    incremental cursor/offset for the next run.
    """
    stype = cfg.get("type", "jsonl")

    if stype == "stdin":
        yield from _rows_stdin(stdin_text)
        return
    if stype == "glob":
        yield from _rows_glob(cfg)
        return
    if stype == "http":
        yield from _rows_http(cfg, state)
        return

    retry = cfg.get("retry") or {}
    attempts = int(retry.get("attempts", 3))
    backoff = int(retry.get("backoff_ms", 100))

    def _open():
        path = Path(cfg["path"])
        if not path.exists():
            raise SourceError(f"source not found: {path}")
        return _rows_file(path, stype)

    # _open is a generator: open-time errors (missing file) surface on first
    # next(); retry wraps a materializing probe so transient failures retry.
    def _probe():
        it = _open()
        try:
            first = next(it)
        except StopIteration:
            return iter(())
        return itertools.chain([first], it)

    it = _retry(_probe, attempts=attempts, backoff_ms=backoff)
    try:
        yield from it
    except SourceError:
        raise
    except json.JSONDecodeError as e:
        raise SourceError(f"bad JSON: {e}")
