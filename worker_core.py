#!/usr/bin/env python3
"""Universal Cloud Fleet Worker v2 Core Engine (pure Python 3 stdlib).

Supports main-bot-controlled:
- Single or batch HTTP crawling (custom method, headers, cookies, body, redirects, delays)
- Content transforms (raw, text, html_clean, html_text, json_extract, regex_extract, links, meta)
- Compression (gzip, deflate, zstd on Python 3.14+, none)
- Delivery (inline JSON/base64, inline raw_binary, webhook push to any designated URL, or both)
- Egress diagnostics & Stage 2 target probing
"""

from __future__ import annotations

import base64
import concurrent.futures
import gzip
import html as html_lib
import json
import os
import platform
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from typing import Any

WORKER_VERSION = "2.0.0"
DEFAULT_TARGET = "https://www.vinted.lt/catalog?order=newest_first&page=1"
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

try:
    from compression import zstd as _stdlib_zstd  # Python 3.14+
except Exception:
    _stdlib_zstd = None


def supported_compressions() -> list[str]:
    algos = ["none", "gzip", "deflate"]
    if _stdlib_zstd is not None:
        algos.append("zstd")
    return algos


def runtime_info() -> dict[str, Any]:
    return {
        "worker_version": WORKER_VERSION,
        "platform": os.environ.get("FLEET_PLATFORM", "container"),
        "worker_id": os.environ.get("FLEET_WORKER_ID", os.environ.get("HOSTNAME", "worker")),
        "runtime": f"python-{platform.python_version()}",
        "cpu_count": os.cpu_count(),
        "compressions": supported_compressions(),
        "formats": [
            "raw",
            "text",
            "html_clean",
            "html_text",
            "json_extract",
            "regex_extract",
            "links",
            "meta",
        ],
        "delivery_modes": ["inline", "webhook", "both"],
    }


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch_egress(timeout_s: float = 10.0) -> dict[str, Any]:
    endpoints = [
        ("https://ipwho.is/", "ipwho"),
        ("https://ipinfo.io/json", "ipinfo"),
        ("https://api.ipify.org?format=json", "ipify"),
    ]
    last_err = None
    for url, kind in endpoints:
        req = urllib.request.Request(
            url,
            headers={"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="replace"))
            if kind == "ipwho" and data.get("ip"):
                conn = data.get("connection") or {}
                return {
                    "ip": data.get("ip"),
                    "country": data.get("country_code") or data.get("country"),
                    "city": data.get("city"),
                    "asn": conn.get("asn"),
                    "org": conn.get("org") or conn.get("isp"),
                }
            if kind == "ipinfo" and data.get("ip"):
                return {
                    "ip": data.get("ip"),
                    "country": data.get("country"),
                    "city": data.get("city"),
                    "asn": None,
                    "org": data.get("org"),
                }
            if kind == "ipify" and data.get("ip"):
                return {"ip": data.get("ip"), "country": None, "city": None, "asn": None, "org": None}
        except Exception as exc:
            last_err = str(exc)
    return {"error": last_err or "egress_lookup_failed"}


def _decompress_upstream(raw_body: bytes, content_encoding: str) -> bytes:
    enc = (content_encoding or "").lower().strip()
    if not raw_body:
        return b""
    try:
        if "gzip" in enc:
            return gzip.decompress(raw_body)
        if "deflate" in enc:
            try:
                return zlib.decompress(raw_body)
            except zlib.error:
                return zlib.decompress(raw_body, -zlib.MAX_WBITS)
        if "zstd" in enc and _stdlib_zstd is not None:
            return _stdlib_zstd.decompress(raw_body)
    except Exception:
        return raw_body
    return raw_body


def _http_fetch(spec: dict[str, Any]) -> dict[str, Any]:
    url = str(spec["url"])
    method = str(spec.get("method", "GET")).upper()
    timeout_ms = int(spec.get("timeout_ms", 20000))
    timeout_s = max(1.0, min(timeout_ms / 1000.0, 120.0))
    follow_redirects = bool(spec.get("follow_redirects", True))
    delay_before_ms = int(spec.get("delay_before_ms", 0))
    if delay_before_ms > 0:
        time.sleep(min(delay_before_ms, 30000) / 1000.0)

    headers: dict[str, str] = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Encoding": "gzip, deflate",
        "Accept-Language": "en-US,en;q=0.9",
    }
    custom_headers = spec.get("headers") or {}
    if isinstance(custom_headers, dict):
        # Case-insensitive override of defaults
        lower_map = {k.lower(): k for k in headers}
        for k, v in custom_headers.items():
            if v is None:
                continue
            existing = lower_map.get(str(k).lower())
            if existing and existing != str(k):
                del headers[existing]
            headers[str(k)] = str(v)

    cookies = spec.get("cookies")
    if isinstance(cookies, dict) and cookies:
        cookie_str = "; ".join(f"{k}={v}" for k, v in cookies.items())
        existing_cookie = headers.get("Cookie") or headers.get("cookie")
        headers["Cookie"] = f"{existing_cookie}; {cookie_str}" if existing_cookie else cookie_str
    elif isinstance(cookies, str) and cookies:
        headers["Cookie"] = cookies

    body_bytes: bytes | None = None
    if "body" in spec and spec["body"] is not None:
        enc = str(spec.get("body_encoding", "utf8")).lower()
        body_val = spec["body"]
        if enc == "base64" and isinstance(body_val, str):
            body_bytes = base64.b64decode(body_val)
        elif enc == "json" or isinstance(body_val, (dict, list)):
            body_bytes = json.dumps(body_val, separators=(",", ":")).encode("utf-8")
            if not any(k.lower() == "content-type" for k in headers):
                headers["Content-Type"] = "application/json"
        else:
            body_bytes = str(body_val).encode("utf-8")

    req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
    opener = urllib.request.build_opener() if follow_redirects else urllib.request.build_opener(_NoRedirectHandler())

    t0 = time.perf_counter()
    status = 0
    final_url = url
    resp_headers: dict[str, str] = {}
    wire_body = b""
    error_msg: str | None = None

    try:
        with opener.open(req, timeout=timeout_s) as resp:
            status = getattr(resp, "status", resp.getcode())
            final_url = resp.geturl() or url
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            wire_body = resp.read()
    except urllib.error.HTTPError as exc:
        status = exc.code
        final_url = exc.geturl() or url
        resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        try:
            wire_body = exc.read()
        except Exception:
            wire_body = b""
    except Exception as exc:
        error_msg = str(exc)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)
    decoded_body = _decompress_upstream(wire_body, resp_headers.get("content-encoding", ""))

    return {
        "id": spec.get("id"),
        "url": url,
        "final_url": final_url,
        "method": method,
        "http_status": status,
        "latency_ms": latency_ms,
        "wire_bytes": len(wire_body),
        "raw_bytes": len(decoded_body),
        "headers": resp_headers,
        "body_bytes": decoded_body,
        "error": error_msg,
    }


def _transform_content(body_bytes: bytes, resp_headers: dict[str, str], transform: dict[str, Any]) -> tuple[bytes, str, dict[str, Any]]:
    fmt = str(transform.get("format", "raw")).lower()
    max_bytes = int(transform.get("max_bytes", 10_000_000))
    if max_bytes > 0 and len(body_bytes) > max_bytes:
        body_bytes = body_bytes[:max_bytes]

    meta: dict[str, Any] = {"format": fmt}

    if fmt == "raw":
        return body_bytes, resp_headers.get("content-type", "application/octet-stream"), meta

    text = body_bytes.decode("utf-8", errors="replace")

    if fmt == "text":
        out = text.encode("utf-8")
        return out, "text/plain; charset=utf-8", meta

    if fmt == "html_clean":
        strip_tags = transform.get("strip_tags") or ["script", "style", "svg", "noscript", "iframe"]
        cleaned = re.sub(r"<!--[\s\S]*?-->", "", text)
        for tag in strip_tags:
            t = re.escape(str(tag))
            cleaned = re.sub(rf"<{t}\b[^>]*>[\s\S]*?</{t}>", "", cleaned, flags=re.IGNORECASE)
        if transform.get("collapse_whitespace", True):
            cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
        out = cleaned.encode("utf-8")
        return out, "text/html; charset=utf-8", meta

    if fmt == "html_text":
        cleaned = re.sub(r"<!--[\s\S]*?-->", "", text)
        for tag in ("script", "style", "svg", "noscript"):
            cleaned = re.sub(rf"<{tag}\b[^>]*>[\s\S]*?</{tag}>", " ", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"<[^>]+>", " ", cleaned)
        cleaned = html_lib.unescape(cleaned)
        cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
        out = cleaned.encode("utf-8")
        return out, "text/plain; charset=utf-8", meta

    if fmt == "json_extract":
        extracted: dict[str, Any] = {"direct_json": None, "script_json": [], "next_data": None}
        stripped = text.strip()
        if stripped.startswith("{") or stripped.startswith("["):
            try:
                extracted["direct_json"] = json.loads(stripped)
            except Exception:
                pass
        # Extract __NEXT_DATA__
        m_next = re.search(
            r'<script[^>]+id=["\']__NEXT_DATA__["\'][^>]*>([\s\S]*?)</script>',
            text,
            flags=re.IGNORECASE,
        )
        if m_next:
            try:
                extracted["next_data"] = json.loads(m_next.group(1).strip())
            except Exception:
                pass
        # Extract application/json & application/ld+json script tags
        for m in re.finditer(
            r'<script[^>]+type=["\'](application/(?:ld\+)?json)["\'][^>]*>([\s\S]*?)</script>',
            text,
            flags=re.IGNORECASE,
        ):
            raw_js = m.group(2).strip()
            try:
                extracted["script_json"].append({"type": m.group(1), "data": json.loads(raw_js)})
            except Exception:
                extracted["script_json"].append({"type": m.group(1), "raw": raw_js[:2000]})
        meta["script_json_count"] = len(extracted["script_json"])
        out = json.dumps(extracted, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return out, "application/json; charset=utf-8", meta

    if fmt == "regex_extract":
        patterns = transform.get("patterns") or transform.get("regex") or []
        if isinstance(patterns, str):
            patterns = [patterns]
        matches: dict[str, Any] = {}
        for idx, pat in enumerate(patterns):
            if isinstance(pat, dict):
                name = str(pat.get("name", f"pattern_{idx}"))
                expr = str(pat.get("pattern", ""))
                limit = int(pat.get("limit", 500))
            else:
                name = f"pattern_{idx}"
                expr = str(pat)
                limit = 500
            try:
                found = re.findall(expr, text, flags=re.IGNORECASE | re.DOTALL)
                matches[name] = found[:limit]
            except Exception as exc:
                matches[name] = {"error": str(exc)}
        out = json.dumps(matches, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return out, "application/json; charset=utf-8", meta

    if fmt == "links":
        link_filter = transform.get("link_filter")
        raw_links = re.findall(r'(?:href|src)=["\']([^"\']+)["\']', text, flags=re.IGNORECASE)
        seen: set[str] = set()
        unique_links: list[str] = []
        for lnk in raw_links:
            if lnk in seen:
                continue
            if link_filter and not re.search(str(link_filter), lnk, flags=re.IGNORECASE):
                continue
            seen.add(lnk)
            unique_links.append(lnk)
        meta["link_count"] = len(unique_links)
        out = json.dumps(unique_links, separators=(",", ":")).encode("utf-8")
        return out, "application/json; charset=utf-8", meta

    if fmt == "meta":
        title_m = re.search(r"<title[^>]*>([\s\S]*?)</title>", text, flags=re.IGNORECASE)
        title = html_lib.unescape(title_m.group(1).strip()) if title_m else None
        metas: list[dict[str, str]] = []
        for m in re.finditer(r"<meta\s+([^>]+)>", text, flags=re.IGNORECASE):
            attrs = dict(re.findall(r'([a-zA-Z0-9_-]+)=["\']([^"\']*)["\']', m.group(1)))
            if attrs:
                metas.append(attrs)
        canon_m = re.search(r'<link[^>]+rel=["\']canonical["\'][^>]+href=["\']([^"\']+)["\']', text, flags=re.IGNORECASE)
        obj = {
            "title": title,
            "canonical": canon_m.group(1) if canon_m else None,
            "meta_tags": metas[:100],
            "text_length": len(text),
        }
        out = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return out, "application/json; charset=utf-8", meta

    # Fallback: raw
    return body_bytes, "application/octet-stream", {"format": "raw"}


def _compress_bytes(data: bytes, compression: dict[str, Any]) -> tuple[bytes, dict[str, Any]]:
    algo = str(compression.get("algorithm", "gzip")).lower()
    level = int(compression.get("level", 6))
    t0 = time.perf_counter()

    used_algo = algo
    if algo == "none" or not data:
        out = data
        used_algo = "none"
    elif algo == "zstd":
        if _stdlib_zstd is not None:
            out = _stdlib_zstd.compress(data)
        else:
            out = gzip.compress(data, compresslevel=max(1, min(level, 9)))
            used_algo = "gzip"
    elif algo == "deflate":
        out = zlib.compress(data, level=max(1, min(level, 9)))
    else:
        out = gzip.compress(data, compresslevel=max(1, min(level, 9)))
        used_algo = "gzip"

    ms = round((time.perf_counter() - t0) * 1000, 2)
    return out, {
        "algorithm": used_algo,
        "requested_algorithm": algo,
        "input_bytes": len(data),
        "output_bytes": len(out),
        "ratio": round(len(data) / max(len(out), 1), 2),
        "compress_ms": ms,
    }


def _deliver_webhook(payload_bytes: bytes, content_type: str, delivery: dict[str, Any], extra_headers: dict[str, str] | None = None) -> dict[str, Any]:
    webhook_url = delivery.get("webhook_url")
    if not webhook_url:
        return {"ok": False, "error": "missing_webhook_url"}

    method = str(delivery.get("webhook_method", "POST")).upper()
    timeout_s = max(1.0, min(int(delivery.get("webhook_timeout_ms", 20000)) / 1000.0, 120.0))
    headers = {"User-Agent": f"fleet-worker/{WORKER_VERSION}", "Content-Type": content_type}
    if extra_headers:
        headers.update(extra_headers)
    if isinstance(delivery.get("webhook_headers"), dict):
        for k, v in delivery["webhook_headers"].items():
            if v is not None:
                headers[str(k)] = str(v)

    req = urllib.request.Request(str(webhook_url), data=payload_bytes, headers=headers, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            status = getattr(resp, "status", resp.getcode())
            preview = resp.read(512).decode("utf-8", errors="replace")
            return {
                "ok": 200 <= status < 300,
                "status": status,
                "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
                "bytes_sent": len(payload_bytes),
                "response_preview": preview,
            }
    except urllib.error.HTTPError as exc:
        preview = ""
        try:
            preview = exc.read(512).decode("utf-8", errors="replace")
        except Exception:
            pass
        return {
            "ok": False,
            "status": exc.code,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "bytes_sent": len(payload_bytes),
            "error": str(exc),
            "response_preview": preview,
        }
    except Exception as exc:
        return {
            "ok": False,
            "status": 0,
            "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
            "bytes_sent": len(payload_bytes),
            "error": str(exc),
        }


def execute_instruction(instruction: dict[str, Any]) -> tuple[dict[str, Any], bytes | None, dict[str, str]]:
    """Execute a main-bot instruction.

    Returns (json_result, raw_binary_or_None, extra_response_headers).
    When delivery.mode == 'inline' and delivery.encoding == 'raw_binary' for a single request,
    raw_binary_or_None is populated so the HTTP server can stream raw compressed bytes directly.
    """
    t_start = time.perf_counter()
    task_id = instruction.get("task_id") or f"task-{int(time.time() * 1000)}"
    transform = instruction.get("transform") or {}
    compression = instruction.get("compression") or {"algorithm": "gzip", "level": 6}
    delivery = instruction.get("delivery") or {"mode": "inline", "encoding": "base64"}
    include_headers = bool(transform.get("include_headers", True))

    # Support shorthand single-URL payload or batch `requests` list
    raw_requests = instruction.get("requests")
    if not raw_requests:
        if "url" in instruction:
            raw_requests = [
                {
                    "id": instruction.get("id", "req-0"),
                    "url": instruction["url"],
                    "method": instruction.get("method", "GET"),
                    "headers": instruction.get("headers"),
                    "cookies": instruction.get("cookies"),
                    "body": instruction.get("body"),
                    "body_encoding": instruction.get("body_encoding", "utf8"),
                    "timeout_ms": instruction.get("timeout_ms", 20000),
                    "follow_redirects": instruction.get("follow_redirects", True),
                    "delay_before_ms": instruction.get("delay_before_ms", 0),
                }
            ]
        else:
            return {"ok": False, "task_id": task_id, "error": "missing 'url' or 'requests'"}, None, {}

    concurrency = max(1, min(int(instruction.get("concurrency", 1)), 10))
    max_requests = 50
    req_list = list(raw_requests)[:max_requests]

    def _run_one(spec: dict[str, Any]) -> dict[str, Any]:
        fetched = _http_fetch(spec)
        if fetched["error"]:
            return {
                "id": fetched["id"],
                "url": fetched["url"],
                "ok": False,
                "http_status": 0,
                "latency_ms": fetched["latency_ms"],
                "error": fetched["error"],
            }
        transformed_bytes, content_type, t_meta = _transform_content(
            fetched["body_bytes"], fetched["headers"], transform
        )
        compressed_bytes, c_meta = _compress_bytes(transformed_bytes, compression)
        item: dict[str, Any] = {
            "id": fetched["id"],
            "url": fetched["url"],
            "final_url": fetched["final_url"],
            "ok": 200 <= fetched["http_status"] < 400,
            "http_status": fetched["http_status"],
            "latency_ms": fetched["latency_ms"],
            "wire_bytes": fetched["wire_bytes"],
            "raw_bytes": fetched["raw_bytes"],
            "content_type": content_type,
            "transform": t_meta,
            "compression": c_meta,
            "_compressed_bytes": compressed_bytes,
        }
        if include_headers:
            item["headers"] = fetched["headers"]
        return item

    if concurrency > 1 and len(req_list) > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
            items = list(pool.map(_run_one, req_list))
    else:
        items = [_run_one(spec) for spec in req_list]

    mode = str(delivery.get("mode", "inline")).lower()
    encoding = str(delivery.get("encoding", "base64")).lower()
    webhook_format = str(delivery.get("webhook_format", "envelope")).lower()

    # Special zero-overhead raw binary inline mode for single request
    if mode == "inline" and encoding == "raw_binary" and len(items) == 1 and "_compressed_bytes" in items[0]:
        single = items[0]
        raw_out: bytes = single.pop("_compressed_bytes")
        meta_hdr = {
            "task_id": task_id,
            "url": single["url"],
            "final_url": single["final_url"],
            "http_status": single["http_status"],
            "latency_ms": single["latency_ms"],
            "compression": single["compression"],
            "transform": single["transform"],
        }
        extra_hdrs = {
            "Content-Type": single["content_type"],
            "X-Fleet-Meta": json.dumps(meta_hdr, separators=(",", ":")),
        }
        if single["compression"]["algorithm"] in ("gzip", "deflate", "zstd"):
            extra_hdrs["X-Fleet-Compression"] = single["compression"]["algorithm"]
        return {"ok": True, "task_id": task_id}, raw_out, extra_hdrs

    # Serialize payload data on each item
    webhook_raw_bytes: bytes | None = None
    webhook_raw_ct = "application/octet-stream"
    webhook_raw_headers: dict[str, str] = {}
    if len(items) == 1 and "_compressed_bytes" in items[0]:
        webhook_raw_bytes = items[0]["_compressed_bytes"]
        webhook_raw_ct = items[0]["content_type"]
        webhook_raw_headers = {
            "X-Fleet-Task-Id": str(task_id),
            "X-Fleet-Source-Url": str(items[0]["url"]),
            "X-Fleet-Source-Status": str(items[0]["http_status"]),
            "X-Fleet-Compression": str(items[0]["compression"]["algorithm"]),
        }

    for item in items:
        comp_bytes = item.pop("_compressed_bytes", None)
        if comp_bytes is None:
            continue
        if encoding == "utf8" and item["compression"]["algorithm"] == "none":
            item["data_encoding"] = "utf8"
            item["data"] = comp_bytes.decode("utf-8", errors="replace")
        else:
            item["data_encoding"] = "base64"
            item["data"] = base64.b64encode(comp_bytes).decode("ascii")

    envelope: dict[str, Any] = {
        "ok": True,
        "task_id": task_id,
        "worker": runtime_info(),
        "total_ms": round((time.perf_counter() - t_start) * 1000, 1),
        "count": len(items),
        "results": items,
    }
    if instruction.get("include_egress"):
        envelope["egress"] = fetch_egress()

    if mode in ("webhook", "both"):
        if webhook_format == "raw" and webhook_raw_bytes is not None:
            delivery_res = _deliver_webhook(webhook_raw_bytes, webhook_raw_ct, delivery, webhook_raw_headers)
        else:
            env_bytes = json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
            if delivery.get("compress_webhook_envelope"):
                env_bytes = gzip.compress(env_bytes, compresslevel=6)
                delivery_res = _deliver_webhook(
                    env_bytes, "application/json", delivery, {"Content-Encoding": "gzip"}
                )
            else:
                delivery_res = _deliver_webhook(env_bytes, "application/json; charset=utf-8", delivery)
        envelope["delivery"] = delivery_res

        if mode == "webhook":
            # Strip inline payload data when webhook-only to keep return response tiny
            for item in envelope["results"]:
                item.pop("data", None)

    return envelope, None, {}


def run_probe(target_url: str = DEFAULT_TARGET, no_egress: bool = False) -> dict[str, Any]:
    sample = [
        {
            "id": 1000000 + i,
            "title": f"Sample catalog item #{i}",
            "price": {"amount": f"{(i % 50) + 5}.00", "currencyCode": "EUR"},
            "favouriteCount": i % 30,
            "url": f"https://www.vinted.lt/items/{1000000 + i}",
        }
        for i in range(500)
    ]
    raw = json.dumps(sample, separators=(",", ":")).encode("utf-8")
    _, gz_meta = _compress_bytes(raw, {"algorithm": "gzip", "level": 9})
    comp_bench: dict[str, Any] = {
        "raw_bytes": len(raw),
        "gzip_bytes": gz_meta["output_bytes"],
        "gzip_ms": gz_meta["compress_ms"],
        "gzip_ratio": gz_meta["ratio"],
        "zstd_available": _stdlib_zstd is not None,
    }
    if _stdlib_zstd is not None:
        _, zs_meta = _compress_bytes(raw, {"algorithm": "zstd"})
        comp_bench.update(
            {
                "zstd_bytes": zs_meta["output_bytes"],
                "zstd_ms": zs_meta["compress_ms"],
                "zstd_ratio": zs_meta["ratio"],
            }
        )

    fetched = _http_fetch(
        {
            "url": target_url,
            "headers": {"Accept-Language": "lt-LT,lt;q=0.9,en;q=0.8"},
            "timeout_ms": 20000,
        }
    )
    if fetched["error"]:
        target_res = {
            "target": target_url,
            "http_status": 0,
            "latency_ms": fetched["latency_ms"],
            "classification": "NETWORK_ERROR",
            "error": fetched["error"],
        }
    else:
        text = fetched["body_bytes"].decode("utf-8", errors="replace")
        product_items = text.count("productItem")
        status = fetched["http_status"]
        cf_mitigated = fetched["headers"].get("cf-mitigated")
        if status == 200 and product_items > 0:
            classification = "OK_WITH_ITEMS"
        elif status == 200:
            classification = "SILENT_EMPTY_0_ITEMS"
        elif status == 429:
            classification = "HTTP_429"
        elif status == 403 and (cf_mitigated or "challenge" in text.lower()):
            classification = "CHALLENGE_403"
        elif status == 403:
            classification = "HTTP_403"
        else:
            classification = f"HTTP_{status}"
        target_res = {
            "target": target_url,
            "http_status": status,
            "latency_ms": fetched["latency_ms"],
            "wire_bytes": fetched["wire_bytes"],
            "text_length": len(text),
            "cf_mitigated": cf_mitigated,
            "server": fetched["headers"].get("server"),
            "product_items": product_items,
            "classification": classification,
        }

    return {
        "runtime": runtime_info(),
        "egress": None if no_egress else fetch_egress(),
        "compression": comp_bench,
        "target_probe": target_res,
    }


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "--execute-b64":
        raw_json = base64.b64decode(sys.argv[2]).decode("utf-8")
        res, _, _ = execute_instruction(json.loads(raw_json))
        print(json.dumps(res, indent=2))
    elif len(sys.argv) >= 2 and sys.argv[1] == "--execute-json":
        res, _, _ = execute_instruction(json.loads(sys.argv[2]))
        print(json.dumps(res, indent=2))
    else:
        target = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith("--") else DEFAULT_TARGET
        no_egress = "--no-egress" in sys.argv
        print(json.dumps(run_probe(target, no_egress=no_egress), indent=2))
