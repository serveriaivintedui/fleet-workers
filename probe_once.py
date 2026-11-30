#!/usr/bin/env python3
"""Stage 2 uniform probe script (pure Python stdlib, no external packages)."""

import gzip
import json
import os
import platform
import sys
import time
import urllib.error
import urllib.request

DEFAULT_TARGET = "https://www.vinted.lt/catalog?order=newest_first&page=1"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)


def fetch_egress() -> dict:
    req = urllib.request.Request(
        "https://ipwho.is/",
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="replace"))
        conn = data.get("connection") or {}
        return {
            "ip": data.get("ip"),
            "country": data.get("country_code") or data.get("country"),
            "city": data.get("city"),
            "asn": conn.get("asn"),
            "org": conn.get("org") or conn.get("isp"),
        }
    except Exception as exc:
        return {"error": str(exc)}


def benchmark_compression() -> dict:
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

    t0 = time.perf_counter()
    gz = gzip.compress(raw, compresslevel=9)
    gz_ms = round((time.perf_counter() - t0) * 1000, 2)

    result = {
        "raw_bytes": len(raw),
        "gzip_bytes": len(gz),
        "gzip_ms": gz_ms,
        "gzip_ratio": round(len(raw) / max(len(gz), 1), 2),
        "zstd_available": False,
    }

    try:
        from compression import zstd  # Python 3.14+ stdlib

        t1 = time.perf_counter()
        zs = zstd.compress(raw)
        zs_ms = round((time.perf_counter() - t1) * 1000, 2)
        result.update(
            {
                "zstd_available": True,
                "zstd_bytes": len(zs),
                "zstd_ms": zs_ms,
                "zstd_ratio": round(len(raw) / max(len(zs), 1), 2),
            }
        )
    except Exception:
        pass

    return result


def probe_target(target_url: str) -> dict:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Encoding": "gzip",
        "Accept-Language": "lt-LT,lt;q=0.9,en;q=0.8",
    }
    req = urllib.request.Request(target_url, headers=headers, method="GET")
    t0 = time.perf_counter()
    status = 0
    wire_bytes = 0
    raw_body = b""
    resp_headers = {}
    error_msg = None

    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            raw_body = resp.read()
            wire_bytes = len(raw_body)
    except urllib.error.HTTPError as exc:
        status = exc.code
        resp_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        try:
            raw_body = exc.read()
            wire_bytes = len(raw_body)
        except Exception:
            raw_body = b""
    except Exception as exc:
        error_msg = str(exc)

    latency_ms = round((time.perf_counter() - t0) * 1000, 1)

    if error_msg:
        return {
            "target": target_url,
            "http_status": 0,
            "latency_ms": latency_ms,
            "classification": "NETWORK_ERROR",
            "error": error_msg,
        }

    if resp_headers.get("content-encoding", "").lower() == "gzip" and raw_body:
        try:
            body_bytes = gzip.decompress(raw_body)
        except Exception:
            body_bytes = raw_body
    else:
        body_bytes = raw_body

    text = body_bytes.decode("utf-8", errors="replace")
    product_items = text.count("productItem")
    cf_mitigated = resp_headers.get("cf-mitigated")
    server = resp_headers.get("server")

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

    return {
        "target": target_url,
        "http_status": status,
        "latency_ms": latency_ms,
        "wire_bytes": wire_bytes,
        "text_length": len(text),
        "cf_mitigated": cf_mitigated,
        "server": server,
        "product_items": product_items,
        "classification": classification,
    }


def run_probe(target_url: str = DEFAULT_TARGET, no_egress: bool = False) -> dict:
    return {
        "runtime": {
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
        },
        "egress": None if no_egress else fetch_egress(),
        "compression": benchmark_compression(),
        "target_probe": probe_target(target_url),
    }


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_TARGET
    no_egress = "--no-egress" in sys.argv
    print(json.dumps(run_probe(target, no_egress=no_egress), indent=2))
