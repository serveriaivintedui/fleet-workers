#!/usr/bin/env python3
"""Universal Cloud Fleet Worker v2 HTTP Server (Python stdlib, port 7860 / $PORT)."""

import hmac
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from worker_core import DEFAULT_TARGET, execute_instruction, fetch_egress, run_probe, runtime_info

MAX_REQUEST_BODY_BYTES = 10 * 1024 * 1024  # 10 MB


class FleetWorkerHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send_bytes(self, code: int, body: bytes, content_type: str, extra_headers: dict[str, str] | None = None) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Fleet-Key, Authorization")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        self._send_bytes(code, body, "application/json; charset=utf-8")

    def _is_authorized(self, parsed_qs: dict[str, list[str]]) -> bool:
        expected = os.environ.get("FLEET_PROBE_KEY", "") or os.environ.get("FLEET_AUTH_KEY", "")
        if not expected:
            return False
        provided = self.headers.get("X-Fleet-Key", "")
        if not provided:
            auth = self.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                provided = auth[7:].strip()
        if not provided and "key" in parsed_qs:
            provided = (parsed_qs.get("key") or [""])[0]
        return bool(provided) and hmac.compare_digest(provided, expected)

    def log_message(self, fmt: str, *args) -> None:
        return

    def do_OPTIONS(self) -> None:
        self._send_bytes(204, b"", "text/plain")

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)

        if parsed.path in ("/", "/health"):
            self._send_json(200, {"ok": True, **runtime_info()})
            return

        if parsed.path == "/egress":
            if not self._is_authorized(qs):
                self._send_json(401, {"error": "unauthorized"})
                return
            self._send_json(200, {"ok": True, "worker": runtime_info(), "egress": fetch_egress()})
            return

        if parsed.path == "/probe":
            if not self._is_authorized(qs):
                self._send_json(401, {"error": "unauthorized"})
                return
            target = (qs.get("target") or [DEFAULT_TARGET])[0]
            no_egress = (qs.get("no_egress") or ["0"])[0] in ("1", "true", "yes")
            self._send_json(200, run_probe(target_url=target, no_egress=no_egress))
            return

        self._send_json(404, {"error": "not_found"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)

        if parsed.path not in ("/execute", "/task", "/crawl", "/fetch", "/"):
            self._send_json(404, {"error": "not_found"})
            return

        if not self._is_authorized(qs):
            self._send_json(401, {"error": "unauthorized"})
            return

        content_len = int(self.headers.get("Content-Length", "0") or "0")
        if content_len <= 0 or content_len > MAX_REQUEST_BODY_BYTES:
            self._send_json(400, {"error": "invalid_content_length"})
            return

        raw_body = self.rfile.read(content_len)
        try:
            instruction = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            self._send_json(400, {"error": f"invalid_json: {exc}"})
            return

        if not isinstance(instruction, dict):
            self._send_json(400, {"error": "instruction_must_be_json_object"})
            return

        try:
            result, raw_binary, extra_headers = execute_instruction(instruction)
            if raw_binary is not None:
                ct = extra_headers.pop("Content-Type", "application/octet-stream")
                self._send_bytes(200, raw_binary, ct, extra_headers)
            else:
                self._send_json(200, result)
        except Exception as exc:
            self._send_json(500, {"ok": False, "error": str(exc)})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "7860"))
    server = ThreadingHTTPServer(("0.0.0.0", port), FleetWorkerHandler)
    print(f"Fleet Worker v2 listening on 0.0.0.0:{port}", flush=True)
    server.serve_forever()
