"""SCG Agentic CRM HTTP server (stdlib ThreadingHTTPServer on 127.0.0.1:8787).

Exposes:
- POST /v1/ingest/{lead-magnet,ai-waitlist,quote-lead,video-submission,stripe-event,resend-event}
  (Bearer token or HMAC-SHA256 X-SCG-Signature verified)
- REST /v1/ra/{contacts,deals,orders,events,email_deliveries,ab_variants}[/{id}]
  (React-Admin friendly JSON responses with Content-Range + X-Total-Count)
- GET  /v1/analytics/revenue-by-video
- GET  /v1/analytics/funnel-health
- GET  /v1/health
- Static bundle from scg_agentic_crm/dist/ on /
"""

from __future__ import annotations

import hashlib
import hmac
import json
import mimetypes
import sys
import traceback
from datetime import date, datetime
from decimal import Decimal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from crm_config import load_config, redact_secrets
from crm_db import (
    RA_TABLES,
    connect,
    enqueue_dlq,
    ensure_schema,
    funnel_health,
    ra_create,
    ra_delete,
    ra_get_one,
    ra_list,
    ra_update,
    revenue_by_video,
)
from crm_ingest import ingest_event

INGEST_ROUTES = {
    "lead-magnet",
    "ai-waitlist",
    "quote-lead",
    "video-submission",
    "stripe-event",
    "resend-event",
}


def _json_default(obj: Any) -> Any:
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return float(obj)
    return str(obj)


def verify_ingest_auth(headers, raw_body: bytes, cfg: dict[str, Any]) -> bool:
    """Verify either Bearer token or HMAC-SHA256 signature (constant-time compare)."""
    ingest_token = str(cfg.get("ingest_token") or "")
    hmac_secret = str(cfg.get("hmac_secret") or "")

    auth_header = headers.get("Authorization", "")
    if auth_header.startswith("Bearer ") and ingest_token:
        supplied = auth_header[len("Bearer "):].strip()
        if hmac.compare_digest(supplied, ingest_token):
            return True

    sig_header = headers.get("X-SCG-Signature", "").strip()
    if sig_header and hmac_secret:
        sig_hex = sig_header.split("=", 1)[-1].strip()
        expected = hmac.new(hmac_secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
        if hmac.compare_digest(sig_hex, expected):
            return True

    return False


def make_handler(cfg: dict[str, Any]):
    dist_dir: Path = Path(cfg["dist_dir"]).resolve()

    class CrmHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args) -> None:
            # Keep logs concise and never print headers/bodies
            sys.stderr.write(f"[scg_crm] {self.command} {self.path} -> {format % args}\n")

        def _send_json(self, code: int, payload: Any, extra_headers: dict[str, str] | None = None) -> None:
            body = json.dumps(payload, default=_json_default).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-SCG-Signature, Range")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
            self.send_header("Access-Control-Expose-Headers", "Content-Range, X-Total-Count")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _read_body(self) -> bytes:
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0:
                return b""
            if length > 5 * 1024 * 1024:
                raise ValueError("Request body too large")
            return self.rfile.read(length)

        def _serve_static(self, req_path: str) -> None:
            if not dist_dir.is_dir():
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"ok": False, "error": "Frontend dist/ not built yet"},
                )
                return
            rel = unquote(req_path.lstrip("/"))
            target = (dist_dir / rel).resolve()
            # Prevent path traversal outside dist_dir
            if dist_dir not in target.parents and target != dist_dir:
                self._send_json(HTTPStatus.FORBIDDEN, {"ok": False, "error": "Forbidden"})
                return
            if target.is_dir() or not target.is_file():
                target = dist_dir / "index.html"
            if not target.is_file():
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "index.html missing"})
                return
            mime_type, _ = mimetypes.guess_type(str(target))
            body = target.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", mime_type or "application/octet-stream")
            self.send_header("Content-Length", str(len(body)))
            if target.name == "index.html":
                self.send_header("Cache-Control", "no-store")
            else:
                self.send_header("Cache-Control", "public, max-age=3600")
            self.end_headers()
            self.wfile.write(body)

        def do_OPTIONS(self) -> None:
            self.send_response(HTTPStatus.NO_CONTENT)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-SCG-Signature, Range")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path == "/v1/health":
                try:
                    with connect(cfg) as conn:
                        with conn.cursor() as cur:
                            cur.execute("SELECT 1 AS ok")
                            _ = cur.fetchone()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "service": "scg_agentic_crm",
                            "db": "ok",
                            "dist_ready": (dist_dir / "index.html").is_file(),
                        },
                    )
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.INTERNAL_SERVER_ERROR,
                        {"ok": False, "db": "error", "error": redact_secrets(str(exc), cfg)},
                    )
                return

            if path == "/v1/analytics/revenue-by-video":
                try:
                    with connect(cfg) as conn:
                        rows = revenue_by_video(conn)
                    self._send_json(HTTPStatus.OK, {"ok": True, "rows": rows})
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": redact_secrets(str(exc), cfg)})
                return

            if path == "/v1/analytics/funnel-health":
                try:
                    with connect(cfg) as conn:
                        data = funnel_health(conn)
                    self._send_json(HTTPStatus.OK, {"ok": True, **data})
                except Exception as exc:
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": redact_secrets(str(exc), cfg)})
                return

            if path.startswith("/v1/ra/"):
                self._handle_ra_get(path, qs)
                return

            self._serve_static(path)

        def _handle_ra_get(self, path: str, qs: dict[str, list[str]]) -> None:
            parts = [p for p in path[len("/v1/ra/"):].split("/") if p]
            if not parts or parts[0] not in RA_TABLES:
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown resource"})
                return
            resource = parts[0]
            try:
                with connect(cfg) as conn:
                    if len(parts) >= 2:
                        rec = ra_get_one(conn, resource, unquote(parts[1]))
                        if not rec:
                            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})
                            return
                        self._send_json(HTTPStatus.OK, rec)
                        return

                    start = int((qs.get("_start") or ["0"])[0])
                    end = int((qs.get("_end") or ["25"])[0])
                    sort_field = (qs.get("_sort") or [None])[0]
                    sort_order = (qs.get("_order") or ["DESC"])[0]
                    filters: dict[str, Any] = {}
                    for k, vals in qs.items():
                        if k.startswith("_") or not vals:
                            continue
                        filters[k] = vals[0]
                    rows, total = ra_list(
                        conn,
                        resource,
                        start=start,
                        end=end,
                        sort_field=sort_field,
                        sort_order=sort_order,
                        filters=filters,
                    )
                    end_idx = max(start, min(end - 1, total - 1)) if total > 0 else 0
                    self._send_json(
                        HTTPStatus.OK,
                        rows,
                        extra_headers={
                            "X-Total-Count": str(total),
                            "Content-Range": f"{resource} {start}-{end_idx}/{total}",
                        },
                    )
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": redact_secrets(str(exc), cfg)})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path.startswith("/v1/ingest/"):
                route = path[len("/v1/ingest/"):].strip("/")
                if route not in INGEST_ROUTES:
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown ingest route"})
                    return
                try:
                    raw = self._read_body()
                except ValueError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
                    return
                if not verify_ingest_auth(self.headers, raw, cfg):
                    self._send_json(HTTPStatus.UNAUTHORIZED, {"ok": False, "error": "Invalid signature or token"})
                    return
                try:
                    payload = json.loads(raw.decode("utf-8") or "{}")
                    if not isinstance(payload, dict):
                        raise ValueError("JSON object required")
                except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": f"Invalid JSON: {exc}"})
                    return

                try:
                    with connect(cfg) as conn:
                        res = ingest_event(conn, route, payload, source="http")
                        conn.commit()
                    self._send_json(HTTPStatus.OK, {"ok": True, **res})
                except Exception as exc:
                    err_txt = redact_secrets(f"{exc}\n{traceback.format_exc(limit=3)}", cfg)
                    try:
                        with connect(cfg) as conn:
                            enqueue_dlq(
                                conn,
                                event_id=f"http_{route}_{hashlib.sha256(raw).hexdigest()[:16]}",
                                event_type=route,
                                payload=payload,
                                error=err_txt,
                            )
                            conn.commit()
                    except Exception:
                        pass
                    self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": redact_secrets(str(exc), cfg)})
                return

            if path.startswith("/v1/ra/"):
                parts = [p for p in path[len("/v1/ra/"):].split("/") if p]
                if not parts or parts[0] not in RA_TABLES:
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown resource"})
                    return
                try:
                    data = json.loads(self._read_body().decode("utf-8") or "{}")
                    with connect(cfg) as conn:
                        created = ra_create(conn, parts[0], data)
                    self._send_json(HTTPStatus.CREATED, created)
                except PermissionError as exc:
                    self._send_json(HTTPStatus.FORBIDDEN, {"ok": False, "error": str(exc)})
                except Exception as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": redact_secrets(str(exc), cfg)})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})

        def _handle_ra_update(self) -> None:
            path = urlparse(self.path).path
            if not path.startswith("/v1/ra/"):
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})
                return
            parts = [p for p in path[len("/v1/ra/"):].split("/") if p]
            if len(parts) < 2 or parts[0] not in RA_TABLES:
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown resource"})
                return
            try:
                data = json.loads(self._read_body().decode("utf-8") or "{}")
                with connect(cfg) as conn:
                    updated = ra_update(conn, parts[0], unquote(parts[1]), data)
                if not updated:
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})
                    return
                self._send_json(HTTPStatus.OK, updated)
            except PermissionError as exc:
                self._send_json(HTTPStatus.FORBIDDEN, {"ok": False, "error": str(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": redact_secrets(str(exc), cfg)})

        def do_PUT(self) -> None:
            self._handle_ra_update()

        def do_PATCH(self) -> None:
            self._handle_ra_update()

        def do_DELETE(self) -> None:
            path = urlparse(self.path).path
            if not path.startswith("/v1/ra/"):
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})
                return
            parts = [p for p in path[len("/v1/ra/"):].split("/") if p]
            if len(parts) < 2 or parts[0] not in RA_TABLES:
                self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown resource"})
                return
            try:
                with connect(cfg) as conn:
                    deleted = ra_delete(conn, parts[0], unquote(parts[1]))
                if not deleted:
                    self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})
                    return
                self._send_json(HTTPStatus.OK, deleted)
            except PermissionError as exc:
                self._send_json(HTTPStatus.FORBIDDEN, {"ok": False, "error": str(exc)})
            except Exception as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": redact_secrets(str(exc), cfg)})

    return CrmHandler


def create_server(cfg: dict[str, Any] | None = None, host: str | None = None, port: int | None = None) -> ThreadingHTTPServer:
    resolved = cfg or load_config()
    bind_host = host if host is not None else resolved["bind_host"]
    bind_port = port if port is not None else resolved["bind_port"]
    return ThreadingHTTPServer((bind_host, bind_port), make_handler(resolved))


def main() -> int:
    cfg = load_config()
    with connect(cfg) as conn:
        ensure_schema(conn)
    srv = create_server(cfg)
    print(f"SCG Agentic CRM listening on http://{cfg['bind_host']}:{cfg['bind_port']}", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
