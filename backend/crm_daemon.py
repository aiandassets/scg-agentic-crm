"""SCG Agentic CRM self-healing daemon & 3-lane Resend drip scheduler.

CLI:
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --once [--dry-run]
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --seed-legacy
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --replay-resend
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --test-email you@example.com
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from crm_config import build_unsubscribe_url, load_config, load_sku_catalog, redact_secrets
from crm_db import (
    CRM_STEP_TO_LEGACY_STEP,
    bump_dlq_attempt,
    connect,
    email_has_paid_order,
    enqueue_dlq,
    ensure_schema,
    fetch_dlq_due,
    funnel_health,
    increment_variant_send,
    record_health_check,
    replay_resend_events,
    resolve_dlq,
    seed_legacy_state,
    select_ab_variant,
)
from crm_ingest import ingest_event
from crm_templates import DRIP_STEPS, owns_any_ai_stack, render_email

MARKER_MAP: dict[str, str] = {
    "[SEALCOAT_LEAD_MAGNET]": "lead-magnet",
    "[SEALCOAT_AI_WAITLIST]": "ai-waitlist",
    "[SEALCOAT_QUOTE_LEAD]": "quote-lead",
    "[SEALCOAT_VIDEO_SUBMISSION]": "video-submission",
    "[SEALCOAT_ABANDONED_CHECKOUT]": "abandoned-checkout",
    "[SEALCOAT_RESEND_EVENT]": "resend-event",
    "[SEALCOAT_UNSUBSCRIBE]": "unsubscribe",
    "SCG_STRIPE_FULFILLMENT_EVENT:": "stripe-event",
}

LOGS_DIR = Path(__file__).resolve().parent.parent / "logs"
ALERT_RATE_LIMIT_FILE = LOGS_DIR / ".last_alert_ts"
LEGACY_SEED_MARKER = LOGS_DIR / ".legacy_seeded_v1"
REPLY_TO_EMAIL = "info@thesealcoatguru.com"
RETRY_BACKOFF_MINUTES = (5, 30, 120)
MAX_RETRIES = 3
TRANSIENT_HTTP_CODES = {429, 500, 502, 503, 504}


def parse_marker_lines(raw_text: str) -> list[tuple[str, dict[str, Any]]]:
    """Extract all recognized CRM marker JSON objects from Vercel JSONL or raw logs."""
    found: list[tuple[str, dict[str, Any]]] = []
    decoder = json.JSONDecoder()

    def scan_text(text: str) -> None:
        for marker, ev_type in MARKER_MAP.items():
            pos = 0
            while True:
                idx = text.find(marker, pos)
                if idx == -1:
                    break
                start = text.find("{", idx + len(marker))
                if start == -1:
                    break
                try:
                    obj, end = decoder.raw_decode(text, start)
                    if isinstance(obj, dict):
                        found.append((ev_type, obj))
                    pos = end
                except json.JSONDecodeError:
                    pos = idx + len(marker)

    for line in (raw_text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            wrapper = json.loads(line)
            if isinstance(wrapper, dict):
                candidates: list[str] = []
                data_obj = wrapper.get("data")
                sources = (data_obj, wrapper) if isinstance(data_obj, dict) else (wrapper,)
                for src in sources:
                    for field in ("message", "text", "log", "stdout"):
                        val = src.get(field)
                        if isinstance(val, str) and val:
                            candidates.append(val)
                if candidates:
                    for text in candidates:
                        scan_text(text)
                    continue
        except json.JSONDecodeError:
            pass
        scan_text(line)
    return found


DEFAULT_CLOUD_EVENTS_URL = "https://thesealcoatguru.com/api/cloud-events"


def pull_neon_cloud_events(cfg: dict[str, Any], *, limit: int = 100) -> tuple[list[dict[str, Any]], str | None]:
    token = str(cfg.get("cloud_drain_token") or "").strip()
    if not token:
        return [], "missing_cloud_drain_token"
    base_url = str(cfg.get("cloud_events_url") or DEFAULT_CLOUD_EVENTS_URL).strip()
    sep = "&" if "?" in base_url else "?"
    url = f"{base_url}{sep}limit={int(limit)}"
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "SCG-Agentic-CRM/1.0",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            parsed = json.loads(resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="ignore")[:300]
        return [], redact_secrets(f"HTTP {exc.code}: {err_body}".strip(), cfg)
    except Exception as exc:
        return [], redact_secrets(str(exc), cfg)
    if not isinstance(parsed, dict) or parsed.get("ok") is False or not isinstance(parsed.get("events"), list):
        return [], redact_secrets("invalid_cloud_events_response", cfg)
    events: list[dict[str, Any]] = []
    for item in parsed["events"]:
        if isinstance(item, dict):
            events.append({
                "event_id": str(item.get("event_id") or "").strip(),
                "event_type": str(item.get("event_type") or "").strip(),
                "payload": item.get("payload"),
            })
    return events, None


def ack_neon_cloud_events(cfg: dict[str, Any], event_ids: list[str]) -> tuple[int, str | None]:
    ids = [str(eid).strip() for eid in (event_ids or []) if str(eid or "").strip()]
    if not ids:
        return 0, None
    token = str(cfg.get("cloud_drain_token") or "").strip()
    if not token:
        return 0, "missing_cloud_drain_token"
    url = str(cfg.get("cloud_events_url") or DEFAULT_CLOUD_EVENTS_URL).strip()
    req = urllib.request.Request(
        url,
        data=json.dumps({"ack_ids": ids}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "SCG-Agentic-CRM/1.0",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            parsed = json.loads(resp.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="ignore")[:300]
        return 0, redact_secrets(f"HTTP {exc.code}: {err_body}".strip(), cfg)
    except Exception as exc:
        return 0, redact_secrets(str(exc), cfg)
    if not isinstance(parsed, dict) or parsed.get("ok") is False:
        return 0, redact_secrets("invalid_cloud_events_ack_response", cfg)
    return int(parsed.get("acked") or 0), None


def pull_vercel_logs(cfg: dict[str, Any], *, since: str = "2h", limit: int = 1000) -> tuple[list[tuple[str, dict[str, Any]]], str | None]:
    cwd = Path(cfg["studio_root"]) / "web_hub"
    if not cwd.is_dir():
        return [], f"web_hub directory missing: {cwd}"
    env = os.environ.copy()
    env["PATH"] = "/Users/premiumpin/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
    cmd = ["/Users/premiumpin/.local/bin/npx", "--yes", "vercel", "logs", "--since", since, "--limit", str(limit), "--json"]
    try:
        proc = subprocess.run(cmd, cwd=str(cwd), env=env, capture_output=True, text=True, timeout=60)
    except Exception as exc:
        return [], redact_secrets(str(exc), cfg)
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()[:400]
        return [], redact_secrets(err, cfg)
    return parse_marker_lines(proc.stdout + "\n" + proc.stderr), None


def _stripe_get(url: str, key: str) -> dict[str, Any]:
    req = urllib.request.Request(
        url,
        headers={"Authorization": f"Bearer {key}", "User-Agent": "SCG-Agentic-CRM/1.0"},
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _resolve_session_products(sess: dict[str, Any], items_data: list[dict[str, Any]], by_price_id: dict[str, str]) -> list[str]:
    """Resolve canonical product SKUs from BOTH line_items (preserving bumps) and session metadata."""
    keys: list[str] = []
    seen: set[str] = set()

    def _add(raw: Any) -> None:
        val = str(raw or "").strip()
        if val and val not in seen:
            seen.add(val)
            keys.append(val)

    for li in items_data:
        if not isinstance(li, dict):
            continue
        price = li.get("price") or {}
        price_id = str(price.get("id") or "").strip()
        p_meta = price.get("metadata") or {}
        prod = price.get("product") if isinstance(price.get("product"), dict) else {}
        prod_meta = prod.get("metadata") or {}
        if price_id in by_price_id:
            _add(by_price_id[price_id])
        elif p_meta.get("scg_sku"):
            _add(p_meta["scg_sku"])
        elif p_meta.get("sku"):
            _add(p_meta["sku"])
        elif prod_meta.get("scg_sku"):
            _add(prod_meta["scg_sku"])
        elif prod_meta.get("sku"):
            _add(prod_meta["sku"])
        elif li.get("description"):
            _add(str(li["description"])[:80])

    meta = sess.get("metadata") or {}
    if meta.get("sku"):
        _add(meta["sku"])
    if meta.get("product_key"):
        _add(meta["product_key"])
    return keys


def reconcile_stripe_sessions(conn, cfg: dict[str, Any], *, limit: int = 50, dry_run: bool = False) -> dict[str, Any]:
    key = str(cfg.get("stripe_restricted_key") or "").strip()
    if not key:
        return {"skipped": True, "reason": "missing_stripe_restricted_key", "processed": 0}
    try:
        data = _stripe_get(f"https://api.stripe.com/v1/checkout/sessions?limit={int(limit)}", key)
    except Exception as exc:
        return {"skipped": False, "error": redact_secrets(str(exc), cfg), "processed": 0}

    studio_root = Path(cfg["studio_root"]) if cfg.get("studio_root") else None
    by_price_id = load_sku_catalog(studio_root)["by_price_id"]
    processed = 0
    for sess in data.get("data") or []:
        if not isinstance(sess, dict):
            continue
        sess_id = str(sess.get("id") or "")
        cust = sess.get("customer_details") or {}
        email = str(sess.get("customer_email") or cust.get("email") or "").strip().lower()
        if not sess_id or not email:
            continue
        meta = sess.get("metadata") or {}
        payment_status = str(sess.get("payment_status") or "").lower()
        sess_status = str(sess.get("status") or "").lower()
        if payment_status in ("paid", "no_payment_required"):
            norm_status = "paid"
        elif sess_status == "expired":
            norm_status = "expired"
        else:
            norm_status = "open"

        # Always fetch line_items (even when metadata.sku is set) so order bumps are never dropped.
        items_data: list[dict[str, Any]] = []
        if not dry_run:
            try:
                items_resp = _stripe_get(f"https://api.stripe.com/v1/checkout/sessions/{sess_id}/line_items?limit=25", key)
                items_data = items_resp.get("data") or []
            except Exception:
                items_data = []

        product_keys = _resolve_session_products(sess, items_data, by_price_id)
        recovery_url = (
            sess.get("url")
            if norm_status == "open"
            else ((sess.get("after_expiration") or {}).get("recovery") or {}).get("url")
        )
        payload = {
            "stripe_session_id": sess_id,
            "email": email,
            "name": cust.get("name"),
            "product_keys": product_keys,
            "amount_cents": int(sess.get("amount_total") or 0),
            "mode": sess.get("mode") or "payment",
            "subscription_id": sess.get("subscription"),
            "status": norm_status,
            "livemode": sess.get("livemode"),
            "utm_source": meta.get("utm_source"),
            "utm_campaign": meta.get("utm_campaign"),
            "video_id": meta.get("video_id") or meta.get("v"),
            "recovery_url": recovery_url,
            "event_type": "checkout.session.expired" if norm_status == "expired" else ("checkout.session.completed" if norm_status == "paid" else ""),
        }
        if not dry_run:
            ingest_event(conn, "stripe-event", payload, source="stripe_reconcile", studio_root=studio_root)
        processed += 1
    return {"skipped": False, "processed": processed}


def send_via_resend(
    cfg: dict[str, Any],
    *,
    to_email: str,
    subject: str,
    text_body: str,
    html_body: str,
    tags: list[dict[str, str]] | None = None,
    idempotency_key: str | None = None,
    unsubscribe_url: str | None = None,
) -> tuple[bool, int, str | None, str | None]:
    """Send email through Resend API with Reply-To + RFC 8058 One-Click Unsubscribe."""
    api_key = str(cfg.get("resend_api_key") or "").strip()
    if not api_key:
        return False, 0, None, "missing_resend_api_key"
    unsub_url = unsubscribe_url or build_unsubscribe_url(to_email, str(cfg.get("unsubscribe_secret") or ""))
    body: dict[str, Any] = {
        "from": cfg["resend_from"],
        "to": [to_email],
        "reply_to": REPLY_TO_EMAIL,
        "subject": subject,
        "text": text_body,
        "html": html_body,
    }
    if unsub_url:
        body["headers"] = {
            "List-Unsubscribe": f"<{unsub_url}>",
            "List-Unsubscribe-Post": "List-Unsubscribe=One-Click",
        }
    if tags:
        body["tags"] = tags
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "User-Agent": "TheSealcoatGuru-Mailer/1.0",
    }
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key[:200]
    req = urllib.request.Request(
        "https://api.resend.com/emails",
        data=json.dumps(body).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            parsed = json.loads(resp.read().decode("utf-8") or "{}")
            return True, resp.status, str(parsed.get("id") or "") or None, None
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="ignore")[:300]
        return False, exc.code, None, redact_secrets(err_body, cfg)
    except Exception as exc:
        return False, 503, None, redact_secrets(str(exc), cfg)


def _eligible_lanes_for_contact(contact: dict[str, Any]) -> list[tuple[str, str | None, str | None]]:
    """Return list of (lane, sku_hint, recovery_url) tuples eligible for a contact."""
    if contact.get("unsubscribed") or contact.get("bounced") or contact.get("complained"):
        return []
    role = str(contact.get("role") or "").lower()
    tags = set(contact.get("tags") or [])
    owned = contact.get("owned_products") or []
    lanes: list[tuple[str, str | None, str | None]] = []
    if role == "homeowner" and "commercial_pm" not in tags and "service:commercial_parking_lot" not in tags and "service:parking_lot_striping" not in tags:
        lanes.append(("homeowner", None, None))
    elif role == "contractor":
        lanes.append(("contractor", None, None))
    if "ai_waitlist" in tags and not owns_any_ai_stack(owned):
        sku_hint = next((t.split(":", 1)[1] for t in sorted(tags) if t.startswith("sku:SCG-")), None)
        lanes.append(("ai_vsl", sku_hint, None))
    return lanes


def _is_step_already_sent(existing_keys: set[str], idem: str, email: str, step_id: str) -> bool:
    if idem in existing_keys:
        return True
    clean = email.strip().lower()
    if f"legacy:{clean}:{step_id}" in existing_keys:
        return True
    legacy_sid = CRM_STEP_TO_LEGACY_STEP.get(step_id)
    return bool(legacy_sid and f"legacy:{clean}:{legacy_sid}" in existing_keys)


@contextlib.contextmanager
def _savepoint(conn, name: str = "sp_ingest"):
    """Isolate one event inside a Postgres SAVEPOINT so failures never poison the transaction."""
    with conn.cursor() as cur:
        cur.execute(f"SAVEPOINT {name}")
    try:
        yield
    except Exception:
        with conn.cursor() as cur:
            cur.execute(f"ROLLBACK TO SAVEPOINT {name}")
            cur.execute(f"RELEASE SAVEPOINT {name}")
        raise
    else:
        with conn.cursor() as cur:
            cur.execute(f"RELEASE SAVEPOINT {name}")


def _dlq_event_id(ev_type: str, payload: dict[str, Any]) -> str:
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:32]
    return f"vercel_{ev_type}_{digest}"


def _record_delivery_outcome(
    conn,
    item: dict[str, Any],
    *,
    ok: bool,
    status: int,
    resend_id: str | None,
    err: str | None,
    now: datetime,
    stats: dict[str, Any],
) -> None:
    is_retry = item["mode"] == "retry"
    if ok:
        new_status, rc, next_at, last_err = "sent", int(item.get("retry_count") or 0), None, None
        stats["sent"] += 1
    else:
        rc = int(item.get("retry_count") or 0) + 1
        if status in TRANSIENT_HTTP_CODES and rc < MAX_RETRIES:
            new_status = "retry"
            next_at = now + timedelta(minutes=RETRY_BACKOFF_MINUTES[min(rc - 1, len(RETRY_BACKOFF_MINUTES) - 1)])
            stats["retried"] += 1
        else:
            new_status, next_at = "failed", None
        last_err = err
    with conn.cursor() as cur:
        if is_retry:
            cur.execute(
                """
                UPDATE email_deliveries
                SET status=%s, resend_email_id=COALESCE(%s, resend_email_id),
                    sent_at=CASE WHEN %s='sent' THEN NOW() ELSE sent_at END,
                    retry_count=%s, next_retry_at=%s, last_error=%s
                WHERE id=%s
                """,
                (new_status, resend_id, new_status, rc, next_at, last_err, item["row_id"]),
            )
        else:
            cur.execute(
                """
                INSERT INTO email_deliveries (
                    idempotency_key, contact_id, email, lane, step_id, variant_id, subject,
                    resend_email_id, status, sent_at, retry_count, next_retry_at, last_error
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, CASE WHEN %s='sent' THEN NOW() ELSE NULL END, %s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                """,
                (
                    item["idempotency_key"], item["contact_id"], item["email"], item["lane"], item["step_id"],
                    item["variant_id"], item["subject"], resend_id, new_status, new_status, rc, next_at, last_err,
                ),
            )
    if ok:
        increment_variant_send(conn, item["lane"], item["step_id"], item["variant_id"])


def run_drip_scheduler(conn, cfg: dict[str, Any], *, dry_run: bool = False, max_sends: int = 25, commit_each: bool = True) -> dict[str, Any]:
    """Queue and send due 3-lane emails + abandoned checkout recovery (open + expired)."""
    stats = {"planned": 0, "sent": 0, "retried": 0, "skipped_no_resend_key": False, "cancelled_paid": 0}
    if not str(cfg.get("resend_api_key") or "").strip() and not dry_run:
        stats["skipped_no_resend_key"] = True
        return stats

    now = datetime.now(timezone.utc)
    unsub_secret = str(cfg.get("unsubscribe_secret") or "")
    due_items: list[dict[str, Any]] = []

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT ed.*, c.name AS contact_name, c.why_motivation, c.owned_products, c.tags AS contact_tags
            FROM email_deliveries ed
            JOIN contacts c ON c.id = ed.contact_id
            WHERE ed.status = 'retry'
              AND ed.retry_count < %s
              AND (ed.next_retry_at IS NULL OR ed.next_retry_at <= NOW())
              AND NOT (c.unsubscribed OR c.bounced OR c.complained)
            ORDER BY ed.id ASC LIMIT %s
            """,
            (MAX_RETRIES, max_sends),
        )
        retry_rows = [dict(r) for r in cur.fetchall()]
        cur.execute(
            """
            SELECT o.*, c.id AS cid, c.name AS contact_name, c.why_motivation,
                   c.owned_products, c.unsubscribed, c.bounced, c.complained
            FROM orders o JOIN contacts c ON c.id = o.contact_id
            WHERE o.status IN ('open', 'expired')
              AND o.stripe_session_id NOT LIKE 'test_%%' AND o.stripe_session_id NOT LIKE 'cs_test_%%'
              AND NOT (c.unsubscribed OR c.bounced OR c.complained)
            ORDER BY o.created_at ASC LIMIT 200
            """
        )
        ab_orders = [dict(r) for r in cur.fetchall()]
        recovery_by_sid = {o["stripe_session_id"]: o.get("recovery_url") for o in ab_orders if o.get("recovery_url")}
        sku_by_sid = {o["stripe_session_id"]: (o["product_keys"][0] if o.get("product_keys") else "blueprint_29") for o in ab_orders}
        cur.execute("SELECT DISTINCT contact_id, step_id FROM email_deliveries WHERE lane = 'abandoned_checkout' AND created_at >= NOW() - INTERVAL '7 days'")
        recent_ab_steps = {(r["contact_id"], r["step_id"]) for r in cur.fetchall()}
        ab_idem_candidates = [f"ab:{o['stripe_session_id']}:{s.step_id}" for o in ab_orders for s in DRIP_STEPS if s.lane == "abandoned_checkout"]
        ab_existing_keys: set[str] = set()
        if ab_idem_candidates:
            cur.execute("SELECT idempotency_key FROM email_deliveries WHERE idempotency_key = ANY(%s)", (ab_idem_candidates,))
            ab_existing_keys = {r["idempotency_key"] for r in cur.fetchall()}

    for row in retry_rows:
        sid = row["idempotency_key"].split(":", 2)[1] if (row["lane"] == "abandoned_checkout" and row["idempotency_key"].startswith("ab:")) else ""
        sku = sku_by_sid.get(sid, "blueprint_29") if sid else next((t.split(":", 1)[1] for t in sorted(row.get("contact_tags") or []) if str(t).startswith("sku:SCG-")), None)
        due_items.append({
            "mode": "retry", "row_id": row["id"], "retry_count": int(row["retry_count"] or 0),
            "idempotency_key": row["idempotency_key"], "contact_id": row["contact_id"], "email": row["email"],
            "contact_name": row.get("contact_name"), "why_motivation": row.get("why_motivation"),
            "owned_products": row.get("owned_products") or [], "lane": row["lane"], "step_id": row["step_id"],
            "variant_id": row["variant_id"], "subject": row["subject"], "sku": sku,
            "recovery_url": recovery_by_sid.get(sid) if sid else None,
        })

    ab_steps = [s for s in DRIP_STEPS if s.lane == "abandoned_checkout"]
    for order in ab_orders:
        pkeys = order.get("product_keys") or []
        if email_has_paid_order(conn, order["email"], pkeys if pkeys else None):
            stats["cancelled_paid"] += 1
            continue
        age_hours = (now - order["created_at"]).total_seconds() / 3600.0
        for step in ab_steps:
            idem = f"ab:{order['stripe_session_id']}:{step.step_id}"
            cd_key = (order["cid"], step.step_id)
            if idem in ab_existing_keys or cd_key in recent_ab_steps or age_hours < step.delay_hours:
                continue
            due_items.append({
                "mode": "new", "idempotency_key": idem, "contact_id": order["cid"], "email": order["email"],
                "contact_name": order.get("contact_name"), "why_motivation": order.get("why_motivation"),
                "owned_products": order.get("owned_products") or [], "lane": "abandoned_checkout",
                "step_id": step.step_id, "sku": pkeys[0] if pkeys else "blueprint_29", "recovery_url": order.get("recovery_url"),
            })
            ab_existing_keys.add(idem)
            recent_ab_steps.add(cd_key)
            break

    steps_by_lane: dict[str, list[Any]] = {}
    for s in DRIP_STEPS:
        if s.lane != "abandoned_checkout":
            steps_by_lane.setdefault(s.lane, []).append(s)
    last_id = 0
    while len(due_items) < max_sends:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM contacts WHERE NOT (unsubscribed OR bounced OR complained) AND id > %s ORDER BY id ASC LIMIT 500",
                (last_id,),
            )
            batch = [dict(r) for r in cur.fetchall()]
            if not batch:
                break
            last_id = int(batch[-1]["id"])
            batch_cids = [int(c["id"]) for c in batch]
            batch_emails = [str(c["email"]).strip().lower() for c in batch if c.get("email")]
            cur.execute(
                "SELECT idempotency_key FROM email_deliveries WHERE contact_id = ANY(%s) OR lower(email) = ANY(%s)",
                (batch_cids, batch_emails),
            )
            batch_keys = {r["idempotency_key"] for r in cur.fetchall()}
        for contact in batch:
            age_hours = (now - contact["created_at"]).total_seconds() / 3600.0
            for lane, sku_hint, rec_url in _eligible_lanes_for_contact(contact):
                for step in steps_by_lane.get(lane, []):
                    idem = f"{lane}:{contact['id']}:{step.step_id}"
                    if age_hours < step.delay_hours or _is_step_already_sent(batch_keys, idem, contact["email"], step.step_id):
                        continue
                    due_items.append({
                        "mode": "new", "idempotency_key": idem, "contact_id": contact["id"], "email": contact["email"],
                        "contact_name": contact.get("name"), "why_motivation": contact.get("why_motivation"),
                        "owned_products": contact.get("owned_products") or [], "lane": lane, "step_id": step.step_id,
                        "sku": sku_hint, "recovery_url": rec_url,
                    })
                    batch_keys.add(idem)
                    break
            if len(due_items) >= max_sends:
                break

    for item in due_items[:max_sends]:
        stats["planned"] += 1
        if item["mode"] == "new":
            variant = select_ab_variant(conn, item["lane"], item["step_id"])
            item["variant_id"], item["subject"] = variant["variant_id"], variant["subject"]
        unsub_url = build_unsubscribe_url(item["email"], unsub_secret)
        rendered = render_email(
            lane=item["lane"], step_id=item["step_id"], subject=item["subject"],
            contact_name=item.get("contact_name"), why_motivation=item.get("why_motivation"),
            owned_products=item.get("owned_products") or [], sku=item.get("sku"),
            recovery_url=item.get("recovery_url"), unsubscribe_url=unsub_url,
        )
        if dry_run:
            continue
        ok, status, resend_id, err = send_via_resend(
            cfg, to_email=item["email"], subject=rendered["subject"], text_body=rendered["text"], html_body=rendered["html"],
            tags=[{"name": "lane", "value": item["lane"]}, {"name": "step_id", "value": item["step_id"]}, {"name": "variant_id", "value": item["variant_id"]}],
            idempotency_key=item["idempotency_key"], unsubscribe_url=unsub_url,
        )
        _record_delivery_outcome(conn, item, ok=ok, status=status, resend_id=resend_id, err=err, now=now, stats=stats)
        if commit_each:
            conn.commit()
    return stats


def replay_dlq(conn, cfg: dict[str, Any] | None = None, *, dry_run: bool = False) -> dict[str, int]:
    rows = fetch_dlq_due(conn, limit=25)
    out = {"due": len(rows), "resolved": 0, "failed": 0}
    if dry_run:
        return out
    studio_root = Path(cfg["studio_root"]) if (cfg and cfg.get("studio_root")) else None
    for row in rows:
        try:
            with _savepoint(conn, "sp_dlq"):
                ingest_event(conn, row["event_type"], row["payload"], source="dlq_replay", studio_root=studio_root)
            resolve_dlq(conn, row["id"])
            out["resolved"] += 1
        except Exception as exc:
            bump_dlq_attempt(conn, row["id"], str(exc), int(row["attempts"]))
            out["failed"] += 1
    return out


def maybe_send_fault_alert(cfg: dict[str, Any], message: str, *, dry_run: bool = False) -> bool:
    """Rate-limit fault alerts to at most once every 6 hours."""
    if dry_run or not cfg.get("resend_api_key"):
        return False
    ALERT_RATE_LIMIT_FILE.parent.mkdir(parents=True, exist_ok=True)
    now_ts = datetime.now(timezone.utc).timestamp()
    if ALERT_RATE_LIMIT_FILE.is_file():
        try:
            if now_ts - float(ALERT_RATE_LIMIT_FILE.read_text(encoding="utf-8").strip()) < 6 * 3600:
                return False
        except ValueError:
            pass
    ok, _st, _id, _err = send_via_resend(
        cfg,
        to_email=cfg["alert_email"],
        subject="[SCG CRM Alert] Unrecoverable daemon fault",
        text_body=redact_secrets(message, cfg),
        html_body=f"<pre>{redact_secrets(message, cfg)}</pre>",
        tags=[{"name": "lane", "value": "system_alert"}],
    )
    if ok:
        ALERT_RATE_LIMIT_FILE.write_text(str(now_ts), encoding="utf-8")
    return ok


def run_once(cfg: dict[str, Any], *, dry_run: bool = False) -> dict[str, Any]:
    report: dict[str, Any] = {"ok": True, "dry_run": dry_run, "remediations": []}
    studio_root = Path(cfg["studio_root"])
    with connect(cfg) as conn:
        ensure_schema(conn)
        if not dry_run and not LEGACY_SEED_MARKER.is_file():
            report["legacy_seed"] = seed_legacy_state(conn, studio_root)
            LOGS_DIR.mkdir(parents=True, exist_ok=True)
            LEGACY_SEED_MARKER.write_text(datetime.now(timezone.utc).isoformat(), encoding="utf-8")

        has_neon_token = bool(str(cfg.get("cloud_drain_token") or "").strip())
        neon_err: str | None = None
        neon_ack_err: str | None = None
        report["neon_events"] = 0
        report["neon_acked"] = 0
        if has_neon_token:
            neon_events, neon_err = pull_neon_cloud_events(cfg)
            if neon_err:
                report["neon_error"] = neon_err
            else:
                neon_ingested = 0
                ack_ids: list[str] = []
                for item in neon_events:
                    ev_id = str(item.get("event_id") or "").strip()
                    ev_type = str(item.get("event_type") or "").strip()
                    raw_payload = item.get("payload")
                    if dry_run:
                        neon_ingested += 1
                        continue
                    try:
                        if not isinstance(raw_payload, dict):
                            raise ValueError(f"Expected dict payload for neon event {ev_id or ev_type}")
                        with _savepoint(conn, "sp_neon"):
                            ingest_event(conn, ev_type, raw_payload, source="neon_cloud", studio_root=studio_root)
                        neon_ingested += 1
                    except Exception as exc:
                        dlq_payload = raw_payload if isinstance(raw_payload, dict) else {"raw_payload": str(raw_payload)}
                        enqueue_dlq(
                            conn,
                            event_id=ev_id or _dlq_event_id(ev_type or "unknown", dlq_payload),
                            event_type=ev_type or "unknown",
                            payload=dlq_payload,
                            error=redact_secrets(str(exc), cfg),
                        )
                    if ev_id:
                        ack_ids.append(ev_id)
                report["neon_events"] = neon_ingested
                if not dry_run and ack_ids:
                    conn.commit()
                    acked_count, neon_ack_err = ack_neon_cloud_events(cfg, ack_ids)
                    report["neon_acked"] = acked_count
                    if neon_ack_err:
                        report["neon_ack_error"] = neon_ack_err

        v_err: str | None = None
        should_pull_vercel = (
            not has_neon_token
            or bool(neon_err)
            or os.environ.get("SCG_PULL_VERCEL_LOGS") == "1"
        )
        if should_pull_vercel:
            events, v_err = pull_vercel_logs(cfg)
            if v_err:
                report["vercel_error"] = v_err
                report["vercel_events"] = 0
            else:
                ingested = 0
                for ev_type, payload in events:
                    if dry_run:
                        ingested += 1
                        continue
                    try:
                        with _savepoint(conn, "sp_ingest"):
                            ingest_event(conn, ev_type, payload, source="vercel_log", studio_root=studio_root)
                        ingested += 1
                    except Exception as exc:
                        enqueue_dlq(
                            conn,
                            event_id=_dlq_event_id(ev_type, payload),
                            event_type=ev_type,
                            payload=payload,
                            error=redact_secrets(str(exc), cfg),
                        )
                report["vercel_events"] = ingested

        report["stripe"] = reconcile_stripe_sessions(conn, cfg, limit=50, dry_run=dry_run)
        report["drip"] = run_drip_scheduler(conn, cfg, dry_run=dry_run, commit_each=not dry_run)
        dlq_res = replay_dlq(conn, cfg, dry_run=dry_run)
        report["dlq"] = dlq_res
        if dlq_res["resolved"]:
            report["remediations"].append(f"replayed_dlq:{dlq_res['resolved']}")

        metrics = funnel_health(conn)
        health_ok = (
            (metrics["dlq_open"] == 0)
            and not report.get("stripe", {}).get("error")
            and not neon_err
            and not neon_ack_err
            and not v_err
        )
        report["ok"] = health_ok
        report["metrics_summary"] = {
            "contacts": metrics["contacts"],
            "deals": metrics["deals"],
            "paid_orders": metrics["paid_orders"],
            "open_orders": metrics["open_orders"],
            "expired_orders": metrics["expired_orders"],
            "refunded_orders": metrics["refunded_orders"],
            "emails_opened": metrics["emails_opened"],
            "emails_clicked": metrics["emails_clicked"],
            "emails_bounced": metrics["emails_bounced"],
            "events": metrics["events"],
            "dlq_open": metrics["dlq_open"],
        }
        if not dry_run:
            record_health_check(conn, ok=health_ok, metrics=report["metrics_summary"], remediations=report["remediations"])
            conn.commit()
        if not health_ok:
            maybe_send_fault_alert(cfg, json.dumps(report, indent=2, default=str), dry_run=dry_run)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="SCG Agentic CRM self-healing daemon")
    parser.add_argument("--once", action="store_true", help="Run one sync/drip/heal cycle")
    parser.add_argument("--dry-run", action="store_true", help="Do not mutate DB or send emails")
    parser.add_argument("--seed-legacy", action="store_true", help="Idempotently seed legacy studio JSON state")
    parser.add_argument("--replay-resend", action="store_true", help="Idempotently replay stored resend_event rows")
    parser.add_argument("--test-email", default="", help="Send a single smoke-test email via Resend")
    args = parser.parse_args()

    cfg = load_config()
    if args.seed_legacy:
        with connect(cfg) as conn:
            ensure_schema(conn)
            counts = seed_legacy_state(conn, Path(cfg["studio_root"]))
            LOGS_DIR.mkdir(parents=True, exist_ok=True)
            LEGACY_SEED_MARKER.write_text(datetime.now(timezone.utc).isoformat(), encoding="utf-8")
        print(json.dumps({"ok": True, "seeded": counts}, indent=2))
        return 0

    if args.replay_resend:
        with connect(cfg) as conn:
            ensure_schema(conn)
            res = replay_resend_events(conn)
            conn.commit()
        print(json.dumps({"ok": True, "replayed": res}, indent=2))
        return 0

    if args.test_email:
        unsub_url = build_unsubscribe_url(args.test_email, str(cfg.get("unsubscribe_secret") or ""))
        rendered = render_email(
            lane="contractor",
            step_id="ct_day1",
            subject="[SCG CRM Smoke Test] Your first step toward a real sealcoating route",
            contact_name="Brett",
            why_motivation="More time freedom and control of my schedule",
            owned_products=[],
            unsubscribe_url=unsub_url,
        )
        ok, status, resend_id, err = send_via_resend(
            cfg,
            to_email=args.test_email,
            subject=rendered["subject"],
            text_body=rendered["text"],
            html_body=rendered["html"],
            tags=[{"name": "lane", "value": "smoke_test"}],
            unsubscribe_url=unsub_url,
        )
        print(json.dumps({"ok": ok, "status": status, "resend_id": resend_id, "error": err}))
        return 0 if ok else 1

    report = run_once(cfg, dry_run=args.dry_run)
    print(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
