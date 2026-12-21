"""SCG Agentic CRM self-healing daemon & 3-lane Resend drip scheduler.

CLI:
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --once [--dry-run]
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --seed-legacy
  /usr/bin/python3 scg_agentic_crm/backend/crm_daemon.py --test-email you@example.com
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from crm_config import load_config, redact_secrets
from crm_db import (
    bump_dlq_attempt,
    connect,
    email_has_paid_order,
    enqueue_dlq,
    ensure_schema,
    fetch_dlq_due,
    funnel_health,
    increment_variant_send,
    record_health_check,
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
    "SCG_STRIPE_FULFILLMENT_EVENT:": "stripe-event",
}

ALERT_RATE_LIMIT_FILE = Path(__file__).resolve().parent.parent / "logs" / ".last_alert_ts"
RETRY_BACKOFF_MINUTES = (5, 30, 120)
MAX_RETRIES = 3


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
                if isinstance(data_obj, dict):
                    for field in ("message", "text", "log", "stdout"):
                        val = data_obj.get(field)
                        if isinstance(val, str) and val:
                            candidates.append(val)
                for field in ("message", "text", "log", "stdout"):
                    val = wrapper.get(field)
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


def pull_vercel_logs(cfg: dict[str, Any], *, since: str = "20m", limit: int = 500) -> tuple[list[tuple[str, dict[str, Any]]], str | None]:
    cwd = Path(cfg["studio_root"]) / "web_hub"
    if not cwd.is_dir():
        return [], f"web_hub directory missing: {cwd}"
    env = os.environ.copy()
    env["PATH"] = "/Users/premiumpin/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
    cmd = [
        "/Users/premiumpin/.local/bin/npx",
        "--yes",
        "vercel",
        "logs",
        "--since",
        since,
        "--limit",
        str(limit),
        "--json",
    ]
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
        headers={
            "Authorization": f"Bearer {key}",
            "User-Agent": "SCG-Agentic-CRM/1.0",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode("utf-8"))


def reconcile_stripe_sessions(conn, cfg: dict[str, Any], *, limit: int = 50, dry_run: bool = False) -> dict[str, Any]:
    key = str(cfg.get("stripe_restricted_key") or "").strip()
    if not key:
        return {"skipped": True, "reason": "missing_stripe_restricted_key", "processed": 0}
    try:
        data = _stripe_get(f"https://api.stripe.com/v1/checkout/sessions?limit={int(limit)}", key)
    except Exception as exc:
        return {"skipped": False, "error": redact_secrets(str(exc), cfg), "processed": 0}

    sessions = data.get("data") or []
    processed = 0
    for sess in sessions:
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
        if payment_status == "paid":
            norm_status = "paid"
        elif sess_status == "expired":
            norm_status = "expired"
        else:
            norm_status = "open"

        product_keys: list[str] = []
        if meta.get("sku"):
            product_keys.append(str(meta["sku"]).strip())
        if meta.get("product_key"):
            product_keys.append(str(meta["product_key"]).strip())
        if not product_keys and not dry_run:
            try:
                items = _stripe_get(f"https://api.stripe.com/v1/checkout/sessions/{sess_id}/line_items?limit=10", key)
                for li in items.get("data") or []:
                    price = li.get("price") or {}
                    p_meta = price.get("metadata") or {}
                    if p_meta.get("sku"):
                        product_keys.append(str(p_meta["sku"]).strip())
                    elif li.get("description"):
                        product_keys.append(str(li["description"]).strip()[:80])
            except Exception:
                pass

        payload = {
            "stripe_session_id": sess_id,
            "email": email,
            "name": cust.get("name"),
            "product_keys": product_keys,
            "amount_cents": int(sess.get("amount_total") or 0),
            "mode": sess.get("mode") or "payment",
            "subscription_id": sess.get("subscription"),
            "status": norm_status,
            "utm_source": meta.get("utm_source"),
            "utm_campaign": meta.get("utm_campaign"),
            "video_id": meta.get("video_id") or meta.get("v"),
            "recovery_url": sess.get("url") if norm_status == "open" else None,
        }
        if not dry_run:
            ingest_event(conn, "stripe-event", payload, source="stripe_reconcile")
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
) -> tuple[bool, int, str | None, str | None]:
    """Send email through Resend API. Returns (ok, http_status, resend_id, error)."""
    api_key = str(cfg.get("resend_api_key") or "").strip()
    if not api_key:
        return False, 0, None, "missing_resend_api_key"
    body: dict[str, Any] = {
        "from": cfg["resend_from"],
        "to": [to_email],
        "subject": subject,
        "text": text_body,
        "html": html_body,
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

    if role == "homeowner":
        lanes.append(("homeowner", None, None))
    elif role == "contractor":
        lanes.append(("contractor", None, None))

    if "ai_waitlist" in tags and not owns_any_ai_stack(owned):
        sku_hint = None
        for t in sorted(tags):
            if t.startswith("sku:SCG-"):
                sku_hint = t.split(":", 1)[1]
                break
        lanes.append(("ai_vsl", sku_hint, None))
    return lanes


def run_drip_scheduler(conn, cfg: dict[str, Any], *, dry_run: bool = False, max_sends: int = 25) -> dict[str, Any]:
    """Queue and send due 3-lane emails + abandoned checkout recovery."""
    stats = {"planned": 0, "sent": 0, "retried": 0, "skipped_no_resend_key": False, "cancelled_paid": 0}
    has_resend_key = bool(str(cfg.get("resend_api_key") or "").strip())
    if not has_resend_key and not dry_run:
        stats["skipped_no_resend_key"] = True
        return stats

    now = datetime.now(timezone.utc)
    due_items: list[dict[str, Any]] = []

    with conn.cursor() as cur:
        # 1) Retry previously failed transient deliveries
        cur.execute(
            """
            SELECT ed.*, c.name AS contact_name, c.why_motivation, c.owned_products
            FROM email_deliveries ed
            JOIN contacts c ON c.id = ed.contact_id
            WHERE ed.status = 'retry'
              AND ed.retry_count < %s
              AND (ed.next_retry_at IS NULL OR ed.next_retry_at <= NOW())
              AND NOT (c.unsubscribed OR c.bounced OR c.complained)
            ORDER BY ed.id ASC
            LIMIT %s
            """,
            (MAX_RETRIES, max_sends),
        )
        for row in cur.fetchall():
            due_items.append({"mode": "retry", "row": dict(row)})

        # 2) Abandoned checkout recovery from open orders
        cur.execute(
            """
            SELECT o.*, c.id AS cid, c.name AS contact_name, c.why_motivation,
                   c.owned_products, c.unsubscribed, c.bounced, c.complained
            FROM orders o
            JOIN contacts c ON c.id = o.contact_id
            WHERE o.status = 'open'
              AND NOT (c.unsubscribed OR c.bounced OR c.complained)
            ORDER BY o.created_at ASC
            LIMIT 200
            """
        )
        open_orders = [dict(r) for r in cur.fetchall()]

        # 3) Active contacts for 3 main lanes
        cur.execute(
            """
            SELECT * FROM contacts
            WHERE NOT (unsubscribed OR bounced OR complained)
            ORDER BY created_at ASC
            LIMIT 500
            """
        )
        contacts = [dict(r) for r in cur.fetchall()]

        cur.execute("SELECT idempotency_key FROM email_deliveries")
        existing_keys = {r["idempotency_key"] for r in cur.fetchall()}

    # Evaluate abandoned checkout steps
    ab_steps = [s for s in DRIP_STEPS if s.lane == "abandoned_checkout"]
    for order in open_orders:
        pkeys = order.get("product_keys") or []
        if email_has_paid_order(conn, order["email"], pkeys if pkeys else None):
            stats["cancelled_paid"] += 1
            continue
        age_hours = (now - order["created_at"]).total_seconds() / 3600.0
        for step in ab_steps:
            idem = f"ab:{order['stripe_session_id']}:{step.step_id}"
            if idem in existing_keys or age_hours < step.delay_hours:
                continue
            due_items.append({
                "mode": "new",
                "idempotency_key": idem,
                "contact_id": order["cid"],
                "email": order["email"],
                "contact_name": order.get("contact_name"),
                "why_motivation": order.get("why_motivation"),
                "owned_products": order.get("owned_products") or [],
                "lane": "abandoned_checkout",
                "step_id": step.step_id,
                "sku": pkeys[0] if pkeys else "blueprint_29",
                "recovery_url": order.get("recovery_url"),
            })
            existing_keys.add(idem)
            break  # Max 1 abandoned checkout step per order per tick

    # Evaluate homeowner, contractor, ai_vsl steps
    steps_by_lane: dict[str, list[Any]] = {}
    for s in DRIP_STEPS:
        if s.lane != "abandoned_checkout":
            steps_by_lane.setdefault(s.lane, []).append(s)

    for contact in contacts:
        age_hours = (now - contact["created_at"]).total_seconds() / 3600.0
        for lane, sku_hint, rec_url in _eligible_lanes_for_contact(contact):
            for step in steps_by_lane.get(lane, []):
                idem = f"{lane}:{contact['id']}:{step.step_id}"
                if idem in existing_keys or age_hours < step.delay_hours:
                    continue
                due_items.append({
                    "mode": "new",
                    "idempotency_key": idem,
                    "contact_id": contact["id"],
                    "email": contact["email"],
                    "contact_name": contact.get("name"),
                    "why_motivation": contact.get("why_motivation"),
                    "owned_products": contact.get("owned_products") or [],
                    "lane": lane,
                    "step_id": step.step_id,
                    "sku": sku_hint,
                    "recovery_url": rec_url,
                })
                existing_keys.add(idem)
                break  # Max 1 step per lane per contact per tick

    for item in due_items[:max_sends]:
        stats["planned"] += 1
        if item["mode"] == "retry":
            row = item["row"]
            rendered = render_email(
                lane=row["lane"],
                step_id=row["step_id"],
                subject=row["subject"],
                contact_name=row.get("contact_name"),
                why_motivation=row.get("why_motivation"),
                owned_products=row.get("owned_products") or [],
            )
            if dry_run:
                continue
            ok, status, resend_id, err = send_via_resend(
                cfg,
                to_email=row["email"],
                subject=rendered["subject"],
                text_body=rendered["text"],
                html_body=rendered["html"],
                tags=[
                    {"name": "lane", "value": row["lane"]},
                    {"name": "step_id", "value": row["step_id"]},
                    {"name": "variant_id", "value": row["variant_id"]},
                ],
                idempotency_key=row["idempotency_key"],
            )
            with conn.cursor() as cur:
                if ok:
                    cur.execute(
                        "UPDATE email_deliveries SET status='sent', resend_email_id=%s, sent_at=NOW(), last_error=NULL WHERE id=%s",
                        (resend_id, row["id"]),
                    )
                    stats["sent"] += 1
                else:
                    rc = int(row["retry_count"]) + 1
                    transient = status in (429, 500, 502, 503, 504)
                    if transient and rc < MAX_RETRIES:
                        mins = RETRY_BACKOFF_MINUTES[min(rc - 1, len(RETRY_BACKOFF_MINUTES) - 1)]
                        next_at = now + timedelta(minutes=mins)
                        cur.execute(
                            "UPDATE email_deliveries SET status='retry', retry_count=%s, next_retry_at=%s, last_error=%s WHERE id=%s",
                            (rc, next_at, err, row["id"]),
                        )
                        stats["retried"] += 1
                    else:
                        cur.execute(
                            "UPDATE email_deliveries SET status='failed', retry_count=%s, last_error=%s WHERE id=%s",
                            (rc, err, row["id"]),
                        )
            continue

        variant = select_ab_variant(conn, item["lane"], item["step_id"])
        rendered = render_email(
            lane=item["lane"],
            step_id=item["step_id"],
            subject=variant["subject"],
            contact_name=item.get("contact_name"),
            why_motivation=item.get("why_motivation"),
            owned_products=item.get("owned_products") or [],
            sku=item.get("sku"),
            recovery_url=item.get("recovery_url"),
        )
        if dry_run:
            continue

        ok, status, resend_id, err = send_via_resend(
            cfg,
            to_email=item["email"],
            subject=rendered["subject"],
            text_body=rendered["text"],
            html_body=rendered["html"],
            tags=[
                {"name": "lane", "value": item["lane"]},
                {"name": "step_id", "value": item["step_id"]},
                {"name": "variant_id", "value": variant["variant_id"]},
            ],
            idempotency_key=item["idempotency_key"],
        )
        with conn.cursor() as cur:
            if ok:
                cur.execute(
                    """
                    INSERT INTO email_deliveries (
                        idempotency_key, contact_id, email, lane, step_id,
                        variant_id, subject, resend_email_id, status, sent_at
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'sent', NOW())
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
                    (
                        item["idempotency_key"],
                        item["contact_id"],
                        item["email"],
                        item["lane"],
                        item["step_id"],
                        variant["variant_id"],
                        variant["subject"],
                        resend_id,
                    ),
                )
                increment_variant_send(conn, item["lane"], item["step_id"], variant["variant_id"])
                stats["sent"] += 1
            elif status in (429, 500, 502, 503, 504):
                next_at = now + timedelta(minutes=RETRY_BACKOFF_MINUTES[0])
                cur.execute(
                    """
                    INSERT INTO email_deliveries (
                        idempotency_key, contact_id, email, lane, step_id,
                        variant_id, subject, status, retry_count, next_retry_at, last_error
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 'retry', 1, %s, %s)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
                    (
                        item["idempotency_key"],
                        item["contact_id"],
                        item["email"],
                        item["lane"],
                        item["step_id"],
                        variant["variant_id"],
                        variant["subject"],
                        next_at,
                        err,
                    ),
                )
                stats["retried"] += 1
            else:
                cur.execute(
                    """
                    INSERT INTO email_deliveries (
                        idempotency_key, contact_id, email, lane, step_id,
                        variant_id, subject, status, retry_count, last_error
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, 'failed', 1, %s)
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
                    (
                        item["idempotency_key"],
                        item["contact_id"],
                        item["email"],
                        item["lane"],
                        item["step_id"],
                        variant["variant_id"],
                        variant["subject"],
                        err,
                    ),
                )
    return stats


def replay_dlq(conn, *, dry_run: bool = False) -> dict[str, int]:
    rows = fetch_dlq_due(conn, limit=25)
    out = {"due": len(rows), "resolved": 0, "failed": 0}
    if dry_run:
        return out
    for row in rows:
        try:
            ingest_event(conn, row["event_type"], row["payload"], source="dlq_replay")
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
            last_ts = float(ALERT_RATE_LIMIT_FILE.read_text(encoding="utf-8").strip())
            if now_ts - last_ts < 6 * 3600:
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
    with connect(cfg) as conn:
        ensure_schema(conn)
        if not dry_run:
            report["legacy_seed"] = seed_legacy_state(conn, Path(cfg["studio_root"]))

        # 1) Vercel logs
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
                    ingest_event(conn, ev_type, payload, source="vercel_log")
                    ingested += 1
                except Exception as exc:
                    enqueue_dlq(
                        conn,
                        event_id=f"vercel_{ev_type}_{hash(str(payload))}",
                        event_type=ev_type,
                        payload=payload,
                        error=redact_secrets(str(exc), cfg),
                    )
            report["vercel_events"] = ingested

        # 2) Stripe reconciliation
        report["stripe"] = reconcile_stripe_sessions(conn, cfg, limit=50, dry_run=dry_run)

        # 3) Drip & abandoned checkout scheduler
        report["drip"] = run_drip_scheduler(conn, cfg, dry_run=dry_run)

        # 4) DLQ replay
        dlq_res = replay_dlq(conn, dry_run=dry_run)
        report["dlq"] = dlq_res
        if dlq_res["resolved"]:
            report["remediations"].append(f"replayed_dlq:{dlq_res['resolved']}")

        # 5) Health check snapshot
        metrics = funnel_health(conn)
        health_ok = (metrics["dlq_open"] == 0) and not report.get("stripe", {}).get("error")
        report["ok"] = health_ok
        report["metrics_summary"] = {
            "contacts": metrics["contacts"],
            "deals": metrics["deals"],
            "paid_orders": metrics["paid_orders"],
            "open_orders": metrics["open_orders"],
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
    parser.add_argument("--test-email", default="", help="Send a single smoke-test email via Resend")
    args = parser.parse_args()

    cfg = load_config()
    if args.seed_legacy:
        with connect(cfg) as conn:
            ensure_schema(conn)
            counts = seed_legacy_state(conn, Path(cfg["studio_root"]))
        print(json.dumps({"ok": True, "seeded": counts}, indent=2))
        return 0

    if args.test_email:
        rendered = render_email(
            lane="contractor",
            step_id="ct_day1",
            subject="[SCG CRM Smoke Test] Your first step toward a real sealcoating route",
            contact_name="Brett",
            why_motivation="Time Freedom",
            owned_products=[],
        )
        ok, status, resend_id, err = send_via_resend(
            cfg,
            to_email=args.test_email,
            subject=rendered["subject"],
            text_body=rendered["text"],
            html_body=rendered["html"],
            tags=[{"name": "lane", "value": "smoke_test"}],
        )
        print(json.dumps({"ok": ok, "status": status, "resend_id": resend_id, "error": err}))
        return 0 if ok else 1

    report = run_once(cfg, dry_run=args.dry_run)
    print(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
