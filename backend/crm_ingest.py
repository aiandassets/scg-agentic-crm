"""Shared event normalization & ingestion handlers for SCG Agentic CRM.

Used by both crm_server.py (HTTP ingest routes) and crm_daemon.py (Vercel logs + DLQ replay).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from crm_config import estimate_ai_stack_cents
from crm_db import (
    apply_resend_event,
    cancel_pending_deliveries,
    record_event,
    upsert_contact,
    upsert_deal,
    upsert_order,
)
from crm_templates import owns_any_ai_stack

_STRIPE_EVENT_STATUS = {
    "checkout.session.completed": "paid",
    "checkout.session.async_payment_succeeded": "paid",
    "checkout.session.expired": "expired",
    "invoice.paid": "paid",
    "invoice.payment_failed": "past_due",
    "customer.subscription.deleted": "canceled",
    "charge.refunded": "refunded",
    "charge.dispute.created": "disputed",
}


def stable_event_id(prefix: str, payload: dict[str, Any], explicit_id: str | None = None) -> str:
    if explicit_id:
        return f"{prefix}:{explicit_id}"
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:20]
    return f"{prefix}:{digest}"


def _extract_attribution(payload: dict[str, Any]) -> dict[str, Any]:
    meta = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    return {
        "utm_source": payload.get("utm_source") or payload.get("first_utm_source") or meta.get("utm_source"),
        "utm_medium": payload.get("utm_medium") or payload.get("first_utm_medium") or meta.get("utm_medium"),
        "utm_campaign": payload.get("utm_campaign") or payload.get("first_utm_campaign") or meta.get("utm_campaign"),
        "utm_content": payload.get("utm_content") or payload.get("first_utm_content") or meta.get("utm_content"),
        "video_id": payload.get("video_id") or payload.get("v") or payload.get("source_video_id") or meta.get("video_id"),
        "landing_page": payload.get("landing_page") or payload.get("source_page") or payload.get("page"),
        "referrer": payload.get("referrer") or payload.get("first_referrer"),
    }


def _as_str_list(raw: Any, *, upper: bool = False) -> list[str]:
    if not raw:
        return []
    seq = raw.split(",") if isinstance(raw, str) else (raw if isinstance(raw, (list, tuple, set)) else [raw])
    return [s.upper() if upper else s for item in seq if (s := str(item).strip())]


def _safe_int(raw: Any) -> int:
    try:
        return int(raw or 0)
    except (TypeError, ValueError):
        return 0


def _valid_email(raw: Any) -> str:
    em = str(raw or "").strip().lower()
    return em if "@" in em else ""


def _lookup_order_by_subscription(conn, subscription_id: str | None) -> dict[str, Any] | None:
    if not subscription_id:
        return None
    with conn.cursor() as cur:
        cur.execute(
            "SELECT * FROM orders WHERE subscription_id = %s ORDER BY created_at DESC LIMIT 1",
            (str(subscription_id),),
        )
        row = cur.fetchone()
    return dict(row) if row else None


def ingest_event(
    conn,
    event_type: str,
    payload: dict[str, Any],
    *,
    source: str = "http",
    studio_root: Path | None = None,
) -> dict[str, Any]:
    """Process one CRM event idempotently and return a compact summary."""
    kind = event_type.strip().lower().replace("_", "-")
    attr = _extract_attribution(payload)

    if kind == "lead-magnet":
        email = _valid_email(payload.get("email"))
        ev_id = stable_event_id("lead_magnet", payload, payload.get("lead_magnet_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="lead_magnet", source=source, contact_email=email or None, payload=payload)
        if not email:
            return {"event_id": ev_id, "duplicate": not is_new, "skipped": "missing_email"}
        tags = ["lead_magnet"] + [f"{pfx}:{payload[k]}" for pfx, k in (("calc", "calculator_slug"), ("asset", "asset_key")) if payload.get(k)]
        contact = upsert_contact(conn, {
            "email": email, "name": payload.get("name"), "phone": payload.get("phone"),
            "company": payload.get("company"), "role": str(payload.get("role") or "unknown").lower(),
            "why_motivation": payload.get("why_motivation") or payload.get("motivation") or payload.get("whats_your_why"),
            "zip_code": payload.get("zip_code") or payload.get("zip") or payload.get("zip5"),
            "state_code": payload.get("state_code") or payload.get("state"), "tags": tags, **attr,
        })
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"]}

    if kind == "ai-waitlist":
        email = _valid_email(payload.get("email"))
        ev_id = stable_event_id("ai_waitlist", payload, payload.get("waitlist_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="ai_waitlist", source=source, contact_email=email or None, payload=payload)
        if not email:
            return {"event_id": ev_id, "duplicate": not is_new, "skipped": "missing_email"}
        pkgs = _as_str_list(payload.get("packages") or payload.get("package_codes") or payload.get("sku") or ["SCG-FULL-AI-STACK"], upper=True)
        contact = upsert_contact(conn, {
            "email": email, "name": payload.get("name"), "phone": payload.get("phone"),
            "company": payload.get("company") or payload.get("business_name"), "role": "contractor",
            "why_motivation": payload.get("why_motivation") or payload.get("motivation"),
            "zip_code": payload.get("zip_code") or payload.get("zip") or payload.get("zip5"),
            "state_code": payload.get("state_code") or payload.get("state"),
            "tags": ["ai_waitlist"] + [f"sku:{p}" for p in pkgs], **attr,
        })
        src_page = str(payload.get("source_page") or attr.get("landing_page") or "").strip()
        is_onboarding = src_page.startswith("/ai-stack/success") or owns_any_ai_stack(contact.get("owned_products"))
        note_txt = str(payload.get("notes") or payload.get("bottleneck") or "").strip() or None
        if is_onboarding:
            deal_id = None
            if note_txt:
                with conn.cursor() as cur:
                    cur.execute(
                        "UPDATE deals SET notes = CASE WHEN notes IS NULL OR notes = '' THEN %s ELSE notes || E'\\n' || %s END, updated_at = NOW() "
                        "WHERE id = (SELECT id FROM deals WHERE contact_id = %s AND pipeline = 'ai_stack' AND stage = 'won' ORDER BY id DESC LIMIT 1) RETURNING id",
                        (note_txt, note_txt, contact["id"]),
                    )
                    r = cur.fetchone()
                    deal_id = r["id"] if r else None
            return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"], "deal_id": deal_id, "onboarding_only": True}
        setup_cents, rec_cents = estimate_ai_stack_cents(pkgs, studio_root=studio_root)
        deal = upsert_deal(
            conn, contact_id=contact["id"], pipeline="ai_stack", stage="qualified",
            package_codes=pkgs, value_cents=setup_cents, recurring_cents=rec_cents,
            source_video_id=attr.get("video_id"), notes=note_txt,
        )
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"], "deal_id": deal["id"]}

    if kind == "quote-lead":
        email = _valid_email(payload.get("email"))
        ev_id = stable_event_id("quote_lead", payload, payload.get("lead_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="quote_lead", source=source, contact_email=email or None, payload=payload)
        if not email:
            return {"event_id": ev_id, "duplicate": not is_new, "skipped": "missing_email"}
        svc = str(payload.get("service_type") or "").strip().lower()
        market_slug = str(payload.get("market_slug") or "").strip().lower()[:80]
        lead_role = str(payload.get("lead_role") or payload.get("role") or "").strip().lower()
        is_comm = (
            svc == "commercial_parking_lot"
            or ("commercial" in svc)
            or ("striping" in svc)
            or (lead_role in ("commercial", "commercial_pm"))
            or bool(str(payload.get("property_name") or "").strip())
        )
        tags = ["quote_lead"] + (["commercial_pm"] if is_comm else []) + ([f"service:{svc}"] if svc else []) + ([f"market:{market_slug}"] if market_slug else [])
        contact = upsert_contact(conn, {
            "email": email, "name": payload.get("name") or payload.get("full_name"), "phone": payload.get("phone"),
            "company": payload.get("property_name") or payload.get("company") if is_comm else payload.get("company"),
            "role": "commercial_pm" if is_comm else (lead_role or "homeowner"),
            "zip_code": payload.get("zip5") or payload.get("zip_code") or payload.get("zip"),
            "state_code": payload.get("state_code") or payload.get("state"),
            "tags": tags, **attr,
        })
        detail_parts = [f"{lbl}: {str(payload[k]).strip()}" for lbl, k in (
            ("Property", "property_name"), ("Service", "service_type"), ("Spaces", "approx_spaces"),
            ("Budget", "budget_bracket"), ("Market", "market_slug"),
        ) if str(payload.get(k) or "").strip()]
        raw_note = str(payload.get("notes") or payload.get("driveway_details") or "").strip()
        if raw_note:
            detail_parts.append(raw_note)
        deal = upsert_deal(
            conn, contact_id=contact["id"],
            pipeline="commercial_lot" if is_comm else "homeowner_quote",
            stage="new", package_codes=["commercial_lot" if is_comm else "local_quote"],
            value_cents=_safe_int(payload.get("estimated_value_cents")),
            source_video_id=attr.get("video_id"),
            notes=" | ".join(detail_parts)[:500] or None,
        )
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"], "deal_id": deal["id"]}

    if kind == "video-submission":
        email = _valid_email(payload.get("email"))
        ev_id = stable_event_id("video_sub", payload, payload.get("submission_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="video_submission", source=source, contact_email=email or None, payload=payload)
        if not email:
            return {"event_id": ev_id, "duplicate": not is_new, "skipped": "missing_email"}
        creator_type = str(payload.get("creator_type") or "").lower()
        role = "contractor" if ("pro" in creator_type or "contractor" in creator_type) else "homeowner"
        contact = upsert_contact(conn, {
            "email": email, "name": payload.get("submitter_name") or payload.get("name"),
            "phone": payload.get("phone"), "company": payload.get("company") or payload.get("business_name"),
            "why_motivation": payload.get("why_motivation") or payload.get("motivation"),
            "role": role, "tags": ["video_submission", creator_type or "creator"], **attr,
        })
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"]}

    if kind == "unsubscribe":
        email = str(payload.get("email") or "").strip().lower()
        ev_id = stable_event_id(
            "unsubscribe",
            payload,
            payload.get("event_id") or (f"{email}:{payload.get('unsubscribed_at_utc') or ''}" if email else None),
        )
        is_new = record_event(conn, event_id=ev_id, event_type="unsubscribe", source=source, contact_email=email or None, payload=payload)
        if not email or "@" not in email:
            return {"event_id": ev_id, "duplicate": not is_new, "suppressed": False}
        contact = upsert_contact(conn, {"email": email, "unsubscribed": True, "tags": ["unsubscribed"]})
        cancelled = cancel_pending_deliveries(conn, email, "unsubscribed")
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"], "suppressed": True, "cancelled_deliveries": cancelled}

    if kind in ("stripe-event", "abandoned-checkout"):
        stripe_ev_type = str(payload.get("event_type") or payload.get("type") or "").strip().lower()
        session_id = payload.get("stripe_session_id") or payload.get("session_id") or payload.get("id")
        subscription_id = payload.get("subscription_id") or payload.get("subscription")
        matched_sub_order = _lookup_order_by_subscription(conn, subscription_id) if (subscription_id and not str(session_id or "").startswith("cs_")) else None
        if matched_sub_order:
            session_id = matched_sub_order["stripe_session_id"]

        email = payload.get("email") or payload.get("customer_email") or payload.get("buyer_email")
        if isinstance(payload.get("customer_details"), dict):
            email = email or payload["customer_details"].get("email")
        if not email and matched_sub_order:
            email = matched_sub_order.get("email")

        raw_status = str(
            payload.get("status")
            or _STRIPE_EVENT_STATUS.get(stripe_ev_type)
            or ("expired" if kind == "abandoned-checkout" else "paid")
        ).lower()
        if stripe_ev_type in _STRIPE_EVENT_STATUS:
            raw_status = _STRIPE_EVENT_STATUS[stripe_ev_type]
        if raw_status in ("complete", "succeeded"):
            raw_status = "paid"
        elif raw_status == "cancelled":
            raw_status = "canceled"

        ev_id = stable_event_id(
            "stripe",
            payload,
            payload.get("event_id") or (f"{session_id}:{stripe_ev_type or raw_status}" if session_id else None),
        )
        is_new = record_event(conn, event_id=ev_id, event_type=kind.replace("-", "_"), source=source, contact_email=email, payload=payload)
        if not email:
            return {"event_id": ev_id, "duplicate": not is_new, "stripe_session_id": session_id, "order_deferred_no_email": True}

        product_keys = _as_str_list(payload.get("product_keys") or payload.get("sku") or payload.get("product_key"))
        if not product_keys and isinstance(payload.get("metadata"), dict) and payload["metadata"].get("sku"):
            product_keys = [str(payload["metadata"]["sku"]).strip()]
        if not product_keys and matched_sub_order:
            product_keys = list(matched_sub_order.get("product_keys") or [])

        sid_str = str(session_id or ev_id)
        is_test_mode = (payload.get("livemode") is False) or sid_str.startswith("cs_test_")
        order_status = f"test_{raw_status}" if (is_test_mode and not raw_status.startswith("test_")) else raw_status

        order = upsert_order(
            conn,
            {
                "stripe_session_id": sid_str, "email": email, "name": payload.get("name"),
                "product_keys": product_keys,
                "amount_cents": _safe_int(payload.get("amount_cents") or payload.get("amount_total")),
                "mode": payload.get("mode") or (matched_sub_order["mode"] if matched_sub_order else "payment"),
                "subscription_id": subscription_id, "status": order_status,
                "utm_source": attr.get("utm_source"), "utm_campaign": attr.get("utm_campaign"),
                "video_id": attr.get("video_id"), "recovery_url": payload.get("recovery_url") or payload.get("url"),
            },
        )
        effective_products = list(order.get("product_keys") or product_keys)
        if raw_status == "expired" and not is_test_mode and payload.get("recovery_email_sent") is True and order.get("contact_id"):
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO email_deliveries (
                        idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status, sent_at
                    ) VALUES (%s, %s, %s, 'abandoned_checkout', 'ab_hr1', 'stripe_webhook', 'Finish your checkout', 'sent', NOW())
                    ON CONFLICT (idempotency_key) DO NOTHING
                    """,
                    (f"ab:{sid_str}:ab_hr1", order["contact_id"], str(email).strip().lower()),
                )
        if order.get("contact_id") and not is_test_mode and raw_status in ("paid", "refunded", "disputed", "canceled"):
            is_ai = owns_any_ai_stack(effective_products)
            is_paid = raw_status == "paid"
            setup_cents, rec_cents = estimate_ai_stack_cents(effective_products, studio_root=studio_root) if (is_ai and is_paid) else (0, 0)
            upsert_deal(
                conn,
                contact_id=order["contact_id"],
                pipeline="ai_stack" if is_ai else "orders",
                stage="won" if is_paid else "lost",
                package_codes=effective_products,
                value_cents=setup_cents or _safe_int(order.get("amount_cents")),
                recurring_cents=rec_cents,
                source_video_id=attr.get("video_id"),
                stripe_session_id=order["stripe_session_id"],
                close_open_pipeline=(is_ai and is_paid),
                metadata={"event_type": stripe_ev_type or ("checkout.session.completed" if is_paid else raw_status), **({} if is_paid else {raw_status: True})},
            )
        return {"event_id": ev_id, "duplicate": not is_new, "stripe_session_id": order["stripe_session_id"], "status": order["status"]}

    if kind == "resend-event":
        ev_id = stable_event_id("resend", payload, payload.get("event_id") or payload.get("webhook_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="resend_event", source=source, contact_email=None, payload=payload)
        res = apply_resend_event(conn, payload)
        return {"event_id": ev_id, "duplicate": not is_new, **res}

    raise ValueError(f"Unsupported ingest event type: {event_type}")
