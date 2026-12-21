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
        email = payload.get("email")
        ev_id = stable_event_id("lead_magnet", payload, payload.get("lead_magnet_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="lead_magnet", source=source, contact_email=email, payload=payload)
        tags = ["lead_magnet"]
        if payload.get("calculator_slug"):
            tags.append(f"calc:{payload['calculator_slug']}")
        if payload.get("asset_key"):
            tags.append(f"asset:{payload['asset_key']}")
        contact = upsert_contact(
            conn,
            {
                "email": email,
                "name": payload.get("name"),
                "phone": payload.get("phone"),
                "company": payload.get("company"),
                "role": str(payload.get("role") or "unknown").lower(),
                "why_motivation": payload.get("why_motivation") or payload.get("motivation") or payload.get("whats_your_why"),
                "zip_code": payload.get("zip_code") or payload.get("zip"),
                "state_code": payload.get("state_code") or payload.get("state"),
                "tags": tags,
                **attr,
            },
        )
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"]}

    if kind == "ai-waitlist":
        email = payload.get("email")
        ev_id = stable_event_id("ai_waitlist", payload, payload.get("waitlist_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="ai_waitlist", source=source, contact_email=email, payload=payload)
        raw_pkgs = payload.get("packages") or payload.get("package_codes") or payload.get("sku") or ["SCG-FULL-AI-STACK"]
        pkgs = (
            [p.strip().upper() for p in raw_pkgs.split(",") if p.strip()]
            if isinstance(raw_pkgs, str)
            else [str(p).strip().upper() for p in raw_pkgs if str(p).strip()]
        )
        contact = upsert_contact(
            conn,
            {
                "email": email,
                "name": payload.get("name"),
                "phone": payload.get("phone"),
                "company": payload.get("company") or payload.get("business_name"),
                "role": "contractor",
                "why_motivation": payload.get("why_motivation") or payload.get("motivation"),
                "zip_code": payload.get("zip_code") or payload.get("zip"),
                "state_code": payload.get("state_code") or payload.get("state"),
                "tags": ["ai_waitlist"] + [f"sku:{p}" for p in pkgs],
                **attr,
            },
        )
        setup_cents, rec_cents = estimate_ai_stack_cents(pkgs, studio_root=studio_root)
        deal = upsert_deal(
            conn,
            contact_id=contact["id"],
            pipeline="ai_stack",
            stage="qualified",
            package_codes=pkgs,
            value_cents=setup_cents,
            recurring_cents=rec_cents,
            source_video_id=attr.get("video_id"),
            notes=payload.get("notes") or payload.get("bottleneck"),
        )
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"], "deal_id": deal["id"]}

    if kind == "quote-lead":
        email = payload.get("email")
        ev_id = stable_event_id("quote_lead", payload, payload.get("lead_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="quote_lead", source=source, contact_email=email, payload=payload)
        contact = upsert_contact(
            conn,
            {
                "email": email,
                "name": payload.get("name"),
                "phone": payload.get("phone"),
                "role": payload.get("role") or "homeowner",
                "zip_code": payload.get("zip_code") or payload.get("zip"),
                "state_code": payload.get("state_code") or payload.get("state"),
                "tags": ["quote_lead"],
                **attr,
            },
        )
        deal = upsert_deal(
            conn,
            contact_id=contact["id"],
            pipeline="homeowner_quote",
            stage="new",
            package_codes=["local_quote"],
            value_cents=int(payload.get("estimated_value_cents") or 0),
            source_video_id=attr.get("video_id"),
            notes=payload.get("notes") or payload.get("driveway_details"),
        )
        return {"event_id": ev_id, "duplicate": not is_new, "contact_id": contact["id"], "deal_id": deal["id"]}

    if kind == "video-submission":
        email = payload.get("email")
        ev_id = stable_event_id("video_sub", payload, payload.get("submission_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="video_submission", source=source, contact_email=email, payload=payload)
        creator_type = str(payload.get("creator_type") or "").lower()
        role = "contractor" if ("pro" in creator_type or "contractor" in creator_type) else "homeowner"
        contact = upsert_contact(
            conn,
            {
                "email": email,
                "name": payload.get("submitter_name") or payload.get("name"),
                "phone": payload.get("phone"),
                "company": payload.get("company") or payload.get("business_name"),
                "role": role,
                "tags": ["video_submission", creator_type or "creator"],
                **attr,
            },
        )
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

        raw_products = payload.get("product_keys") or payload.get("sku") or payload.get("product_key") or []
        product_keys = (
            [p.strip() for p in raw_products.split(",") if p.strip()]
            if isinstance(raw_products, str)
            else [str(p).strip() for p in raw_products if str(p).strip()]
        )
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
                "stripe_session_id": sid_str,
                "email": email,
                "name": payload.get("name"),
                "product_keys": product_keys,
                "amount_cents": int(payload.get("amount_cents") or payload.get("amount_total") or 0),
                "mode": payload.get("mode") or (matched_sub_order["mode"] if matched_sub_order else "payment"),
                "subscription_id": subscription_id,
                "status": order_status,
                "utm_source": attr.get("utm_source"),
                "utm_campaign": attr.get("utm_campaign"),
                "video_id": attr.get("video_id"),
                "recovery_url": payload.get("recovery_url") or payload.get("url"),
            },
        )
        effective_products = list(order.get("product_keys") or product_keys)
        if order.get("contact_id") and not is_test_mode:
            if raw_status == "paid":
                if owns_any_ai_stack(effective_products):
                    setup_cents, rec_cents = estimate_ai_stack_cents(effective_products, studio_root=studio_root)
                    upsert_deal(
                        conn,
                        contact_id=order["contact_id"],
                        pipeline="ai_stack",
                        stage="won",
                        package_codes=effective_products,
                        value_cents=setup_cents or int(order.get("amount_cents") or 0),
                        recurring_cents=rec_cents,
                        source_video_id=attr.get("video_id"),
                        stripe_session_id=order["stripe_session_id"],
                        close_open_pipeline=True,
                        metadata={"event_type": stripe_ev_type or "checkout.session.completed"},
                    )
                else:
                    upsert_deal(
                        conn,
                        contact_id=order["contact_id"],
                        pipeline="orders",
                        stage="won",
                        package_codes=effective_products,
                        value_cents=int(order.get("amount_cents") or 0),
                        source_video_id=attr.get("video_id"),
                        stripe_session_id=order["stripe_session_id"],
                        metadata={"event_type": stripe_ev_type or "checkout.session.completed"},
                    )
            elif raw_status in ("refunded", "disputed", "canceled"):
                target_pipeline = "ai_stack" if owns_any_ai_stack(effective_products) else "orders"
                upsert_deal(
                    conn,
                    contact_id=order["contact_id"],
                    pipeline=target_pipeline,
                    stage="lost",
                    package_codes=effective_products,
                    value_cents=int(order.get("amount_cents") or 0),
                    source_video_id=attr.get("video_id"),
                    stripe_session_id=order["stripe_session_id"],
                    metadata={raw_status: True, "event_type": stripe_ev_type or raw_status},
                )
        return {"event_id": ev_id, "duplicate": not is_new, "stripe_session_id": order["stripe_session_id"], "status": order["status"]}

    if kind == "resend-event":
        ev_id = stable_event_id("resend", payload, payload.get("event_id") or payload.get("webhook_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="resend_event", source=source, contact_email=None, payload=payload)
        res = apply_resend_event(conn, payload)
        return {"event_id": ev_id, "duplicate": not is_new, **res}

    raise ValueError(f"Unsupported ingest event type: {event_type}")
