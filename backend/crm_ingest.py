"""Shared event normalization & ingestion handlers for SCG Agentic CRM.

Used by both crm_server.py (HTTP ingest routes) and crm_daemon.py (Vercel logs + DLQ replay).
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from crm_db import (
    apply_resend_event,
    record_event,
    upsert_contact,
    upsert_deal,
    upsert_order,
)


def stable_event_id(prefix: str, payload: dict[str, Any], explicit_id: str | None = None) -> str:
    if explicit_id:
        return f"{prefix}:{explicit_id}"
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:20]
    return f"{prefix}:{digest}"


def _extract_attribution(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "utm_source": payload.get("utm_source") or payload.get("first_utm_source"),
        "utm_medium": payload.get("utm_medium") or payload.get("first_utm_medium"),
        "utm_campaign": payload.get("utm_campaign") or payload.get("first_utm_campaign"),
        "utm_content": payload.get("utm_content") or payload.get("first_utm_content"),
        "video_id": payload.get("video_id") or payload.get("v") or payload.get("source_video_id"),
        "landing_page": payload.get("landing_page") or payload.get("source_page") or payload.get("page"),
        "referrer": payload.get("referrer") or payload.get("first_referrer"),
    }


def _estimate_ai_stack_cents(package_codes: list[str]) -> tuple[int, int]:
    """Return (setup_cents, recurring_cents) for AI Stack package selections."""
    pricing = {
        "SCG-VOICE": (100000, 49900),
        "SCG-TALK": (100000, 29900),
        "SCG-CRM": (50000, 19900),
        "SCG-WEB": (100000, 9700),
        "SCG-FULL-AI-STACK": (250000, 69900),
        "SCG-LEADS": (100000, 150000),
    }
    if "SCG-FULL-AI-STACK" in package_codes:
        setup, rec = pricing["SCG-FULL-AI-STACK"]
        if "SCG-LEADS" in package_codes:
            setup += pricing["SCG-LEADS"][0]
            rec += pricing["SCG-LEADS"][1]
        return setup, rec
    setup = sum(pricing.get(c, (0, 0))[0] for c in package_codes)
    rec = sum(pricing.get(c, (0, 0))[1] for c in package_codes)
    return setup, rec


def ingest_event(conn, event_type: str, payload: dict[str, Any], *, source: str = "http") -> dict[str, Any]:
    """Process one CRM event idempotently and return a compact summary."""
    kind = event_type.strip().lower().replace("_", "-")
    attr = _extract_attribution(payload)

    if kind == "lead-magnet":
        email = payload.get("email")
        ev_id = stable_event_id("lead_magnet", payload, payload.get("lead_magnet_id") or payload.get("event_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="lead_magnet", source=source, contact_email=email, payload=payload)
        role = str(payload.get("role") or "unknown").lower()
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
                "role": role,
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
        if isinstance(raw_pkgs, str):
            pkgs = [p.strip().upper() for p in raw_pkgs.split(",") if p.strip()]
        else:
            pkgs = [str(p).strip().upper() for p in raw_pkgs if str(p).strip()]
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
        setup_cents, rec_cents = _estimate_ai_stack_cents(pkgs)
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
        role = "contractor" if "pro" in creator_type or "contractor" in creator_type else "homeowner"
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

    if kind in ("stripe-event", "abandoned-checkout"):
        session_id = (
            payload.get("stripe_session_id")
            or payload.get("session_id")
            or payload.get("id")
        )
        email = payload.get("email") or payload.get("customer_email") or payload.get("buyer_email")
        if isinstance(payload.get("customer_details"), dict):
            email = email or payload["customer_details"].get("email")
        ev_id = stable_event_id(
            "stripe",
            payload,
            payload.get("event_id") or f"{session_id}:{payload.get('status') or kind}",
        )
        is_new = record_event(conn, event_id=ev_id, event_type=kind.replace("-", "_"), source=source, contact_email=email, payload=payload)
        if not email:
            # Privacy-clean Vercel fulfillment log (buyer_email_sha256 only); Stripe API sync supplies full order email.
            return {"event_id": ev_id, "duplicate": not is_new, "stripe_session_id": session_id, "order_deferred_no_email": True}
        raw_products = payload.get("product_keys") or payload.get("sku") or payload.get("product_key") or []
        if isinstance(raw_products, str):
            product_keys = [p.strip() for p in raw_products.split(",") if p.strip()]
        else:
            product_keys = [str(p).strip() for p in raw_products if str(p).strip()]
        if not product_keys and isinstance(payload.get("metadata"), dict) and payload["metadata"].get("sku"):
            product_keys = [str(payload["metadata"]["sku"]).strip()]
        status = str(payload.get("status") or ("expired" if kind == "abandoned-checkout" else "paid")).lower()
        if status in ("complete", "succeeded"):
            status = "paid"
        is_test_mode = payload.get("livemode") is False
        if is_test_mode and not status.startswith("test_"):
            status = f"test_{status}"
        order = upsert_order(
            conn,
            {
                "stripe_session_id": session_id or ev_id,
                "email": email,
                "name": payload.get("name"),
                "product_keys": product_keys,
                "amount_cents": int(payload.get("amount_cents") or payload.get("amount_total") or 0),
                "mode": payload.get("mode") or "payment",
                "subscription_id": payload.get("subscription_id") or payload.get("subscription"),
                "status": status,
                "utm_source": attr.get("utm_source") or (payload.get("metadata") or {}).get("utm_source"),
                "utm_campaign": attr.get("utm_campaign") or (payload.get("metadata") or {}).get("utm_campaign"),
                "video_id": attr.get("video_id") or (payload.get("metadata") or {}).get("video_id"),
                "recovery_url": payload.get("recovery_url") or payload.get("url"),
            },
        )
        if status == "paid" and not is_test_mode and order.get("contact_id"):
            upsert_deal(
                conn,
                contact_id=order["contact_id"],
                pipeline="orders",
                stage="won",
                package_codes=product_keys,
                value_cents=int(order.get("amount_cents") or 0),
                source_video_id=attr.get("video_id"),
            )
        return {"event_id": ev_id, "duplicate": not is_new, "stripe_session_id": order["stripe_session_id"], "status": order["status"]}

    if kind == "resend-event":
        ev_id = stable_event_id("resend", payload, payload.get("event_id") or payload.get("webhook_id"))
        is_new = record_event(conn, event_id=ev_id, event_type="resend_event", source=source, contact_email=None, payload=payload)
        res = apply_resend_event(conn, payload)
        return {"event_id": ev_id, "duplicate": not is_new, **res}

    raise ValueError(f"Unsupported ingest event type: {event_type}")
