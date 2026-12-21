"""PostgreSQL 17 data access, attribution, A/B selection, and DLQ helpers.

Pure stdlib + psycopg2. Zero LLM calls.
"""

from __future__ import annotations

import json
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import Json, RealDictCursor

from crm_templates import (
    all_ab_seed_rows,
    expand_product_equivalents,
    normalize_owned_products,
)

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"

LEGACY_STEP_TO_CRM_STEP: dict[str, str] = {
    "homeowner_day2": "ho_day2",
    "homeowner_day5": "ho_day5",
    "homeowner_day9": "ho_day9",
    "homeowner_day14": "ho_day14",
    "contractor_day2": "ct_day1",
    "contractor_day3": "ct_day3",
    "contractor_day5": "ct_day5",
    "contractor_day9": "ct_day9",
    "contractor_day14": "ct_day14",
    "contractor_day21": "ct_day21",
}
CRM_STEP_TO_LEGACY_STEP: dict[str, str] = {v: k for k, v in LEGACY_STEP_TO_CRM_STEP.items()}

RA_TABLES: dict[str, dict[str, Any]] = {
    "contacts": {
        "pk": "id",
        "pk_type": "int",
        "columns": {
            "id", "email", "name", "phone", "company", "role", "why_motivation",
            "zip_code", "state_code", "first_utm_source", "first_utm_medium",
            "first_utm_campaign", "first_utm_content", "first_video_id",
            "first_landing_page", "first_referrer", "last_utm_source",
            "last_video_id", "unsubscribed", "bounced", "complained",
            "owned_products", "tags", "lifecycle_status", "created_at", "updated_at",
        },
        "writable": {
            "email", "name", "phone", "company", "role", "why_motivation",
            "zip_code", "state_code", "first_utm_source", "first_utm_medium",
            "first_utm_campaign", "first_utm_content", "first_video_id",
            "first_landing_page", "first_referrer", "last_utm_source",
            "last_video_id", "unsubscribed", "bounced", "complained",
            "owned_products", "tags", "lifecycle_status",
        },
        "search_cols": ("email", "name", "company", "lifecycle_status", "first_video_id", "zip_code", "why_motivation"),
        "default_sort": "created_at",
    },
    "deals": {
        "pk": "id",
        "pk_type": "int",
        "columns": {
            "id", "contact_id", "pipeline", "stage", "package_codes",
            "value_cents", "recurring_cents", "source_video_id", "notes",
            "metadata", "created_at", "updated_at",
        },
        "writable": {
            "contact_id", "pipeline", "stage", "package_codes",
            "value_cents", "recurring_cents", "source_video_id", "notes", "metadata",
        },
        "search_cols": ("pipeline", "stage", "source_video_id", "notes"),
        "default_sort": "created_at",
    },
    "orders": {
        "pk": "stripe_session_id",
        "pk_type": "str",
        "columns": {
            "stripe_session_id", "contact_id", "email", "product_keys",
            "amount_cents", "mode", "subscription_id", "status",
            "utm_source", "utm_campaign", "video_id", "recovery_url", "created_at",
        },
        "writable": {
            "status", "recovery_url", "video_id", "utm_source", "utm_campaign",
        },
        "search_cols": ("stripe_session_id", "email", "status", "video_id", "utm_campaign"),
        "default_sort": "created_at",
    },
    "events": {
        "pk": "event_id",
        "pk_type": "str",
        "columns": {
            "event_id", "event_type", "source", "contact_email", "payload",
            "processed_at", "created_at",
        },
        "writable": set(),
        "search_cols": ("event_id", "event_type", "source", "contact_email"),
        "default_sort": "created_at",
    },
    "email_deliveries": {
        "pk": "id",
        "pk_type": "int",
        "columns": {
            "id", "idempotency_key", "contact_id", "email", "lane", "step_id",
            "variant_id", "subject", "resend_email_id", "status", "opened_at",
            "clicked_at", "bounced_at", "complained_at", "converted_order_id",
            "retry_count", "next_retry_at", "last_error", "sent_at", "created_at",
        },
        "writable": {"status", "last_error"},
        "search_cols": ("email", "lane", "step_id", "variant_id", "subject", "status"),
        "default_sort": "created_at",
    },
    "ab_variants": {
        "pk": None,
        "pk_type": "composite",
        "columns": {
            "lane", "step_id", "variant_id", "subject", "sends", "opens",
            "clicks", "conversions", "revenue_cents", "active",
        },
        "writable": {"subject", "active"},
        "search_cols": ("lane", "step_id", "variant_id", "subject"),
        "default_sort": "lane",
    },
}

JSONB_FIELDS = {"owned_products", "tags", "package_codes", "product_keys", "payload", "metadata"}


def connect(cfg: dict[str, Any]):
    return psycopg2.connect(cfg["database_url"], cursor_factory=RealDictCursor)


def ensure_schema(conn) -> None:
    sql = SCHEMA_PATH.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql)
    seed_ab_variants(conn)
    conn.commit()


def seed_ab_variants(conn) -> int:
    rows = all_ab_seed_rows()
    inserted = 0
    with conn.cursor() as cur:
        for lane, step_id, variant_id, subject in rows:
            cur.execute(
                """
                INSERT INTO ab_variants (lane, step_id, variant_id, subject)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (lane, step_id, variant_id) DO NOTHING
                """,
                (lane, step_id, variant_id, subject),
            )
            inserted += cur.rowcount
    return inserted


def _clean_email(raw: str | None) -> str:
    return (raw or "").strip().lower()


def _clean_str(raw: Any, limit: int = 500) -> str | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    return s[:limit]


def _merge_unique_list(existing: Any, additions: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for src in (existing or [], additions):
        for item in src:
            val = str(item).strip()
            if val and val not in seen:
                seen.add(val)
                out.append(val)
    return out


def cancel_pending_deliveries(conn, email: str, reason: str, lane: str | None = None) -> int:
    clean = _clean_email(email)
    if not clean:
        return 0
    with conn.cursor() as cur:
        if lane:
            cur.execute(
                """
                UPDATE email_deliveries
                SET status = 'cancelled', last_error = %s
                WHERE email = %s AND lane = %s AND status IN ('queued', 'retry')
                """,
                (reason, clean, lane),
            )
        else:
            cur.execute(
                """
                UPDATE email_deliveries
                SET status = 'cancelled', last_error = %s
                WHERE email = %s AND status IN ('queued', 'retry')
                """,
                (reason, clean),
            )
        return cur.rowcount


def record_event(
    conn,
    *,
    event_id: str,
    event_type: str,
    source: str,
    contact_email: str | None,
    payload: dict[str, Any],
    processed: bool = True,
) -> bool:
    processed_at = datetime.now(timezone.utc) if processed else None
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO events (event_id, event_type, source, contact_email, payload, processed_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                str(event_id)[:250],
                str(event_type)[:100],
                str(source)[:100],
                _clean_email(contact_email) or None,
                Json(payload),
                processed_at,
            ),
        )
        return cur.rowcount == 1


def upsert_contact(conn, data: dict[str, Any]) -> dict[str, Any]:
    """Idempotently create or update a contact preserving first-touch attribution."""
    email = _clean_email(data.get("email"))
    if not email or "@" not in email:
        raise ValueError("Valid email is required for contact upsert")

    new_owned = [str(x).strip() for x in (data.get("owned_products") or []) if str(x).strip()]
    new_tags = [str(x).strip() for x in (data.get("tags") or []) if str(x).strip()]

    with conn.cursor() as cur:
        cur.execute("SELECT * FROM contacts WHERE email = %s", (email,))
        existing = cur.fetchone()

        if existing is None:
            cur.execute(
                """
                INSERT INTO contacts (
                    email, name, phone, company, role, why_motivation,
                    zip_code, state_code,
                    first_utm_source, first_utm_medium, first_utm_campaign,
                    first_utm_content, first_video_id, first_landing_page,
                    first_referrer, last_utm_source, last_video_id,
                    unsubscribed, bounced, complained,
                    owned_products, tags
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s
                )
                RETURNING *
                """,
                (
                    email,
                    _clean_str(data.get("name"), 200),
                    _clean_str(data.get("phone"), 60),
                    _clean_str(data.get("company"), 200),
                    _clean_str(data.get("role"), 60) or "unknown",
                    _clean_str(data.get("why_motivation"), 200),
                    _clean_str(data.get("zip_code"), 20),
                    _clean_str(data.get("state_code"), 10),
                    _clean_str(data.get("utm_source") or data.get("first_utm_source"), 120),
                    _clean_str(data.get("utm_medium") or data.get("first_utm_medium"), 120),
                    _clean_str(data.get("utm_campaign") or data.get("first_utm_campaign"), 160),
                    _clean_str(data.get("utm_content") or data.get("first_utm_content"), 160),
                    _clean_str(data.get("video_id") or data.get("first_video_id"), 60),
                    _clean_str(data.get("landing_page") or data.get("first_landing_page"), 300),
                    _clean_str(data.get("referrer") or data.get("first_referrer"), 300),
                    _clean_str(data.get("utm_source") or data.get("last_utm_source"), 120),
                    _clean_str(data.get("video_id") or data.get("last_video_id"), 60),
                    bool(data.get("unsubscribed", False)),
                    bool(data.get("bounced", False)),
                    bool(data.get("complained", False)),
                    Json(_merge_unique_list([], new_owned)),
                    Json(_merge_unique_list([], new_tags)),
                ),
            )
            return dict(cur.fetchone())

        merged_owned = _merge_unique_list(existing.get("owned_products"), new_owned)
        merged_tags = _merge_unique_list(existing.get("tags"), new_tags)
        new_role = _clean_str(data.get("role"), 60)
        resolved_role = existing["role"]
        if new_role and new_role != "unknown" and (not resolved_role or resolved_role == "unknown"):
            resolved_role = new_role

        cur.execute(
            """
            UPDATE contacts
            SET
                name = COALESCE(%s, name),
                phone = COALESCE(%s, phone),
                company = COALESCE(%s, company),
                role = %s,
                why_motivation = COALESCE(%s, why_motivation),
                zip_code = COALESCE(%s, zip_code),
                state_code = COALESCE(%s, state_code),
                first_utm_source = COALESCE(first_utm_source, %s),
                first_utm_medium = COALESCE(first_utm_medium, %s),
                first_utm_campaign = COALESCE(first_utm_campaign, %s),
                first_utm_content = COALESCE(first_utm_content, %s),
                first_video_id = COALESCE(first_video_id, %s),
                first_landing_page = COALESCE(first_landing_page, %s),
                first_referrer = COALESCE(first_referrer, %s),
                last_utm_source = COALESCE(%s, last_utm_source),
                last_video_id = COALESCE(%s, last_video_id),
                unsubscribed = unsubscribed OR %s,
                bounced = bounced OR %s,
                complained = complained OR %s,
                owned_products = %s,
                tags = %s,
                updated_at = NOW()
            WHERE id = %s
            RETURNING *
            """,
            (
                _clean_str(data.get("name"), 200),
                _clean_str(data.get("phone"), 60),
                _clean_str(data.get("company"), 200),
                resolved_role or "unknown",
                _clean_str(data.get("why_motivation"), 200),
                _clean_str(data.get("zip_code"), 20),
                _clean_str(data.get("state_code"), 10),
                _clean_str(data.get("utm_source") or data.get("first_utm_source"), 120),
                _clean_str(data.get("utm_medium") or data.get("first_utm_medium"), 120),
                _clean_str(data.get("utm_campaign") or data.get("first_utm_campaign"), 160),
                _clean_str(data.get("utm_content") or data.get("first_utm_content"), 160),
                _clean_str(data.get("video_id") or data.get("first_video_id"), 60),
                _clean_str(data.get("landing_page") or data.get("first_landing_page"), 300),
                _clean_str(data.get("referrer") or data.get("first_referrer"), 300),
                _clean_str(data.get("utm_source") or data.get("last_utm_source"), 120),
                _clean_str(data.get("video_id") or data.get("last_video_id"), 60),
                bool(data.get("unsubscribed", False)),
                bool(data.get("bounced", False)),
                bool(data.get("complained", False)),
                Json(merged_owned),
                Json(merged_tags),
                existing["id"],
            ),
        )
        return dict(cur.fetchone())


def upsert_deal(
    conn,
    *,
    contact_id: int,
    pipeline: str,
    stage: str,
    package_codes: list[str] | None = None,
    value_cents: int = 0,
    recurring_cents: int = 0,
    source_video_id: str | None = None,
    notes: str | None = None,
    metadata: dict[str, Any] | None = None,
    stripe_session_id: str | None = None,
    close_open_pipeline: bool = False,
) -> dict[str, Any]:
    codes = _merge_unique_list([], [str(c) for c in (package_codes or [])])
    meta = dict(metadata or {})
    sid = _clean_str(stripe_session_id or meta.get("stripe_session_id"), 200)
    if sid:
        meta["stripe_session_id"] = sid

    with conn.cursor() as cur:
        def _update_existing(existing_row: Any) -> dict[str, Any]:
            merged_codes = _merge_unique_list(existing_row.get("package_codes"), codes)
            cur.execute(
                """
                UPDATE deals
                SET stage = %s,
                    package_codes = %s,
                    value_cents = GREATEST(value_cents, %s),
                    recurring_cents = GREATEST(recurring_cents, %s),
                    source_video_id = COALESCE(source_video_id, %s),
                    notes = COALESCE(%s, notes),
                    metadata = COALESCE(metadata, '{}'::jsonb) || %s::jsonb,
                    updated_at = NOW()
                WHERE id = %s
                RETURNING *
                """,
                (
                    stage,
                    Json(merged_codes),
                    int(value_cents),
                    int(recurring_cents),
                    source_video_id,
                    notes,
                    Json(meta),
                    existing_row["id"],
                ),
            )
            return dict(cur.fetchone())

        if sid:
            cur.execute("SELECT * FROM deals WHERE metadata->>'stripe_session_id' = %s LIMIT 1", (sid,))
            by_sid = cur.fetchone()
            if by_sid:
                return _update_existing(by_sid)

            if close_open_pipeline:
                cur.execute(
                    """
                    SELECT * FROM deals
                    WHERE contact_id = %s AND pipeline = %s AND stage NOT IN ('won', 'lost')
                    ORDER BY id DESC LIMIT 1
                    """,
                    (contact_id, pipeline),
                )
                open_deal = cur.fetchone()
                if open_deal:
                    return _update_existing(open_deal)

            cur.execute(
                """
                INSERT INTO deals (
                    contact_id, pipeline, stage, package_codes,
                    value_cents, recurring_cents, source_video_id, notes, metadata
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT ((metadata->>'stripe_session_id'))
                    WHERE metadata->>'stripe_session_id' IS NOT NULL AND metadata->>'stripe_session_id' <> ''
                DO UPDATE SET
                    stage = EXCLUDED.stage,
                    package_codes = (
                        SELECT COALESCE(jsonb_agg(DISTINCT elem ORDER BY elem), '[]'::jsonb)
                        FROM jsonb_array_elements_text(deals.package_codes || EXCLUDED.package_codes) AS elem
                    ),
                    value_cents = GREATEST(deals.value_cents, EXCLUDED.value_cents),
                    recurring_cents = GREATEST(deals.recurring_cents, EXCLUDED.recurring_cents),
                    source_video_id = COALESCE(deals.source_video_id, EXCLUDED.source_video_id),
                    notes = COALESCE(EXCLUDED.notes, deals.notes),
                    metadata = COALESCE(deals.metadata, '{}'::jsonb) || EXCLUDED.metadata,
                    updated_at = NOW()
                RETURNING *
                """,
                (contact_id, pipeline, stage, Json(codes), int(value_cents), int(recurring_cents), source_video_id, notes, Json(meta)),
            )
            return dict(cur.fetchone())

        cur.execute(
            "SELECT * FROM deals WHERE contact_id = %s AND pipeline = %s ORDER BY id DESC LIMIT 1",
            (contact_id, pipeline),
        )
        existing = cur.fetchone()
        if existing and existing["stage"] not in ("won", "lost"):
            return _update_existing(existing)

        cur.execute(
            """
            INSERT INTO deals (
                contact_id, pipeline, stage, package_codes,
                value_cents, recurring_cents, source_video_id, notes, metadata
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
            """,
            (contact_id, pipeline, stage, Json(codes), int(value_cents), int(recurring_cents), source_video_id, notes, Json(meta)),
        )
        return dict(cur.fetchone())


def upsert_order(conn, data: dict[str, Any]) -> dict[str, Any]:
    """Idempotently record a Stripe Checkout Session order and reconcile ownership."""
    session_id = _clean_str(data.get("stripe_session_id"), 200)
    email = _clean_email(data.get("email"))
    if not session_id or not email:
        raise ValueError("stripe_session_id and email are required")

    product_keys = _merge_unique_list([], [str(p) for p in (data.get("product_keys") or [])])
    status = (_clean_str(data.get("status"), 40) or "open").lower()
    mode = (_clean_str(data.get("mode"), 40) or "payment").lower()
    amount_cents = int(data.get("amount_cents") or 0)
    video_id = _clean_str(data.get("video_id"), 60)
    utm_source = _clean_str(data.get("utm_source"), 120)
    utm_campaign = _clean_str(data.get("utm_campaign"), 160)
    recovery_url = _clean_str(data.get("recovery_url"), 600)
    subscription_id = _clean_str(data.get("subscription_id"), 120)

    tags: list[str] = []
    if status == "paid":
        tags.append("customer")
    elif status in ("open", "expired"):
        tags.append("checkout_started")
    elif status in ("refunded", "disputed", "past_due", "canceled"):
        tags.append(status)

    contact = upsert_contact(
        conn,
        {
            "email": email,
            "name": data.get("name"),
            "owned_products": product_keys if status == "paid" else [],
            "utm_source": utm_source,
            "utm_campaign": utm_campaign,
            "video_id": video_id,
            "tags": tags,
        },
    )

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO orders (
                stripe_session_id, contact_id, email, product_keys, amount_cents,
                mode, subscription_id, status, utm_source, utm_campaign,
                video_id, recovery_url
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (stripe_session_id) DO UPDATE SET
                contact_id = COALESCE(EXCLUDED.contact_id, orders.contact_id),
                product_keys = CASE
                    WHEN jsonb_array_length(EXCLUDED.product_keys) = 0 THEN orders.product_keys
                    WHEN jsonb_array_length(orders.product_keys) = 0 THEN EXCLUDED.product_keys
                    ELSE (
                        SELECT jsonb_agg(DISTINCT elem ORDER BY elem)
                        FROM jsonb_array_elements_text(orders.product_keys || EXCLUDED.product_keys) AS elem
                    )
                END,
                amount_cents = GREATEST(orders.amount_cents, EXCLUDED.amount_cents),
                subscription_id = COALESCE(EXCLUDED.subscription_id, orders.subscription_id),
                status = CASE
                    WHEN EXCLUDED.status IN (
                        'refunded', 'disputed', 'past_due', 'canceled',
                        'test_refunded', 'test_disputed', 'test_past_due', 'test_canceled'
                    ) THEN EXCLUDED.status
                    WHEN orders.status IN ('refunded', 'disputed', 'test_refunded', 'test_disputed')
                        THEN orders.status
                    WHEN orders.status = 'paid' AND EXCLUDED.status IN ('open', 'expired')
                        THEN 'paid'
                    ELSE EXCLUDED.status
                END,
                utm_source = COALESCE(orders.utm_source, EXCLUDED.utm_source),
                utm_campaign = COALESCE(orders.utm_campaign, EXCLUDED.utm_campaign),
                video_id = COALESCE(orders.video_id, EXCLUDED.video_id),
                recovery_url = COALESCE(EXCLUDED.recovery_url, orders.recovery_url)
            RETURNING *
            """,
            (
                session_id,
                contact["id"],
                email,
                Json(product_keys),
                amount_cents,
                mode,
                subscription_id,
                status,
                utm_source,
                utm_campaign,
                video_id,
                recovery_url,
            ),
        )
        order = dict(cur.fetchone())

        if status == "paid":
            cancel_pending_deliveries(conn, email, "order_paid", lane="abandoned_checkout")
            # Attribute conversion to the most recent sent email delivery within 14 days (if unattributed).
            cur.execute(
                """
                SELECT id, lane, step_id, variant_id
                FROM email_deliveries
                WHERE email = %s
                  AND status = 'sent'
                  AND converted_order_id IS NULL
                  AND sent_at >= NOW() - INTERVAL '14 days'
                ORDER BY sent_at DESC
                LIMIT 1
                """,
                (email,),
            )
            delivery = cur.fetchone()
            if delivery:
                cur.execute(
                    "UPDATE email_deliveries SET converted_order_id = %s WHERE id = %s",
                    (session_id, delivery["id"]),
                )
                cur.execute(
                    """
                    UPDATE ab_variants
                    SET conversions = conversions + 1,
                        revenue_cents = revenue_cents + %s
                    WHERE lane = %s AND step_id = %s AND variant_id = %s
                    """,
                    (amount_cents, delivery["lane"], delivery["step_id"], delivery["variant_id"]),
                )

    return order


def email_has_paid_order(conn, email: str, product_keys: list[str] | None = None) -> bool:
    clean = _clean_email(email)
    wanted = expand_product_equivalents(product_keys)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT product_keys FROM orders WHERE email = %s AND status = 'paid'",
            (clean,),
        )
        rows = cur.fetchall()
    if not rows:
        return False
    if not wanted:
        return True
    return any(expand_product_equivalents(r.get("product_keys")) & wanted for r in rows)


def wilson_lower_bound(score: float, n: int, z: float = 1.96) -> float:
    """Compute Wilson-score lower bound on normalized composite rate in [0, 1]."""
    if n <= 0:
        return 0.0
    p = max(0.0, min(1.0, score / float(n)))
    denom = 1.0 + (z * z) / n
    center = p + (z * z) / (2.0 * n)
    margin = z * math.sqrt((p * (1.0 - p) + (z * z) / (4.0 * n)) / n)
    return max(0.0, (center - margin) / denom)


def score_variant_row(row: dict[str, Any]) -> float:
    """Composite reward: conversions*10 + clicks*2 + opens*0.2, normalized by max per-send reward."""
    sends = int(row.get("sends") or 0)
    if sends <= 0:
        return 0.0
    raw = (
        int(row.get("conversions") or 0) * 10.0
        + int(row.get("clicks") or 0) * 2.0
        + int(row.get("opens") or 0) * 0.2
    )
    # Normalize against theoretical max (12.2 per send: convert + click + open)
    normalized_score = raw / 12.2
    return wilson_lower_bound(normalized_score, sends)


def select_ab_variant(
    conn,
    lane: str,
    step_id: str,
    *,
    min_sends: int = 20,
    epsilon: float = 0.10,
    rng: random.Random | None = None,
) -> dict[str, Any]:
    """Select an email subject variant via Wilson score + 90/10 epsilon-greedy."""
    r = rng or random.Random()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT lane, step_id, variant_id, subject, sends, opens, clicks,
                   conversions, revenue_cents, active
            FROM ab_variants
            WHERE lane = %s AND step_id = %s AND active = TRUE
            ORDER BY variant_id ASC
            """,
            (lane, step_id),
        )
        rows = [dict(x) for x in cur.fetchall()]
    if not rows:
        raise ValueError(f"No active A/B variants found for {lane}/{step_id}")
    if len(rows) == 1:
        return rows[0]

    # Exploration gate: require sends >= min_sends per active variant before promoting a winner.
    if any(int(v["sends"]) < min_sends for v in rows):
        return min(rows, key=lambda v: (int(v["sends"]), v["variant_id"]))

    ranked = sorted(rows, key=lambda v: (score_variant_row(v), int(v["revenue_cents"])), reverse=True)
    if r.random() < epsilon:
        # 10% explore among non-leader variants
        return r.choice(ranked[1:])
    return ranked[0]


def increment_variant_send(conn, lane: str, step_id: str, variant_id: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ab_variants
            SET sends = sends + 1
            WHERE lane = %s AND step_id = %s AND variant_id = %s
            """,
            (lane, step_id, variant_id),
        )


def apply_resend_event(conn, event_payload: dict[str, Any]) -> dict[str, Any]:
    """Process a Resend webhook/log event and auto-suppress bounces/complaints/unsubscribes."""
    ev_type = str(event_payload.get("type") or event_payload.get("event_type") or "").strip().lower()
    data = event_payload.get("data") if isinstance(event_payload.get("data"), dict) else event_payload
    resend_id = _clean_str(data.get("email_id") or data.get("id"), 120)
    to_list = data.get("to") or []
    email = ""
    if isinstance(to_list, list) and to_list:
        email = _clean_email(str(to_list[0]))
    elif isinstance(to_list, str):
        email = _clean_email(to_list)
    if not email:
        email = _clean_email(data.get("email"))

    updated = {"event_type": ev_type, "resend_email_id": resend_id, "email": email, "suppressed": False, "matched": False}
    with conn.cursor() as cur:
        delivery = None
        if resend_id:
            cur.execute("SELECT * FROM email_deliveries WHERE resend_email_id = %s LIMIT 1", (resend_id,))
            delivery = cur.fetchone()
            if delivery:
                updated["matched"] = True
                if not email:
                    email = delivery["email"]

        if ev_type in ("email.delivered", "delivered") and delivery:
            if delivery["status"] in ("queued", "retry"):
                cur.execute(
                    "UPDATE email_deliveries SET status = 'sent', sent_at = COALESCE(sent_at, NOW()), last_error = NULL WHERE id = %s",
                    (delivery["id"],),
                )
        elif ev_type in ("email.opened", "opened") and delivery:
            if delivery["opened_at"] is None:
                cur.execute("UPDATE email_deliveries SET opened_at = NOW() WHERE id = %s", (delivery["id"],))
                cur.execute(
                    "UPDATE ab_variants SET opens = opens + 1 WHERE lane = %s AND step_id = %s AND variant_id = %s",
                    (delivery["lane"], delivery["step_id"], delivery["variant_id"]),
                )
        elif ev_type in ("email.clicked", "clicked") and delivery:
            if delivery["clicked_at"] is None:
                cur.execute("UPDATE email_deliveries SET clicked_at = NOW() WHERE id = %s", (delivery["id"],))
                cur.execute(
                    "UPDATE ab_variants SET clicks = clicks + 1 WHERE lane = %s AND step_id = %s AND variant_id = %s",
                    (delivery["lane"], delivery["step_id"], delivery["variant_id"]),
                )
        elif ev_type in ("email.bounced", "bounced"):
            if delivery:
                cur.execute(
                    "UPDATE email_deliveries SET status = 'bounced', bounced_at = COALESCE(bounced_at, NOW()) WHERE id = %s",
                    (delivery["id"],),
                )
            if email:
                cur.execute("UPDATE contacts SET bounced = TRUE, updated_at = NOW() WHERE email = %s", (email,))
                cancel_pending_deliveries(conn, email, "bounced")
                updated["suppressed"] = True
        elif ev_type in ("email.complained", "complained"):
            if delivery:
                cur.execute(
                    "UPDATE email_deliveries SET status = 'complained', complained_at = COALESCE(complained_at, NOW()) WHERE id = %s",
                    (delivery["id"],),
                )
            if email:
                cur.execute(
                    "UPDATE contacts SET complained = TRUE, unsubscribed = TRUE, updated_at = NOW() WHERE email = %s",
                    (email,),
                )
                cancel_pending_deliveries(conn, email, "complained")
                updated["suppressed"] = True
        elif ev_type in ("email.unsubscribed", "unsubscribed", "unsubscribe"):
            if email:
                cur.execute("UPDATE contacts SET unsubscribed = TRUE, updated_at = NOW() WHERE email = %s", (email,))
                cancel_pending_deliveries(conn, email, "unsubscribed")
                updated["suppressed"] = True

    return updated


def replay_resend_events(conn) -> dict[str, Any]:
    """Idempotently replay stored resend_event rows to hydrate delivery & contact metrics."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT payload FROM events WHERE event_type = 'resend_event' ORDER BY created_at ASC, event_id ASC"
        )
        rows = cur.fetchall()
    by_type: dict[str, int] = {}
    matched = 0
    suppressed = 0
    for r in rows:
        payload = r.get("payload") or {}
        if not isinstance(payload, dict):
            continue
        res = apply_resend_event(conn, payload)
        et = res["event_type"] or "unknown"
        by_type[et] = by_type.get(et, 0) + 1
        if res["matched"]:
            matched += 1
        if res["suppressed"]:
            suppressed += 1
    return {"replayed": len(rows), "matched_deliveries": matched, "suppressed": suppressed, "by_type": by_type}


def enqueue_dlq(conn, *, event_id: str, event_type: str, payload: dict[str, Any], error: str, delay_minutes: int = 5) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dead_letter_queue (event_id, event_type, payload, error, attempts, next_attempt_at)
            VALUES (%s, %s, %s, %s, 1, NOW() + make_interval(mins => %s))
            ON CONFLICT (event_id) DO UPDATE SET
                error = EXCLUDED.error,
                attempts = dead_letter_queue.attempts + 1,
                next_attempt_at = EXCLUDED.next_attempt_at
            """,
            (str(event_id)[:250], str(event_type)[:100], Json(payload), str(error)[:1000], int(delay_minutes)),
        )


def fetch_dlq_due(conn, limit: int = 25) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT * FROM dead_letter_queue
            WHERE resolved_at IS NULL
              AND (next_attempt_at IS NULL OR next_attempt_at <= NOW())
              AND attempts <= 5
            ORDER BY id ASC
            LIMIT %s
            """,
            (int(limit),),
        )
        return [dict(r) for r in cur.fetchall()]


def resolve_dlq(conn, dlq_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute("UPDATE dead_letter_queue SET resolved_at = NOW() WHERE id = %s", (dlq_id,))


def bump_dlq_attempt(conn, dlq_id: int, error: str, attempts: int) -> None:
    backoff_mins = {1: 5, 2: 30, 3: 120, 4: 360}.get(attempts, 720)
    next_at = datetime.now(timezone.utc) + timedelta(minutes=backoff_mins)
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE dead_letter_queue
            SET attempts = attempts + 1, error = %s, next_attempt_at = %s
            WHERE id = %s
            """,
            (str(error)[:1000], next_at, dlq_id),
        )


def record_health_check(conn, *, ok: bool, metrics: dict[str, Any], remediations: list[str]) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO health_checks (ok, metrics, remediations) VALUES (%s, %s, %s)",
            (bool(ok), Json(metrics), Json(remediations)),
        )


def seed_legacy_state(conn, studio_root: Path) -> dict[str, int]:
    """Idempotently seed legacy studio JSON rows without touching existing contacts.updated_at."""
    counts = {"lead_magnet_contacts": 0, "lead_magnet_events": 0, "drip_emails_seeded": 0}
    state_dir = studio_root / "state"

    def _ensure_contact_no_churn(email: str, payload: dict[str, Any]) -> int:
        with conn.cursor() as cur:
            cur.execute("SELECT id, tags FROM contacts WHERE email = %s", (email,))
            row = cur.fetchone()
        if row is not None:
            want_tags = set(payload.get("tags") or [])
            have_tags = set(row.get("tags") or [])
            if want_tags.issubset(have_tags):
                return int(row["id"])
        return int(upsert_contact(conn, {"email": email, **payload})["id"])

    lm_path = state_dir / "lead_magnet_intake.json"
    if lm_path.is_file():
        data = json.loads(lm_path.read_text(encoding="utf-8"))
        for lm_id, rec in (data.get("subscribers") or {}).items():
            if not isinstance(rec, dict) or not rec.get("email"):
                continue
            email = _clean_email(rec.get("email"))
            _ensure_contact_no_churn(
                email,
                {
                    "role": rec.get("role") or "unknown",
                    "zip_code": rec.get("zip_code"),
                    "landing_page": rec.get("source_page"),
                    "tags": [
                        "legacy_seed",
                        f"calc:{rec.get('calculator_slug')}" if rec.get("calculator_slug") else "lead_magnet",
                    ],
                },
            )
            counts["lead_magnet_contacts"] += 1
            if record_event(
                conn,
                event_id=f"legacy_lm_{lm_id}",
                event_type="lead_magnet",
                source="legacy_seed",
                contact_email=email,
                payload=rec,
            ):
                counts["lead_magnet_events"] += 1

    ed_path = state_dir / "email_drip_state.json"
    if ed_path.is_file():
        data = json.loads(ed_path.read_text(encoding="utf-8"))
        for raw_email, steps in (data.get("sent_by_email") or {}).items():
            email = _clean_email(raw_email)
            if not email or "@" not in email:
                continue
            contact_id = _ensure_contact_no_churn(email, {"tags": ["legacy_drip"]})
            if isinstance(steps, dict):
                with conn.cursor() as cur:
                    for step_id, _sent_ts in steps.items():
                        mapped = LEGACY_STEP_TO_CRM_STEP.get(str(step_id), str(step_id))
                        idem = f"legacy:{email}:{step_id}"
                        cur.execute(
                            """
                            INSERT INTO email_deliveries (
                                idempotency_key, contact_id, email, lane, step_id,
                                variant_id, subject, status, sent_at
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s, 'sent', NOW())
                            ON CONFLICT (idempotency_key) DO NOTHING
                            """,
                            (idem, contact_id, email, "legacy", mapped, "v1", str(step_id)),
                        )
                        counts["drip_emails_seeded"] += cur.rowcount

    conn.commit()
    return counts


def revenue_by_video(conn) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COALESCE(NULLIF(o.video_id, ''), NULLIF(c.first_video_id, ''), 'direct') AS video_id,
                COUNT(DISTINCT c.id) AS contacts_count,
                COUNT(o.stripe_session_id) FILTER (WHERE o.status = 'paid') AS paid_orders,
                COALESCE(SUM(o.amount_cents) FILTER (WHERE o.status = 'paid'), 0) AS revenue_cents
            FROM orders o
            FULL OUTER JOIN contacts c ON c.id = o.contact_id
            GROUP BY 1
            ORDER BY revenue_cents DESC, contacts_count DESC
            LIMIT 100
            """
        )
        rows = []
        for r in cur.fetchall():
            d = dict(r)
            d["revenue_usd"] = round(int(d["revenue_cents"]) / 100.0, 2)
            rows.append(d)
        return rows


def funnel_health(conn) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS n FROM contacts")
        contacts_n = int(cur.fetchone()["n"])
        cur.execute("SELECT COUNT(*) AS n FROM contacts WHERE unsubscribed OR bounced OR complained")
        suppressed_n = int(cur.fetchone()["n"])
        cur.execute("SELECT COUNT(*) AS n FROM deals")
        deals_n = int(cur.fetchone()["n"])
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE status = 'paid') AS paid_orders,
                COUNT(*) FILTER (WHERE status = 'open') AS open_orders,
                COUNT(*) FILTER (WHERE status = 'expired') AS expired_orders,
                COUNT(*) FILTER (WHERE status = 'refunded') AS refunded_orders,
                COALESCE(SUM(amount_cents) FILTER (WHERE status = 'paid'), 0) AS total_revenue_cents
            FROM orders
            """
        )
        ord_row = cur.fetchone()
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE status = 'sent') AS sent_n,
                COUNT(*) FILTER (WHERE status = 'retry') AS retry_n,
                COUNT(*) FILTER (WHERE status = 'bounced') AS bounced_n,
                COUNT(*) FILTER (WHERE opened_at IS NOT NULL) AS opened_n,
                COUNT(*) FILTER (WHERE clicked_at IS NOT NULL) AS clicked_n
            FROM email_deliveries
            """
        )
        em_row = cur.fetchone()
        cur.execute("SELECT COUNT(*) AS n FROM dead_letter_queue WHERE resolved_at IS NULL")
        dlq_open = int(cur.fetchone()["n"])
        cur.execute("SELECT COUNT(*) AS n FROM events")
        events_n = int(cur.fetchone()["n"])
        cur.execute("SELECT lane, step_id, variant_id, subject, sends, opens, clicks, conversions, revenue_cents FROM ab_variants ORDER BY lane, step_id, variant_id")
        ab_rows = [dict(x) for x in cur.fetchall()]
        cur.execute("SELECT checked_at, ok, metrics, remediations FROM health_checks ORDER BY id DESC LIMIT 1")
        hc = cur.fetchone()
        cur.execute(
            "SELECT lifecycle_status, COUNT(*) AS n FROM contacts GROUP BY lifecycle_status ORDER BY lifecycle_status"
        )
        status_counts = {str(r["lifecycle_status"]): int(r["n"]) for r in cur.fetchall()}

    return {
        "contacts": contacts_n,
        "suppressed_contacts": suppressed_n,
        "status_counts": status_counts,
        "deals": deals_n,
        "events": events_n,
        "paid_orders": int(ord_row["paid_orders"] or 0),
        "open_orders": int(ord_row["open_orders"] or 0),
        "expired_orders": int(ord_row["expired_orders"] or 0),
        "refunded_orders": int(ord_row["refunded_orders"] or 0),
        "total_revenue_cents": int(ord_row["total_revenue_cents"] or 0),
        "total_revenue_usd": round(int(ord_row["total_revenue_cents"] or 0) / 100.0, 2),
        "emails_sent": int(em_row["sent_n"] or 0),
        "emails_retry": int(em_row["retry_n"] or 0),
        "emails_bounced": int(em_row["bounced_n"] or 0),
        "emails_opened": int(em_row["opened_n"] or 0),
        "emails_clicked": int(em_row["clicked_n"] or 0),
        "dlq_open": dlq_open,
        "ab_variants": ab_rows,
        "last_health_check": dict(hc) if hc else None,
    }


def _row_to_ra(table: str, row: dict[str, Any]) -> dict[str, Any]:
    meta = RA_TABLES[table]
    out = dict(row)
    if meta["pk"] and meta["pk"] != "id":
        out["id"] = out[meta["pk"]]
    elif table == "ab_variants":
        out["id"] = f"{out['lane']}__{out['step_id']}__{out['variant_id']}"
    return out


def ra_list(
    conn,
    table: str,
    *,
    start: int = 0,
    end: int = 25,
    sort_field: str | None = None,
    sort_order: str = "DESC",
    filters: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    if table not in RA_TABLES:
        raise KeyError(table)
    meta = RA_TABLES[table]
    col = sort_field if (sort_field in meta["columns"]) else meta["default_sort"]
    order = "ASC" if str(sort_order).upper() == "ASC" else "DESC"
    limit = max(1, min(500, int(end) - int(start)))
    offset = max(0, int(start))

    where_clauses: list[str] = []
    params: list[Any] = []
    for k, v in (filters or {}).items():
        if k == "q" and v:
            like_parts = [f"COALESCE({sc}::text, '') ILIKE %s" for sc in meta["search_cols"]]
            if like_parts:
                where_clauses.append("(" + " OR ".join(like_parts) + ")")
                params.extend([f"%{v}%"] * len(like_parts))
        elif k in meta["columns"] and v is not None and v != "":
            where_clauses.append(f"{k} = %s")
            params.append(v)

    where_sql = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) AS total FROM {table}{where_sql}", params)
        total = int(cur.fetchone()["total"])
        cur.execute(
            f"SELECT * FROM {table}{where_sql} ORDER BY {col} {order} LIMIT %s OFFSET %s",
            params + [limit, offset],
        )
        rows = [_row_to_ra(table, dict(r)) for r in cur.fetchall()]
    return rows, total


def _pk_where(table: str, record_id: str) -> tuple[str, list[Any]] | None:
    meta = RA_TABLES[table]
    if table == "ab_variants":
        parts = str(record_id).split("__", 2)
        if len(parts) != 3:
            return None
        return "lane = %s AND step_id = %s AND variant_id = %s", parts
    pk_val: Any = int(record_id) if meta["pk_type"] == "int" else str(record_id)
    return f"{meta['pk']} = %s", [pk_val]


def ra_get_one(conn, table: str, record_id: str) -> dict[str, Any] | None:
    if table not in RA_TABLES:
        raise KeyError(table)
    clause = _pk_where(table, record_id)
    if not clause:
        return None
    where_sql, params = clause
    with conn.cursor() as cur:
        cur.execute(f"SELECT * FROM {table} WHERE {where_sql}", params)
        row = cur.fetchone()
    return _row_to_ra(table, dict(row)) if row else None


def ra_create(conn, table: str, data: dict[str, Any]) -> dict[str, Any]:
    if table not in RA_TABLES:
        raise KeyError(table)
    if table == "contacts":
        row = upsert_contact(conn, data)
        conn.commit()
        return _row_to_ra(table, row)
    meta = RA_TABLES[table]
    if not meta["writable"]:
        raise PermissionError(f"Table {table} is read-only")
    cols = [k for k in data.keys() if k in meta["writable"]]
    if not cols:
        raise ValueError("No writable fields supplied")
    vals = [Json(data[c]) if c in JSONB_FIELDS else data[c] for c in cols]
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))}) RETURNING *",
            vals,
        )
        row = dict(cur.fetchone())
    conn.commit()
    return _row_to_ra(table, row)


def ra_update(conn, table: str, record_id: str, data: dict[str, Any]) -> dict[str, Any] | None:
    if table not in RA_TABLES:
        raise KeyError(table)
    meta = RA_TABLES[table]
    if not meta["writable"]:
        raise PermissionError(f"Table {table} is read-only")
    cols = [k for k in data.keys() if k in meta["writable"]]
    if not cols:
        return ra_get_one(conn, table, record_id)
    clause = _pk_where(table, record_id)
    if not clause:
        return None
    where_sql, pk_params = clause
    set_sql = ", ".join(f"{c} = %s" for c in cols)
    if "updated_at" in meta["columns"]:
        set_sql += ", updated_at = NOW()"
    vals = [Json(data[c]) if c in JSONB_FIELDS else data[c] for c in cols]
    with conn.cursor() as cur:
        cur.execute(f"UPDATE {table} SET {set_sql} WHERE {where_sql} RETURNING *", vals + pk_params)
        row = cur.fetchone()
    conn.commit()
    return _row_to_ra(table, dict(row)) if row else None


def ra_delete(conn, table: str, record_id: str) -> dict[str, Any] | None:
    if table not in RA_TABLES:
        raise KeyError(table)
    if not RA_TABLES[table]["writable"]:
        raise PermissionError(f"Table {table} is read-only")
    clause = _pk_where(table, record_id)
    if not clause:
        return None
    where_sql, pk_params = clause
    with conn.cursor() as cur:
        cur.execute(f"DELETE FROM {table} WHERE {where_sql} RETURNING *", pk_params)
        row = cur.fetchone()
    conn.commit()
    return _row_to_ra(table, dict(row)) if row else None
