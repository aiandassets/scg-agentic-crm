#!/usr/bin/env python3
"""Hyper-lightweight 1x/day CRM manager (deterministic, <2s, zero LLM calls).

Strictly read-only on sealcoat_studio files & Gmail drafts:
- NEVER sends outbound emails.
- NEVER modifies sponsor outreach drafts.

Tasks per run:
1. Backfill / sync sponsor prospects & draft/sent/bounced statuses into `contacts` + `deals(pipeline='sponsors')`.
2. Deduplicate & merge contacts (case/whitespace + Gmail dot-duplicates for real contacts), repointing deals/orders/deliveries.
3. Quarantine synthetic/spam-bot addresses (`spam_blocked`, `bounced=TRUE`, `unsubscribed=TRUE`).
4. Recompute canonical `lifecycle_status` across every contact from real DB state.
5. Record one compact summary snapshot in `health_checks`.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

from psycopg2.extras import Json

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from crm_config import load_config  # noqa: E402
from crm_db import (  # noqa: E402
    connect,
    ensure_schema,
    record_health_check,
    upsert_contact,
    upsert_deal,
)

STUDIO_ROOT = Path("/Users/premiumpin/Desktop/BrettSchick/sealcoat_studio")
DEFAULT_PROSPECTS_PATH = STUDIO_ROOT / "config" / "sponsor_prospects.json"
DEFAULT_LEDGER_PATH = STUDIO_ROOT / "state" / "sponsor_outreach_ledger.json"
DEFAULT_FOLLOWUP_PATH = STUDIO_ROOT / "state" / "sponsor_followup_state.json"

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_SYNTHETIC_SUFFIXES = ("@example.com", "@example.org", "@example.net", "@test.local", "@invalid")
_AI_STACK_SKUS = {"SCG-VOICE", "SCG-TALK", "SCG-CRM", "SCG-WEB", "SCG-FULL-AI-STACK", "SCG-LEADS"}

_SPONSOR_STAGE_RANK = {
    "prospect": 0,
    "draft_awaiting_approval": 1,
    "contacted": 2,
    "auto_reply": 2,
    "bounced": 2,
    "replied": 3,
    "won": 4,
}


def canonical_email(raw: str | None) -> str:
    return str(raw or "").strip().lower()


def gmail_dedup_key(email: str) -> str:
    """Return canonical dedup key folding dots and +tags ONLY for gmail/googlemail."""
    em = canonical_email(email)
    if "@" not in em:
        return em
    local, domain = em.split("@", 1)
    if domain in ("gmail.com", "googlemail.com"):
        local = local.split("+", 1)[0].replace(".", "")
        domain = "gmail.com"
    return f"{local}@{domain}"


def is_spam_or_synthetic(email: str) -> bool:
    em = canonical_email(email)
    if not _EMAIL_RE.match(em):
        return True
    if any(em.endswith(sfx) for sfx in _SYNTHETIC_SUFFIXES):
        return True
    if em.startswith("qa-"):
        return True
    local, domain = em.split("@", 1)
    if domain in ("gmail.com", "googlemail.com") and local.count(".") >= 4:
        return True
    return False


def _read_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _map_draft_status_to_stage(raw_status: str) -> str:
    st = str(raw_status or "").strip().lower()
    if st in ("won", "closed_won", "signed", "paid"):
        return "won"
    if st in ("replied", "interested", "negotiating"):
        return "replied"
    if st == "bounced":
        return "bounced"
    if st.startswith("auto_reply"):
        return "auto_reply"
    if st == "sent":
        return "contacted"
    if "draft" in st:
        return "draft_awaiting_approval"
    return "prospect"


def _merge_unique(a: Any, b: Any) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for src in (a, b):
        if not isinstance(src, list):
            continue
        for item in src:
            s = str(item or "").strip()
            if s and s not in seen:
                seen.add(s)
                out.append(s)
    return out


def sync_sponsors(
    conn,
    *,
    prospects_path: Path = DEFAULT_PROSPECTS_PATH,
    ledger_path: Path = DEFAULT_LEDGER_PATH,
    followup_path: Path = DEFAULT_FOLLOWUP_PATH,
    dry_run: bool = False,
) -> dict[str, int]:
    """Read-only ingest of sponsor prospects & outreach ledger into contacts + deals(pipeline='sponsors')."""
    prospects = _read_json(prospects_path).get("prospects") or []
    drafts = _read_json(ledger_path).get("drafts") or []
    followups = _read_json(followup_path).get("followups") or []

    by_email: dict[str, dict[str, Any]] = {}

    def _slot(email: str, company: str = "") -> dict[str, Any]:
        rec = by_email.setdefault(
            email,
            {
                "email": email,
                "company": company,
                "category": "",
                "tier": "",
                "stage": "prospect",
                "bounced": False,
                "tags": ["sponsor"],
                "notes": [],
            },
        )
        if company and not rec["company"]:
            rec["company"] = company
        return rec

    for p in prospects:
        if not isinstance(p, dict):
            continue
        em = canonical_email(p.get("contact_email") or p.get("email"))
        if not em or "@" not in em:
            continue
        rec = _slot(em, str(p.get("company") or "").strip())
        cat = str(p.get("category") or "").strip()
        tier = str(p.get("recommended_tier") or "").strip()
        if cat:
            rec["category"] = cat
            rec["tags"] = _merge_unique(rec["tags"], [f"sponsor_cat:{cat}"])
        if tier:
            rec["tier"] = tier
            rec["tags"] = _merge_unique(rec["tags"], [f"sponsor_tier:{tier}"])
        if p.get("pitch_angle"):
            rec["notes"].append(str(p["pitch_angle"])[:180])

    for d in drafts:
        if not isinstance(d, dict):
            continue
        em = canonical_email(d.get("to_email") or d.get("email"))
        if not em or "@" not in em:
            continue
        rec = _slot(em, str(d.get("company") or "").strip())
        stage = _map_draft_status_to_stage(str(d.get("status") or ""))
        if _SPONSOR_STAGE_RANK.get(stage, 0) >= _SPONSOR_STAGE_RANK.get(rec["stage"], 0):
            rec["stage"] = stage
        if stage == "bounced":
            rec["bounced"] = True
            rec["tags"] = _merge_unique(rec["tags"], ["sponsor_bounced"])
        elif stage == "auto_reply":
            rec["tags"] = _merge_unique(rec["tags"], ["sponsor_auto_reply"])
        elif stage == "contacted":
            rec["tags"] = _merge_unique(rec["tags"], ["sponsor_contacted"])
        elif stage == "draft_awaiting_approval":
            rec["tags"] = _merge_unique(rec["tags"], ["sponsor_draft_ready"])

    for f in followups:
        if not isinstance(f, dict):
            continue
        em = canonical_email(f.get("to_email") or f.get("email"))
        if not em or "@" not in em:
            continue
        rec = _slot(em, str(f.get("company") or "").strip())
        if _SPONSOR_STAGE_RANK.get("contacted", 0) > _SPONSOR_STAGE_RANK.get(rec["stage"], 0):
            rec["stage"] = "contacted"

    contacts_synced = 0
    deals_synced = 0
    if dry_run:
        return {"sponsor_contacts_seen": len(by_email), "contacts_synced": 0, "deals_synced": 0}

    for rec in by_email.values():
        contact = upsert_contact(
            conn,
            {
                "email": rec["email"],
                "company": rec["company"] or None,
                "role": "sponsor",
                "bounced": rec["bounced"],
                "tags": rec["tags"],
            },
        )
        contacts_synced += 1
        note_str = " | ".join(dict.fromkeys(rec["notes"]))[:400] or None
        upsert_deal(
            conn,
            contact_id=contact["id"],
            pipeline="sponsors",
            stage=rec["stage"],
            package_codes=[rec["tier"]] if rec["tier"] else ["sponsor"],
            value_cents=0,
            recurring_cents=0,
            notes=note_str,
        )
        deals_synced += 1

    return {"sponsor_contacts_seen": len(by_email), "contacts_synced": contacts_synced, "deals_synced": deals_synced}


def dedup_and_merge_contacts(conn, *, dry_run: bool = False) -> int:
    """Merge duplicate contacts (whitespace/case or non-spam Gmail dot/plus dupes) into oldest ID."""
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM contacts ORDER BY id ASC")
        rows = [dict(r) for r in cur.fetchall()]

    groups: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        em = canonical_email(row.get("email"))
        if is_spam_or_synthetic(em):
            continue
        key = gmail_dedup_key(em)
        groups.setdefault(key, []).append(row)

    merged_count = 0
    for dupes in groups.values():
        if len(dupes) < 2:
            continue
        primary = dupes[0]
        extras = dupes[1:]
        merged_count += len(extras)
        if dry_run:
            continue
        tags = list(primary.get("tags") or [])
        owned = list(primary.get("owned_products") or [])
        fields: dict[str, Any] = {
            "name": primary.get("name"),
            "phone": primary.get("phone"),
            "company": primary.get("company"),
            "why_motivation": primary.get("why_motivation"),
            "zip_code": primary.get("zip_code"),
            "state_code": primary.get("state_code"),
            "first_utm_source": primary.get("first_utm_source"),
            "first_video_id": primary.get("first_video_id"),
            "unsubscribed": bool(primary.get("unsubscribed")),
            "bounced": bool(primary.get("bounced")),
            "complained": bool(primary.get("complained")),
        }
        for ex in extras:
            tags = _merge_unique(tags, ex.get("tags"))
            owned = _merge_unique(owned, ex.get("owned_products"))
            for k in ("name", "phone", "company", "why_motivation", "zip_code", "state_code", "first_utm_source", "first_video_id"):
                if not fields[k] and ex.get(k):
                    fields[k] = ex[k]
            fields["unsubscribed"] = fields["unsubscribed"] or bool(ex.get("unsubscribed"))
            fields["bounced"] = fields["bounced"] or bool(ex.get("bounced"))
            fields["complained"] = fields["complained"] or bool(ex.get("complained"))
            with conn.cursor() as cur:
                cur.execute("UPDATE deals SET contact_id = %s WHERE contact_id = %s", (primary["id"], ex["id"]))
                cur.execute("UPDATE orders SET contact_id = %s WHERE contact_id = %s", (primary["id"], ex["id"]))
                cur.execute("UPDATE email_deliveries SET contact_id = %s WHERE contact_id = %s", (primary["id"], ex["id"]))
                cur.execute("DELETE FROM contacts WHERE id = %s", (ex["id"],))
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE contacts
                SET name = %s, phone = %s, company = %s, why_motivation = %s,
                    zip_code = %s, state_code = %s,
                    first_utm_source = %s, first_video_id = %s,
                    unsubscribed = %s, bounced = %s, complained = %s,
                    owned_products = %s, tags = %s, updated_at = NOW()
                WHERE id = %s
                """,
                (
                    fields["name"], fields["phone"], fields["company"], fields["why_motivation"],
                    fields["zip_code"], fields["state_code"],
                    fields["first_utm_source"], fields["first_video_id"],
                    fields["unsubscribed"], fields["bounced"], fields["complained"],
                    Json(owned), Json(tags), primary["id"],
                ),
            )
    return merged_count


def compute_lifecycle_status(
    contact: dict[str, Any],
    *,
    deals: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    deliveries: list[dict[str, Any]],
) -> str:
    """Deterministically derive one canonical lifecycle_status from real CRM rows."""
    email = canonical_email(contact.get("email"))
    if is_spam_or_synthetic(email):
        return "spam_blocked"
    if contact.get("bounced"):
        return "bounced"
    if contact.get("unsubscribed") or contact.get("complained"):
        return "suppressed_unsub"

    owned = {str(p) for p in (contact.get("owned_products") or [])}
    paid_orders = [o for o in orders if str(o.get("status") or "").lower() == "paid"]
    if (owned & _AI_STACK_SKUS) or any(str(o.get("mode") or "") == "subscription" for o in paid_orders):
        return "vip_retainer"
    if owned or paid_orders:
        return "customer"

    if any(str(o.get("status") or "").lower() in ("expired", "open") for o in orders):
        return "checkout_abandoned"

    if any(str(d.get("pipeline") or "") == "ai_stack" and str(d.get("stage") or "") not in ("lost",) for d in deals):
        return "qualified_hand_raiser"

    sponsor_deals = [d for d in deals if str(d.get("pipeline") or "") == "sponsors"]
    if sponsor_deals or str(contact.get("role") or "") == "sponsor":
        stages = {str(d.get("stage") or "") for d in sponsor_deals}
        if "won" in stages:
            return "sponsor_won"
        if "replied" in stages:
            return "sponsor_replied"
        if "contacted" in stages or "auto_reply" in stages:
            return "sponsor_contacted"
        if "draft_awaiting_approval" in stages:
            return "sponsor_draft_ready"
        return "sponsor_prospect"

    if any(d.get("opened_at") or d.get("clicked_at") for d in deliveries):
        return "engaged"
    if any(str(d.get("status") or "") == "sent" for d in deliveries):
        return "nurturing"
    return "new_lead"


def quarantine_and_update_statuses(conn, *, dry_run: bool = False) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM contacts ORDER BY id ASC")
        contacts = [dict(r) for r in cur.fetchall()]
        cur.execute("SELECT contact_id, pipeline, stage FROM deals")
        deals_by_cid: dict[int, list[dict[str, Any]]] = {}
        for d in cur.fetchall():
            deals_by_cid.setdefault(int(d["contact_id"]), []).append(dict(d))
        cur.execute("SELECT contact_id, status, mode FROM orders WHERE contact_id IS NOT NULL")
        orders_by_cid: dict[int, list[dict[str, Any]]] = {}
        for o in cur.fetchall():
            orders_by_cid.setdefault(int(o["contact_id"]), []).append(dict(o))
        cur.execute("SELECT contact_id, status, opened_at, clicked_at FROM email_deliveries")
        deliv_by_cid: dict[int, list[dict[str, Any]]] = {}
        for dl in cur.fetchall():
            deliv_by_cid.setdefault(int(dl["contact_id"]), []).append(dict(dl))

    spam_quarantined = 0
    statuses_changed = 0
    status_counts: dict[str, int] = {}

    for c in contacts:
        cid = int(c["id"])
        new_status = compute_lifecycle_status(
            c,
            deals=deals_by_cid.get(cid, []),
            orders=orders_by_cid.get(cid, []),
            deliveries=deliv_by_cid.get(cid, []),
        )
        status_counts[new_status] = status_counts.get(new_status, 0) + 1
        old_status = str(c.get("lifecycle_status") or "")
        is_spam = new_status == "spam_blocked"
        needs_quarantine = is_spam and (not c.get("bounced") or not c.get("unsubscribed"))
        if needs_quarantine:
            spam_quarantined += 1
        if new_status != old_status or needs_quarantine:
            statuses_changed += 1
            if not dry_run:
                tags = _merge_unique(c.get("tags"), ["spam_blocked"] if is_spam else [])
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE contacts
                        SET lifecycle_status = %s,
                            bounced = CASE WHEN %s THEN TRUE ELSE bounced END,
                            unsubscribed = CASE WHEN %s THEN TRUE ELSE unsubscribed END,
                            tags = %s,
                            updated_at = NOW()
                        WHERE id = %s
                        """,
                        (new_status, is_spam, is_spam, Json(tags), cid),
                    )

    return {
        "total_contacts": len(contacts),
        "spam_quarantined": spam_quarantined,
        "statuses_changed": statuses_changed,
        "status_counts": dict(sorted(status_counts.items())),
    }


def run_daily_hygiene(
    conn,
    *,
    prospects_path: Path = DEFAULT_PROSPECTS_PATH,
    ledger_path: Path = DEFAULT_LEDGER_PATH,
    followup_path: Path = DEFAULT_FOLLOWUP_PATH,
    dry_run: bool = False,
) -> dict[str, Any]:
    ensure_schema(conn)
    sponsor_res = sync_sponsors(
        conn,
        prospects_path=prospects_path,
        ledger_path=ledger_path,
        followup_path=followup_path,
        dry_run=dry_run,
    )
    merged = dedup_and_merge_contacts(conn, dry_run=dry_run)
    status_res = quarantine_and_update_statuses(conn, dry_run=dry_run)
    summary = {
        "ok": True,
        "dry_run": dry_run,
        "sponsor_sync": sponsor_res,
        "duplicates_merged": merged,
        **status_res,
    }
    if not dry_run:
        record_health_check(conn, ok=True, metrics={"daily_hygiene": summary}, remediations=[])
        conn.commit()
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Daily hyper-lightweight SCG CRM hygiene & sponsor pipeline sync.")
    parser.add_argument("--dry-run", action="store_true", help="Inspect without writing.")
    parser.add_argument("--run", action="store_true", help="Apply sponsor sync, dedup, spam quarantine, and status updates.")
    args = parser.parse_args(argv)
    dry = bool(args.dry_run) or not bool(args.run)
    cfg = load_config()
    with connect(cfg) as conn:
        res = run_daily_hygiene(conn, dry_run=dry)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
