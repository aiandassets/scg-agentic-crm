"""Regression tests for SCG Agentic CRM backend.

Runs against local PostgreSQL 17 using isolated test prefixes and cleans up all
synthetic rows automatically so live CRM data remains spotless.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import random
import re
import sys
import threading
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from crm_config import load_config
from crm_daemon import _eligible_lanes_for_contact, parse_marker_lines
from crm_db import (
    apply_resend_event,
    connect,
    email_has_paid_order,
    enqueue_dlq,
    ensure_schema,
    fetch_dlq_due,
    ra_delete,
    record_event,
    resolve_dlq,
    select_ab_variant,
    upsert_contact,
    upsert_order,
)
from crm_ingest import ingest_event
from crm_server import create_server
from crm_templates import (
    CAN_SPAM_ADDRESS,
    DRIP_STEPS,
    next_unowned_contractor_offer,
    owns_any_ai_stack,
    render_email,
)


class TestTemplatesAndEvergreenCopy(unittest.TestCase):
    def test_evergreen_copy_and_compliance_rules(self) -> None:
        banned_patterns = [
            r"\b202[5-7]\b",
            r"zero fluff",
            r"a2p\s*10dlc",
            r"starter blueprint",
            r"sha-256",
        ]
        all_bodies = []
        for step in DRIP_STEPS:
            for _vid, subject in step.subjects:
                rendered = render_email(
                    lane=step.lane,
                    step_id=step.step_id,
                    subject=subject,
                    contact_name="Alex Tester",
                    why_motivation="Time Freedom",
                    owned_products=[],
                    sku="SCG-VOICE",
                )
                combined = f"{rendered['subject']}\n{rendered['text']}\n{rendered['html']}"
                all_bodies.append(combined)
                for pat in banned_patterns:
                    self.assertIsNone(
                        re.search(pat, combined, flags=re.IGNORECASE),
                        f"Banned pattern {pat!r} found in {step.lane}/{step.step_id}",
                    )
                self.assertIn(CAN_SPAM_ADDRESS, rendered["text"])
                self.assertIn("UNSUBSCRIBE", rendered["text"])
                self.assertIn(CAN_SPAM_ADDRESS, rendered["html"])
        joined = "\n".join(all_bodies)
        self.assertIn("24 hours to walk, 48 hours to drive", joined)
        self.assertIn("24 hours before and 24 hours after", joined)
        self.assertIn("carrier texting approval", joined)
        self.assertIn("brettschick-20", joined)
        self.assertIn("J9CGJJGP", joined)
        self.assertIn("skool.com/the-sealcoat-guru-academy-4079", joined)

    def test_motivation_branching(self) -> None:
        hooks = {}
        for why in ("Time Freedom", "AI Anxiety", "Family Legacy", "Side Income"):
            out = render_email(
                lane="contractor",
                step_id="ct_day1",
                subject="Test",
                why_motivation=why,
            )
            hooks[why] = out["text"]
        self.assertEqual(len(set(hooks.values())), 4)
        self.assertIn("schedule", hooks["Time Freedom"].lower())
        self.assertIn("desk jobs", hooks["AI Anxiety"].lower())
        self.assertIn("family", hooks["Family Legacy"].lower())
        self.assertIn("weekend cash flow", hooks["Side Income"].lower())

    def test_owned_product_suppression_ladder(self) -> None:
        k1, _l1, _u1 = next_unowned_contractor_offer([], "blueprint_29")
        self.assertEqual(k1, "blueprint_29")
        k2, _l2, _u2 = next_unowned_contractor_offer(["blueprint_29"], "blueprint_29")
        self.assertEqual(k2, "sales_training_67")
        k3, _l3, _u3 = next_unowned_contractor_offer(["blueprint_29", "sales_training_67", "skool_49", "pro_199"], "blueprint_29")
        self.assertEqual(k3, "SCG-FULL-AI-STACK")
        self.assertTrue(owns_any_ai_stack(["SCG-CRM"]))
        self.assertFalse(owns_any_ai_stack(["blueprint_29"]))

        # AI VSL lane suppressed when any AI Stack SKU is owned
        lanes_open = _eligible_lanes_for_contact({"role": "contractor", "tags": ["ai_waitlist", "sku:SCG-VOICE"], "owned_products": []})
        self.assertTrue(any(l[0] == "ai_vsl" for l in lanes_open))
        lanes_owned = _eligible_lanes_for_contact({"role": "contractor", "tags": ["ai_waitlist", "sku:SCG-VOICE"], "owned_products": ["SCG-VOICE"]})
        self.assertFalse(any(l[0] == "ai_vsl" for l in lanes_owned))


class TestMarkerParser(unittest.TestCase):
    def test_parse_all_markers(self) -> None:
        lines = [
            json.dumps({"message": '[SEALCOAT_LEAD_MAGNET] {"lead_magnet_id":"lm_1","email":"a@example.com","role":"homeowner"}'}),
            json.dumps({"message": '[SEALCOAT_AI_WAITLIST] {"email":"b@example.com","packages":["SCG-VOICE"]}'}),
            json.dumps({"message": '[SEALCOAT_QUOTE_LEAD] {"email":"c@example.com","zip_code":"19901"}'}),
            json.dumps({"message": '[SEALCOAT_VIDEO_SUBMISSION] {"submission_id":"sub_1","email":"d@example.com","creator_type":"pro_sealcoater"}'}),
            json.dumps({"message": '[SEALCOAT_ABANDONED_CHECKOUT] {"stripe_session_id":"cs_1","email":"e@example.com","status":"open"}'}),
            json.dumps({"message": '[SEALCOAT_RESEND_EVENT] {"type":"email.bounced","data":{"to":["f@example.com"]}}'}),
            json.dumps({"message": 'SCG_STRIPE_FULFILLMENT_EVENT: {"stripe_session_id":"cs_2","email":"g@example.com","status":"paid","amount_cents":6700}'}),
        ]
        parsed = parse_marker_lines("\n".join(lines))
        types = [p[0] for p in parsed]
        self.assertEqual(
            types,
            [
                "lead-magnet",
                "ai-waitlist",
                "quote-lead",
                "video-submission",
                "abandoned-checkout",
                "resend-event",
                "stripe-event",
            ],
        )

    def test_parse_vercel_cli_nested_data_message_envelope(self) -> None:
        lines = [
            json.dumps({
                "type": "log",
                "data": {
                    "timestamp": "2026-12-21T16:10:00.000Z",
                    "message": '[SEALCOAT_LEAD_MAGNET] {"lead_magnet_id":"lm_3a74a5c745dc","email":"lead@example.com","role":"contractor","why_motivation":"More time freedom and control of my schedule","video_id":"LZFb3gsQvcw"}',
                },
            }),
            json.dumps({
                "type": "log",
                "data": {
                    "timestamp": "2026-12-21T16:10:05.000Z",
                    "message": '[SEALCOAT_AI_WAITLIST] {"waitlist_id":"scgw_02db8365a9c2","email":"waitlist@example.com","packages":["SCG-FULL-AI-STACK"]}',
                },
            }),
            json.dumps({
                "type": "log",
                "stdout": '[SEALCOAT_QUOTE_LEAD] {"lead_id":"ql_99","email":"q@example.com","zip_code":"19901"}',
            }),
        ]
        parsed = parse_marker_lines("\n".join(lines))
        self.assertEqual([p[0] for p in parsed], ["lead-magnet", "ai-waitlist", "quote-lead"])
        self.assertEqual(parsed[0][1]["lead_magnet_id"], "lm_3a74a5c745dc")
        self.assertEqual(parsed[0][1]["why_motivation"], "More time freedom and control of my schedule")
        self.assertEqual(parsed[0][1]["video_id"], "LZFb3gsQvcw")
        self.assertEqual(parsed[1][1]["waitlist_id"], "scgw_02db8365a9c2")


class TestPostgresAndServer(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.cfg = load_config()
        with connect(cls.cfg) as conn:
            ensure_schema(conn)
        cls.prefix = f"ut_{uuid.uuid4().hex[:8]}"
        cls.server = create_server(cls.cfg, host="127.0.0.1", port=0)
        cls.port = cls.server.server_address[1]
        cls.base_url = f"http://127.0.0.1:{cls.port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        with connect(cls.cfg) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM email_deliveries WHERE email LIKE %s", (f"{cls.prefix}%",))
                cur.execute("DELETE FROM orders WHERE stripe_session_id LIKE %s OR email LIKE %s", (f"{cls.prefix}%", f"{cls.prefix}%"))
                cur.execute("DELETE FROM events WHERE event_id LIKE %s OR contact_email LIKE %s", (f"%{cls.prefix}%", f"{cls.prefix}%"))
                cur.execute("DELETE FROM dead_letter_queue WHERE event_id LIKE %s", (f"{cls.prefix}%",))
                cur.execute("DELETE FROM contacts WHERE email LIKE %s", (f"{cls.prefix}%",))
                cur.execute("DELETE FROM ab_variants WHERE lane = %s", (f"test_{cls.prefix}",))
            conn.commit()

    def test_idempotent_upsert_preserves_first_touch(self) -> None:
        email = f"{self.prefix}_first@example.invalid"
        with connect(self.cfg) as conn:
            c1 = upsert_contact(conn, {
                "email": email,
                "role": "unknown",
                "utm_source": "youtube",
                "video_id": "VID_FIRST",
                "owned_products": ["blueprint_29"],
                "tags": ["t1"],
            })
            c2 = upsert_contact(conn, {
                "email": email,
                "role": "contractor",
                "utm_source": "email",
                "video_id": "VID_SECOND",
                "owned_products": ["sales_training_67", "blueprint_29"],
                "tags": ["t2"],
            })
            self.assertEqual(c1["id"], c2["id"])
            self.assertEqual(c2["role"], "contractor")
            self.assertEqual(c2["first_utm_source"], "youtube")
            self.assertEqual(c2["first_video_id"], "VID_FIRST")
            self.assertEqual(c2["last_utm_source"], "email")
            self.assertEqual(c2["last_video_id"], "VID_SECOND")
            self.assertEqual(set(c2["owned_products"]), {"blueprint_29", "sales_training_67"})
            self.assertEqual(set(c2["tags"]), {"t1", "t2"})
            ev_id = f"{self.prefix}_ev1"
            self.assertTrue(record_event(conn, event_id=ev_id, event_type="t", source="test", contact_email=email, payload={"a": 1}))
            self.assertFalse(record_event(conn, event_id=ev_id, event_type="t", source="test", contact_email=email, payload={"a": 2}))
            conn.commit()

    def test_abandoned_cart_cancelled_on_paid_order(self) -> None:
        email = f"{self.prefix}_cart@example.invalid"
        with connect(self.cfg) as conn:
            contact = upsert_contact(conn, {"email": email, "role": "contractor"})
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO email_deliveries (
                        idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status
                    )
                    VALUES (%s, %s, %s, 'abandoned_checkout', 'ab_hr1', 'v1', 'Saved cart', 'queued')
                    """,
                    (f"{self.prefix}_ab_key", contact["id"], email),
                )
            upsert_order(conn, {
                "stripe_session_id": f"{self.prefix}_cs_open",
                "email": email,
                "product_keys": ["blueprint_29"],
                "amount_cents": 2900,
                "status": "open",
            })
            self.assertFalse(email_has_paid_order(conn, email, ["blueprint_29"]))
            upsert_order(conn, {
                "stripe_session_id": f"{self.prefix}_cs_paid",
                "email": email,
                "product_keys": ["blueprint_29"],
                "amount_cents": 2900,
                "status": "paid",
            })
            self.assertTrue(email_has_paid_order(conn, email, ["blueprint_29"]))
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM email_deliveries WHERE idempotency_key = %s", (f"{self.prefix}_ab_key",))
                self.assertEqual(cur.fetchone()["status"], "cancelled")
            conn.commit()

    def test_wilson_ab_promotion_and_exploration_gate(self) -> None:
        lane = f"test_{self.prefix}"
        with connect(self.cfg) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ab_variants (lane, step_id, variant_id, subject, sends, opens, clicks, conversions)
                    VALUES (%s, 's1', 'v1', 'Weak', 10, 1, 0, 0),
                           (%s, 's1', 'v2', 'Strong', 25, 20, 15, 5)
                    """,
                    (lane, lane),
                )
            # Because v1 has sends < 20, selector MUST explore v1
            picked_explore = select_ab_variant(conn, lane, "s1", min_sends=20, epsilon=0.0, rng=random.Random(1))
            self.assertEqual(picked_explore["variant_id"], "v1")

            with conn.cursor() as cur:
                cur.execute("UPDATE ab_variants SET sends = 25 WHERE lane = %s AND variant_id = 'v1'", (lane,))
            picked_exploit = select_ab_variant(conn, lane, "s1", min_sends=20, epsilon=0.0, rng=random.Random(1))
            self.assertEqual(picked_exploit["variant_id"], "v2")
            conn.commit()

    def test_bounce_and_complaint_suppression(self) -> None:
        email = f"{self.prefix}_bounce@example.invalid"
        with connect(self.cfg) as conn:
            upsert_contact(conn, {"email": email, "role": "homeowner"})
            res_b = apply_resend_event(conn, {"type": "email.bounced", "data": {"to": [email]}})
            self.assertTrue(res_b["suppressed"])
            res_c = apply_resend_event(conn, {"type": "email.complained", "data": {"to": [email]}})
            self.assertTrue(res_c["suppressed"])
            with conn.cursor() as cur:
                cur.execute("SELECT bounced, complained, unsubscribed FROM contacts WHERE email = %s", (email,))
                row = cur.fetchone()
                self.assertTrue(row["bounced"])
                self.assertTrue(row["complained"])
                self.assertTrue(row["unsubscribed"])
            conn.commit()

    def test_dlq_enqueue_fetch_resolve(self) -> None:
        ev_id = f"{self.prefix}_dlq_1"
        with connect(self.cfg) as conn:
            enqueue_dlq(conn, event_id=ev_id, event_type="lead-magnet", payload={"email": f"{self.prefix}_dlq@example.invalid"}, error="boom", delay_minutes=0)
            due = fetch_dlq_due(conn, limit=50)
            matched = [d for d in due if d["event_id"] == ev_id]
            self.assertEqual(len(matched), 1)
            ingest_event(conn, matched[0]["event_type"], matched[0]["payload"], source="dlq_test")
            resolve_dlq(conn, matched[0]["id"])
            due_after = fetch_dlq_due(conn, limit=50)
            self.assertFalse(any(d["event_id"] == ev_id for d in due_after))
            conn.commit()

    def test_http_health_ingest_auth_and_ra_rest(self) -> None:
        # 1) Health check
        with urllib.request.urlopen(f"{self.base_url}/v1/health", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            body = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(body["ok"])
            self.assertEqual(body["db"], "ok")

        # 2) Unauthorized ingest rejected
        email = f"{self.prefix}_http@example.invalid"
        raw = json.dumps({"email": email, "role": "contractor", "video_id": "VID_HTTP"}).encode("utf-8")
        req_unauth = urllib.request.Request(
            f"{self.base_url}/v1/ingest/lead-magnet",
            data=raw,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req_unauth, timeout=5)
        self.assertEqual(ctx.exception.code, 401)

        # 3) HMAC-authenticated ingest accepted
        sig = hmac.new(self.cfg["hmac_secret"].encode("utf-8"), raw, hashlib.sha256).hexdigest()
        req_hmac = urllib.request.Request(
            f"{self.base_url}/v1/ingest/lead-magnet",
            data=raw,
            headers={"Content-Type": "application/json", "X-SCG-Signature": f"sha256={sig}"},
            method="POST",
        )
        with urllib.request.urlopen(req_hmac, timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            data = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(data["ok"])
            contact_id = data["contact_id"]

        # 4) Bearer-authenticated ingest duplicate check
        req_bearer = urllib.request.Request(
            f"{self.base_url}/v1/ingest/lead-magnet",
            data=raw,
            headers={"Content-Type": "application/json", "Authorization": f"Bearer {self.cfg['ingest_token']}"},
            method="POST",
        )
        with urllib.request.urlopen(req_bearer, timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            data = json.loads(resp.read().decode("utf-8"))
            self.assertTrue(data["duplicate"])

        # 5) React-Admin list/read/analytics
        with urllib.request.urlopen(f"{self.base_url}/v1/ra/contacts?_start=0&_end=10&q={self.prefix}_http", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIsNotNone(resp.headers.get("X-Total-Count"))
            rows = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["id"], contact_id)

        with urllib.request.urlopen(f"{self.base_url}/v1/analytics/revenue-by-video", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertTrue(json.loads(resp.read().decode("utf-8"))["ok"])

        with urllib.request.urlopen(f"{self.base_url}/v1/analytics/funnel-health", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertTrue(json.loads(resp.read().decode("utf-8"))["ok"])

        # Cleanup via ra_delete
        with connect(self.cfg) as conn:
            ra_delete(conn, "contacts", str(contact_id))


class TestDailyHygieneAndStatuses(unittest.TestCase):
    def test_spam_quarantine_dedup_merge_and_lifecycle_statuses(self) -> None:
        from crm_daily_hygiene import (
            compute_lifecycle_status,
            dedup_and_merge_contacts,
            is_spam_or_synthetic,
            quarantine_and_update_statuses,
        )

        self.assertTrue(is_spam_or_synthetic("alahuv.o.h.ep.i.765@gmail.com"))
        self.assertFalse(is_spam_or_synthetic("brett.schick@gmail.com"))
        self.assertEqual(
            compute_lifecycle_status({"email": "a@b.com", "owned_products": ["SCG-VOICE"]}, deals=[], orders=[], deliveries=[]),
            "vip_retainer",
        )
        self.assertEqual(
            compute_lifecycle_status({"email": "a@b.com", "owned_products": ["blueprint_29"]}, deals=[], orders=[], deliveries=[]),
            "customer",
        )
        self.assertEqual(
            compute_lifecycle_status({"email": "a@b.com", "role": "sponsor"}, deals=[{"pipeline": "sponsors", "stage": "contacted"}], orders=[], deliveries=[]),
            "sponsor_contacted",
        )

        cfg = load_config()
        pfx = f"hyg_{uuid.uuid4().hex[:6]}"
        with connect(cfg) as conn:
            ensure_schema(conn)
            c1 = upsert_contact(conn, {"email": f"{pfx}.user@gmail.com", "name": "Dup One", "role": "contractor"})
            c2 = upsert_contact(conn, {"email": f"{pfx}user@gmail.com", "phone": "302-555-0100", "role": "contractor", "tags": ["merged_tag"]})
            spam_c = upsert_contact(conn, {"email": f"a.b.c.d.e.{pfx}@gmail.com", "role": "unknown"})
            try:
                merged = dedup_and_merge_contacts(conn, dry_run=False)
                self.assertGreaterEqual(merged, 1)
                with conn.cursor() as cur:
                    cur.execute("SELECT phone, tags FROM contacts WHERE id = %s", (c1["id"],))
                    kept = cur.fetchone()
                    self.assertEqual(kept["phone"], "302-555-0100")
                    self.assertIn("merged_tag", kept["tags"])
                    cur.execute("SELECT COUNT(*) AS n FROM contacts WHERE id = %s", (c2["id"],))
                    self.assertEqual(cur.fetchone()["n"], 0)
                qres = quarantine_and_update_statuses(conn, dry_run=False)
                self.assertGreaterEqual(qres["total_contacts"], 2)
                with conn.cursor() as cur:
                    cur.execute("SELECT lifecycle_status, bounced, unsubscribed FROM contacts WHERE id = %s", (spam_c["id"],))
                    sr = cur.fetchone()
                    self.assertEqual(sr["lifecycle_status"], "spam_blocked")
                    self.assertTrue(sr["bounced"])
                    self.assertTrue(sr["unsubscribed"])
            finally:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM contacts WHERE id IN (%s, %s, %s)", (c1["id"], c2["id"], spam_c["id"]))
                conn.commit()


if __name__ == "__main__":
    unittest.main()
