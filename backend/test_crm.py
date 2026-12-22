"""Regression tests for SCG Agentic CRM backend.

Runs against local PostgreSQL 17 using isolated test prefixes and cleans up all
synthetic rows automatically so live CRM data remains spotless.
"""

from __future__ import annotations

import hashlib
import hmac
import html
import inspect
import json
import random
import re
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

BACKEND_DIR = Path(__file__).resolve().parent
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from crm_config import build_unsubscribe_url, estimate_ai_stack_cents, load_config, load_sku_catalog, redact_secrets
from crm_daemon import (
    _eligible_lanes_for_contact,
    ack_neon_cloud_events,
    parse_marker_lines,
    pull_neon_cloud_events,
    pull_vercel_logs,
    reconcile_stripe_sessions,
    run_drip_scheduler,
    run_once,
    send_via_resend,
)
from crm_db import (
    apply_resend_event,
    connect,
    email_has_paid_order,
    enqueue_dlq,
    ensure_schema,
    fetch_dlq_due,
    ra_delete,
    record_event,
    replay_resend_events,
    resolve_dlq,
    seed_legacy_state,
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
    tier_is_owned,
)


class _DummyResp:
    def __init__(self, payload: dict, status: int = 200) -> None:
        self._body = json.dumps(payload).encode("utf-8")
        self.status = status

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class TestTemplatesAndEvergreenCopy(unittest.TestCase):
    def test_evergreen_copy_and_compliance_rules(self) -> None:
        banned_patterns = [r"\b202[5-7]\b", r"zero fluff", r"a2p\s*10dlc", r"starter blueprint", r"sha-256"]
        unsub = build_unsubscribe_url("alex@example.invalid", "test-secret")
        self.assertIsNotNone(unsub)
        all_bodies = []
        for step in DRIP_STEPS:
            for _vid, subject in step.subjects:
                rendered = render_email(
                    lane=step.lane,
                    step_id=step.step_id,
                    subject=subject,
                    contact_name="Alex Tester",
                    why_motivation="More time freedom and control of my schedule",
                    owned_products=[],
                    sku="SCG-VOICE",
                    unsubscribe_url=unsub,
                )
                combined = f"{rendered['subject']}\n{rendered['text']}\n{rendered['html']}"
                all_bodies.append(combined)
                for pat in banned_patterns:
                    self.assertIsNone(re.search(pat, combined, flags=re.IGNORECASE), f"Banned {pat!r} in {step.lane}/{step.step_id}")
                self.assertIn(CAN_SPAM_ADDRESS, rendered["text"])
                self.assertIn("UNSUBSCRIBE", rendered["text"])
                self.assertIn(unsub, rendered["text"])
                self.assertIn(CAN_SPAM_ADDRESS, rendered["html"])
                self.assertIn(html.escape(unsub, quote=True), rendered["html"])
        joined = "\n".join(all_bodies)
        for phrase in (
            "24 hours to walk, 48 hours to drive",
            "24 hours before and 24 hours after",
            "carrier texting approval",
            "brettschick-20",
            "J9CGJJGP",
            "skool.com/the-sealcoat-guru-academy-4079",
        ):
            self.assertIn(phrase, joined)

    def test_all_five_exact_why_hooks(self) -> None:
        exact_options = [
            "More time freedom and control of my schedule",
            "An AI-proof trade because I am worried AI could replace my desk job",
            "Building a real business I can leave for my kids",
            "Stopping the cap on my paycheck working for someone else",
            "Testing it as a weekend side hustle first",
        ]
        rendered = {opt: render_email(lane="contractor", step_id="ct_day1", subject="Test", why_motivation=opt)["text"] for opt in exact_options}
        self.assertEqual(len(set(rendered.values())), 5)
        self.assertIn("schedule", rendered[exact_options[0]].lower())
        self.assertIn("desk jobs", rendered[exact_options[1]].lower())
        self.assertIn("leave for your kids", rendered[exact_options[2]].lower())
        self.assertIn("ceiling", rendered[exact_options[3]].lower())
        self.assertIn("weekend side hustle", rendered[exact_options[4]].lower())
        # "full-time" alias also resolves to the schedule/time-freedom hook
        full_time = render_email(lane="contractor", step_id="ct_day1", subject="Test", why_motivation="full-time")["text"]
        self.assertEqual(full_time, rendered[exact_options[0]])

    def test_owned_product_suppression_ladder_and_oto_equiv(self) -> None:
        self.assertEqual(next_unowned_contractor_offer([], "blueprint_29")[0], "blueprint_29")
        self.assertEqual(next_unowned_contractor_offer(["blueprint_29"], "blueprint_29")[0], "sales_training_67")
        self.assertTrue(tier_is_owned("sales_training_67", ["sales_training_47_oto"]))
        self.assertEqual(next_unowned_contractor_offer(["blueprint_29", "sales_training_47_oto"], "blueprint_29")[0], "skool_49")
        self.assertEqual(next_unowned_contractor_offer(["blueprint_29", "sales_training_67", "skool_49", "pro_199"], "blueprint_29")[0], "SCG-FULL-AI-STACK")
        self.assertTrue(owns_any_ai_stack(["SCG-CRM"]))
        self.assertFalse(owns_any_ai_stack(["blueprint_29"]))

        lanes_open = _eligible_lanes_for_contact({"role": "contractor", "tags": ["ai_waitlist", "sku:SCG-VOICE"], "owned_products": []})
        self.assertTrue(any(l[0] == "ai_vsl" for l in lanes_open))
        lanes_owned = _eligible_lanes_for_contact({"role": "contractor", "tags": ["ai_waitlist", "sku:SCG-VOICE"], "owned_products": ["SCG-VOICE"]})
        self.assertFalse(any(l[0] == "ai_vsl" for l in lanes_owned))

    def test_signed_unsubscribe_url_and_resend_headers(self) -> None:
        secret = "unit_test_secret_123"
        raw_email = "  Alex.Test@Example.Invalid  "
        url = build_unsubscribe_url(raw_email, secret)
        parsed = urllib.parse.urlparse(url)
        qs = urllib.parse.parse_qs(parsed.query)
        self.assertEqual(parsed.path, "/api/unsubscribe")
        self.assertEqual(qs["email"][0], "alex.test@example.invalid")
        expected = hmac.new(secret.encode("utf-8"), b"alex.test@example.invalid", hashlib.sha256).hexdigest()
        self.assertEqual(qs["sig"][0], expected)

        captured = {}

        def fake_urlopen(req, timeout=20):
            captured["body"] = json.loads(req.data.decode("utf-8"))
            return _DummyResp({"id": "re_test_123"})

        with patch("crm_daemon.urllib.request.urlopen", side_effect=fake_urlopen):
            ok, st, rid, err = send_via_resend(
                {"resend_api_key": "re_dummy", "resend_from": "Guru <hello@thesealcoatguru.com>", "unsubscribe_secret": secret},
                to_email="alex.test@example.invalid",
                subject="Hi",
                text_body="Body",
                html_body="<p>Body</p>",
            )
        self.assertTrue(ok)
        self.assertEqual((st, rid, err), (200, "re_test_123", None))
        self.assertEqual(captured["body"]["reply_to"], "info@thesealcoatguru.com")
        self.assertEqual(captured["body"]["headers"]["List-Unsubscribe"], f"<{url}>")
        self.assertEqual(captured["body"]["headers"]["List-Unsubscribe-Post"], "List-Unsubscribe=One-Click")


class TestMarkerParserAndConfig(unittest.TestCase):
    def test_parse_all_markers_including_unsubscribe(self) -> None:
        lines = [
            json.dumps({"message": '[SEALCOAT_LEAD_MAGNET] {"lead_magnet_id":"lm_1","email":"a@example.com","role":"homeowner"}'}),
            json.dumps({"message": '[SEALCOAT_AI_WAITLIST] {"email":"b@example.com","packages":["SCG-VOICE"]}'}),
            json.dumps({"message": '[SEALCOAT_QUOTE_LEAD] {"email":"c@example.com","zip_code":"19901"}'}),
            json.dumps({"message": '[SEALCOAT_VIDEO_SUBMISSION] {"submission_id":"sub_1","email":"d@example.com","creator_type":"pro_sealcoater"}'}),
            json.dumps({"message": '[SEALCOAT_ABANDONED_CHECKOUT] {"stripe_session_id":"cs_1","email":"e@example.com","status":"open"}'}),
            json.dumps({"message": '[SEALCOAT_RESEND_EVENT] {"event_type":"email.bounced","to":["f@example.com"]}'}),
            json.dumps({"message": '[SEALCOAT_UNSUBSCRIBE] {"email":"u@example.com","unsubscribed_at_utc":"2026-12-21T00:00:00Z"}'}),
            json.dumps({"message": 'SCG_STRIPE_FULFILLMENT_EVENT: {"stripe_session_id":"cs_2","email":"g@example.com","status":"paid","amount_cents":6700}'}),
        ]
        self.assertEqual(
            [p[0] for p in parse_marker_lines("\n".join(lines))],
            ["lead-magnet", "ai-waitlist", "quote-lead", "video-submission", "abandoned-checkout", "resend-event", "unsubscribe", "stripe-event"],
        )

    def test_parse_vercel_cli_nested_data_message_envelope(self) -> None:
        lines = [
            json.dumps({"type": "log", "data": {"message": '[SEALCOAT_LEAD_MAGNET] {"lead_magnet_id":"lm_x","email":"lead@example.com","role":"contractor","video_id":"LZFb3gsQvcw"}'}}),
            json.dumps({"type": "log", "stdout": '[SEALCOAT_UNSUBSCRIBE] {"email":"bye@example.com"}'}),
        ]
        parsed = parse_marker_lines("\n".join(lines))
        self.assertEqual([p[0] for p in parsed], ["lead-magnet", "unsubscribe"])
        self.assertEqual(parsed[0][1]["video_id"], "LZFb3gsQvcw")

    def test_pull_vercel_logs_defaults_and_sku_catalog(self) -> None:
        sig = inspect.signature(pull_vercel_logs)
        self.assertEqual(sig.parameters["since"].default, "2h")
        self.assertEqual(sig.parameters["limit"].default, 1000)
        cat = load_sku_catalog()
        self.assertIn("price_1UmDUdIcYX3asYPiyvvFZsAq", cat["by_price_id"])
        self.assertEqual(cat["by_price_id"]["price_1Up952IcYX3asYPi7IUDrnud"], "sales_training_47_oto")
        self.assertEqual(estimate_ai_stack_cents(["SCG-FULL-AI-STACK"]), (250000, 69900))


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
                cur.execute("DELETE FROM email_deliveries WHERE email LIKE %s OR idempotency_key LIKE %s", (f"{cls.prefix}%", f"%{cls.prefix}%"))
                cur.execute("DELETE FROM deals WHERE metadata->>'stripe_session_id' LIKE %s", (f"%{cls.prefix}%",))
                cur.execute("DELETE FROM orders WHERE stripe_session_id LIKE %s OR email LIKE %s", (f"%{cls.prefix}%", f"{cls.prefix}%"))
                cur.execute("DELETE FROM events WHERE event_id LIKE %s OR contact_email LIKE %s OR payload->>'email_id' LIKE %s", (f"%{cls.prefix}%", f"{cls.prefix}%", f"{cls.prefix}%"))
                cur.execute("DELETE FROM dead_letter_queue WHERE event_id LIKE %s", (f"{cls.prefix}%",))
                cur.execute("DELETE FROM contacts WHERE email LIKE %s", (f"{cls.prefix}%",))
                cur.execute("DELETE FROM ab_variants WHERE lane = %s", (f"test_{cls.prefix}",))
            conn.commit()

    def test_idempotent_upsert_preserves_first_touch_and_no_legacy_churn(self) -> None:
        email = f"{self.prefix}_first@example.invalid"
        with connect(self.cfg) as conn:
            c1 = upsert_contact(conn, {"email": email, "role": "unknown", "utm_source": "youtube", "video_id": "VID_FIRST", "owned_products": ["blueprint_29"], "tags": ["t1"]})
            c2 = upsert_contact(conn, {"email": email, "role": "contractor", "utm_source": "email", "video_id": "VID_SECOND", "owned_products": ["sales_training_67", "blueprint_29"], "tags": ["t2"]})
            self.assertEqual(c1["id"], c2["id"])
            self.assertEqual((c2["role"], c2["first_utm_source"], c2["first_video_id"], c2["last_video_id"]), ("contractor", "youtube", "VID_FIRST", "VID_SECOND"))
            self.assertEqual(set(c2["owned_products"]), {"blueprint_29", "sales_training_67"})
            self.assertEqual(set(c2["tags"]), {"t1", "t2"})
            ev_id = f"{self.prefix}_ev1"
            self.assertTrue(record_event(conn, event_id=ev_id, event_type="t", source="test", contact_email=email, payload={"a": 1}))
            self.assertFalse(record_event(conn, event_id=ev_id, event_type="t", source="test", contact_email=email, payload={"a": 2}))
            conn.commit()

        # seed_legacy_state must NOT mutate contacts.updated_at on repeat runs
        with tempfile.TemporaryDirectory() as tmp:
            st_dir = Path(tmp) / "state"
            st_dir.mkdir()
            leg_email = f"{self.prefix}_leg@example.invalid"
            (st_dir / "lead_magnet_intake.json").write_text(json.dumps({"subscribers": {f"{self.prefix}_lm": {"email": leg_email, "role": "contractor"}}}))
            (st_dir / "email_drip_state.json").write_text(json.dumps({"sent_by_email": {leg_email: {"contractor_day2": "2026-01-01T00:00:00Z"}}}))
            with connect(self.cfg) as conn:
                seed_legacy_state(conn, Path(tmp))
                with conn.cursor() as cur:
                    cur.execute("SELECT updated_at FROM contacts WHERE email = %s", (leg_email,))
                    ts1 = cur.fetchone()["updated_at"]
                seed_legacy_state(conn, Path(tmp))
                with conn.cursor() as cur:
                    cur.execute("SELECT updated_at FROM contacts WHERE email = %s", (leg_email,))
                    ts2 = cur.fetchone()["updated_at"]
                self.assertEqual(ts1, ts2)

    def test_resend_event_type_replay_and_idempotent_ab_counts(self) -> None:
        email = f"{self.prefix}_resend@example.invalid"
        resend_id = f"{self.prefix}_re_1"
        lane = f"test_{self.prefix}"
        with connect(self.cfg) as conn:
            contact = upsert_contact(conn, {"email": email, "role": "contractor"})
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO ab_variants (lane, step_id, variant_id, subject, sends) VALUES (%s, 's1', 'v1', 'Subj', 1) ON CONFLICT DO NOTHING",
                    (lane,),
                )
                cur.execute(
                    """
                    INSERT INTO email_deliveries (idempotency_key, contact_id, email, lane, step_id, variant_id, subject, resend_email_id, status)
                    VALUES (%s, %s, %s, %s, 's1', 'v1', 'Subj', %s, 'queued')
                    """,
                    (f"{self.prefix}_deliv_1", contact["id"], email, lane, resend_id),
                )
            # Store webhook rows using `event_type` (not `type`)
            record_event(conn, event_id=f"{self.prefix}_r1", event_type="resend_event", source="test", contact_email=email, payload={"event_type": "email.delivered", "email_id": resend_id, "to": [email]})
            record_event(conn, event_id=f"{self.prefix}_r2", event_type="resend_event", source="test", contact_email=email, payload={"event_type": "email.opened", "email_id": resend_id, "to": [email]})
            record_event(conn, event_id=f"{self.prefix}_r3", event_type="resend_event", source="test", contact_email=email, payload={"event_type": "email.clicked", "email_id": resend_id, "to": [email]})
            replay_resend_events(conn)
            replay_resend_events(conn)  # Second replay MUST NOT double-count
            with conn.cursor() as cur:
                cur.execute("SELECT status, opened_at, clicked_at FROM email_deliveries WHERE resend_email_id = %s", (resend_id,))
                dl = cur.fetchone()
                self.assertEqual(dl["status"], "sent")
                self.assertIsNotNone(dl["opened_at"])
                self.assertIsNotNone(dl["clicked_at"])
                cur.execute("SELECT opens, clicks FROM ab_variants WHERE lane = %s AND step_id = 's1' AND variant_id = 'v1'", (lane,))
                ab = cur.fetchone()
                self.assertEqual((ab["opens"], ab["clicks"]), (1, 1))
            conn.commit()

    def test_multitick_stripe_reconcile_bumps_ai_stack_and_refund(self) -> None:
        bump_email = f"{self.prefix}_bump@example.invalid"
        ai_email = f"{self.prefix}_ai@example.invalid"
        bump_sid = f"cs_live_{self.prefix}_bump"
        ai_sid = f"cs_live_{self.prefix}_ai"
        sub_id = f"sub_{self.prefix}_ai"
        sessions_resp = {
            "data": [
                {
                    "id": bump_sid,
                    "customer_email": bump_email,
                    "customer_details": {"email": bump_email, "name": "Bump Buyer"},
                    "metadata": {"sku": "blueprint_29", "video_id": "VID_BUMP"},
                    "payment_status": "paid",
                    "status": "complete",
                    "amount_total": 7600,
                    "mode": "payment",
                    "livemode": True,
                },
                {
                    "id": ai_sid,
                    "customer_email": ai_email,
                    "customer_details": {"email": ai_email, "name": "AI Buyer"},
                    "metadata": {"sku": "SCG-FULL-AI-STACK"},
                    "payment_status": "paid",
                    "status": "complete",
                    "amount_total": 250000,
                    "mode": "subscription",
                    "subscription": sub_id,
                    "livemode": True,
                },
            ]
        }
        line_items_map = {
            bump_sid: {
                "data": [
                    {"price": {"id": "price_1UmDUdIcYX3asYPiyvvFZsAq", "metadata": {}}},
                    {"price": {"id": "price_unknown_bump", "metadata": {"scg_sku": "sales_training_47_oto"}}},
                ]
            },
            ai_sid: {
                "data": [
                    {"price": {"id": "price_1Up956IcYX3asYPiFo58D7Cq", "metadata": {}}},
                    {"price": {"id": "price_1Up956IcYX3asYPicWxdApkz", "metadata": {}}},
                ]
            },
        }
        line_item_calls: list[str] = []

        def fake_stripe_get(url: str, _key: str):
            if "/checkout/sessions?" in url:
                return sessions_resp
            for sid, resp in line_items_map.items():
                if f"/{sid}/line_items" in url:
                    line_item_calls.append(sid)
                    return resp
            raise AssertionError(f"Unexpected Stripe URL: {url}")

        cfg = {**self.cfg, "stripe_restricted_key": "rk_test_fake"}
        with connect(self.cfg) as conn:
            # Create open ai_stack deal first (simulating prior waitlist hand-raiser)
            ingest_event(conn, "ai-waitlist", {"email": ai_email, "packages": ["SCG-FULL-AI-STACK"], "waitlist_id": f"{self.prefix}_wl"})
            with patch("crm_daemon._stripe_get", side_effect=fake_stripe_get):
                # Reconcile 3 consecutive ticks -> MUST stay 1 won deal each, NOT 3!
                for _ in range(3):
                    reconcile_stripe_sessions(conn, cfg)
            # Line items fetched even though metadata.sku was present on both sessions
            self.assertEqual(line_item_calls.count(bump_sid), 3)
            self.assertEqual(line_item_calls.count(ai_sid), 3)

            with conn.cursor() as cur:
                cur.execute("SELECT product_keys, status FROM orders WHERE stripe_session_id = %s", (bump_sid,))
                bo = cur.fetchone()
                self.assertEqual(bo["status"], "paid")
                self.assertEqual(set(bo["product_keys"]), {"blueprint_29", "sales_training_47_oto"})
                cur.execute("SELECT owned_products FROM contacts WHERE email = %s", (bump_email,))
                self.assertEqual(set(cur.fetchone()["owned_products"]), {"blueprint_29", "sales_training_47_oto"})
                self.assertTrue(email_has_paid_order(conn, bump_email, ["sales_training_67"]))
                cur.execute("SELECT COUNT(*) AS n FROM deals WHERE metadata->>'stripe_session_id' = %s AND stage = 'won'", (bump_sid,))
                self.assertEqual(cur.fetchone()["n"], 1)

                # AI Stack closed the open ai_stack deal with real MRR and NO duplicate orders deal
                cur.execute("SELECT id, pipeline, stage, value_cents, recurring_cents FROM deals WHERE contact_id = (SELECT id FROM contacts WHERE email = %s)", (ai_email,))
                ai_deals = cur.fetchall()
                self.assertEqual(len(ai_deals), 1)
                self.assertEqual((ai_deals[0]["pipeline"], ai_deals[0]["stage"], ai_deals[0]["value_cents"], ai_deals[0]["recurring_cents"]), ("ai_stack", "won", 250000, 69900))

            # Lifecycle: invoice.paid, invoice.payment_failed, customer.subscription.deleted, charge.refunded
            ingest_event(conn, "stripe-event", {"event_type": "invoice.payment_failed", "subscription_id": sub_id, "event_id": f"{self.prefix}_ipf"})
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM orders WHERE stripe_session_id = %s", (ai_sid,))
                self.assertEqual(cur.fetchone()["status"], "past_due")
            ingest_event(conn, "stripe-event", {"event_type": "invoice.paid", "subscription_id": sub_id, "event_id": f"{self.prefix}_ip"})
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM orders WHERE stripe_session_id = %s", (ai_sid,))
                self.assertEqual(cur.fetchone()["status"], "paid")
            ingest_event(conn, "stripe-event", {"event_type": "customer.subscription.deleted", "subscription_id": sub_id, "event_id": f"{self.prefix}_csd"})
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM orders WHERE stripe_session_id = %s", (ai_sid,))
                self.assertEqual(cur.fetchone()["status"], "canceled")
            ingest_event(conn, "stripe-event", {"event_type": "charge.refunded", "stripe_session_id": bump_sid, "email": bump_email, "event_id": f"{self.prefix}_ref"})
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM orders WHERE stripe_session_id = %s", (bump_sid,))
                self.assertEqual(cur.fetchone()["status"], "refunded")
                cur.execute("SELECT stage FROM deals WHERE metadata->>'stripe_session_id' = %s", (bump_sid,))
                self.assertEqual(cur.fetchone()["stage"], "lost")
            conn.commit()

    def test_abandoned_checkout_fires_on_expired_with_recovery_url_and_unsub(self) -> None:
        exp_email = f"{self.prefix}_exp@example.invalid"
        exp_sid = f"cs_live_{self.prefix}_exp"
        test_sid = f"cs_test_{self.prefix}_exp"
        rec_url = "https://checkout.stripe.com/g/pay/recovery_live_123"
        old_ts = datetime.now(timezone.utc) - timedelta(hours=3)
        fake_sessions = {
            "data": [
                {
                    "id": exp_sid,
                    "customer_email": exp_email,
                    "status": "expired",
                    "payment_status": "unpaid",
                    "amount_total": 2900,
                    "mode": "payment",
                    "livemode": True,
                    "after_expiration": {"recovery": {"url": rec_url}},
                    "metadata": {"sku": "blueprint_29"},
                },
                {
                    "id": test_sid,
                    "customer_email": exp_email,
                    "status": "expired",
                    "payment_status": "unpaid",
                    "amount_total": 2900,
                    "mode": "payment",
                    "livemode": False,
                    "after_expiration": {"recovery": {"url": "https://checkout.stripe.com/test_ignore"}},
                    "metadata": {"sku": "blueprint_29"},
                },
            ]
        }

        def fake_stripe_get(url: str, _key: str):
            if "/checkout/sessions?" in url:
                return fake_sessions
            return {"data": [{"price": {"id": "price_1UmDUdIcYX3asYPiyvvFZsAq", "metadata": {}}}]}

        sent_payloads: list[dict] = []

        def fake_resend_urlopen(req, timeout=20):
            sent_payloads.append(json.loads(req.data.decode("utf-8")))
            return _DummyResp({"id": f"{self.prefix}_ab_re_{len(sent_payloads)}"})

        cfg = {**self.cfg, "stripe_restricted_key": "rk_test_fake", "resend_api_key": "re_test_fake", "unsubscribe_secret": "unsub_sec_test"}
        with connect(self.cfg) as conn:
            try:
                with patch("crm_daemon._stripe_get", side_effect=fake_stripe_get):
                    reconcile_stripe_sessions(conn, cfg)
                with conn.cursor() as cur:
                    cur.execute("UPDATE orders SET created_at = %s WHERE stripe_session_id IN (%s, %s)", (old_ts, exp_sid, test_sid))
                    cur.execute("SELECT recovery_url FROM orders WHERE stripe_session_id = %s", (exp_sid,))
                    self.assertEqual(cur.fetchone()["recovery_url"], rec_url)
                # Legacy drip suppression: contractor_day2 blocks ct_day1
                with conn.cursor() as cur:
                    cur.execute("SELECT id FROM contacts WHERE email = %s", (exp_email,))
                    cid = cur.fetchone()["id"]
                    cur.execute("UPDATE contacts SET role='contractor', created_at=%s WHERE id=%s", (datetime.now(timezone.utc) - timedelta(days=2), cid))
                    cur.execute(
                        "INSERT INTO email_deliveries (idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status) VALUES (%s, %s, %s, 'legacy', 'ct_day1', 'v1', 'old', 'sent')",
                        (f"legacy:{exp_email}:contractor_day2", cid, exp_email),
                    )
                with patch("crm_daemon.urllib.request.urlopen", side_effect=fake_resend_urlopen):
                    run_drip_scheduler(conn, cfg, max_sends=50, commit_each=False)
                # Must send ab_hr1 with real recovery_url (and NOT send cs_test_* or ct_day1!)
                ab_sent = [p for p in sent_payloads if p["to"] == [exp_email] and rec_url in p["html"]]
                self.assertEqual(len(ab_sent), 1)
                self.assertEqual(ab_sent[0]["reply_to"], "info@thesealcoatguru.com")
                self.assertIn("List-Unsubscribe", ab_sent[0]["headers"])
                self.assertFalse(any("test_ignore" in p["html"] for p in sent_payloads))
                with conn.cursor() as cur:
                    cur.execute("SELECT COUNT(*) AS n FROM email_deliveries WHERE email = %s AND lane = 'contractor' AND step_id = 'ct_day1'", (exp_email,))
                    self.assertEqual(cur.fetchone()["n"], 0)

                # Unsubscribe suppresses contact and cancels queued deliveries
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO email_deliveries (idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status) VALUES (%s, %s, %s, 'abandoned_checkout', 'ab_hr24', 'v1', 'q', 'queued')",
                        (f"{self.prefix}_ab_queued", cid, exp_email),
                    )
                ingest_event(conn, "unsubscribe", {"email": exp_email, "unsubscribed_at_utc": "2026-12-21T01:00:00Z"})
                with conn.cursor() as cur:
                    cur.execute("SELECT unsubscribed FROM contacts WHERE id = %s", (cid,))
                    self.assertTrue(cur.fetchone()["unsubscribed"])
                    cur.execute("SELECT status FROM email_deliveries WHERE idempotency_key = %s", (f"{self.prefix}_ab_queued",))
                    self.assertEqual(cur.fetchone()["status"], "cancelled")
                self.assertEqual(_eligible_lanes_for_contact({"role": "contractor", "unsubscribed": True}), [])
            finally:
                # Roll back so scheduler test NEVER inserts rows or bumps ab_variants for live orders.
                conn.rollback()

    def test_abandoned_cart_cancelled_on_paid_and_wilson_ab_and_dlq(self) -> None:
        email = f"{self.prefix}_cart@example.invalid"
        lane = f"test_{self.prefix}"
        with connect(self.cfg) as conn:
            contact = upsert_contact(conn, {"email": email, "role": "contractor"})
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO email_deliveries (idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status) VALUES (%s, %s, %s, 'abandoned_checkout', 'ab_hr1', 'v1', 'Saved', 'queued')",
                    (f"{self.prefix}_ab_key", contact["id"], email),
                )
            upsert_order(conn, {"stripe_session_id": f"{self.prefix}_cs_open", "email": email, "product_keys": ["blueprint_29"], "amount_cents": 2900, "status": "open"})
            self.assertFalse(email_has_paid_order(conn, email, ["blueprint_29"]))
            upsert_order(conn, {"stripe_session_id": f"{self.prefix}_cs_paid", "email": email, "product_keys": ["blueprint_29"], "amount_cents": 2900, "status": "paid"})
            self.assertTrue(email_has_paid_order(conn, email, ["blueprint_29"]))
            with conn.cursor() as cur:
                cur.execute("SELECT status FROM email_deliveries WHERE idempotency_key = %s", (f"{self.prefix}_ab_key",))
                self.assertEqual(cur.fetchone()["status"], "cancelled")
                cur.execute(
                    "INSERT INTO ab_variants (lane, step_id, variant_id, subject, sends, opens, clicks, conversions) VALUES (%s, 'ab', 'v1', 'Weak', 10, 1, 0, 0), (%s, 'ab', 'v2', 'Strong', 25, 20, 15, 5)",
                    (lane, lane),
                )
            self.assertEqual(select_ab_variant(conn, lane, "ab", min_sends=20, epsilon=0.0, rng=random.Random(1))["variant_id"], "v1")
            with conn.cursor() as cur:
                cur.execute("UPDATE ab_variants SET sends = 25 WHERE lane = %s AND step_id = 'ab' AND variant_id = 'v1'", (lane,))
            self.assertEqual(select_ab_variant(conn, lane, "ab", min_sends=20, epsilon=0.0, rng=random.Random(1))["variant_id"], "v2")

            res_b = apply_resend_event(conn, {"type": "email.bounced", "data": {"to": [email]}})
            res_c = apply_resend_event(conn, {"type": "email.complained", "data": {"to": [email]}})
            self.assertTrue(res_b["suppressed"] and res_c["suppressed"])

            ev_id = f"{self.prefix}_dlq_1"
            enqueue_dlq(conn, event_id=ev_id, event_type="lead-magnet", payload={"email": f"{self.prefix}_dlq@example.invalid"}, error="boom", delay_minutes=0)
            matched = [d for d in fetch_dlq_due(conn, limit=50) if d["event_id"] == ev_id]
            self.assertEqual(len(matched), 1)
            ingest_event(conn, matched[0]["event_type"], matched[0]["payload"], source="dlq_test")
            resolve_dlq(conn, matched[0]["id"])
            self.assertFalse(any(d["event_id"] == ev_id for d in fetch_dlq_due(conn, limit=50)))
            conn.commit()

    def test_http_cors_auth_ingest_and_ra_rest(self) -> None:
        # 1) Health check works, no wildcard CORS
        with urllib.request.urlopen(f"{self.base_url}/v1/health", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIsNone(resp.headers.get("Access-Control-Allow-Origin"))
            self.assertTrue(json.loads(resp.read().decode("utf-8"))["ok"])

        # 2) Foreign Origin rejected with 403 and NO CORS header on GET, DELETE, analytics, OPTIONS
        for method, path in (
            ("GET", "/v1/ra/contacts"),
            ("DELETE", "/v1/ra/contacts/999999"),
            ("GET", "/v1/analytics/funnel-health"),
            ("OPTIONS", "/v1/ra/contacts"),
        ):
            req = urllib.request.Request(f"{self.base_url}{path}", headers={"Origin": "https://evil.example"}, method=method)
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req, timeout=5)
            self.assertEqual(ctx.exception.code, 403, f"{method} {path} must return 403 for evil origin")
            self.assertIsNone(ctx.exception.headers.get("Access-Control-Allow-Origin"))

        # 3) Cross-site Sec-Fetch-Site without Origin rejected with 403
        req_xs = urllib.request.Request(f"{self.base_url}/v1/ra/contacts", headers={"Sec-Fetch-Site": "cross-site"})
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req_xs, timeout=5)
        self.assertEqual(ctx.exception.code, 403)

        # 4) Foreign Host rejected without Bearer, allowed WITH Bearer
        req_host_bad = urllib.request.Request(f"{self.base_url}/v1/ra/contacts", headers={"Host": "evil.example"})
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req_host_bad, timeout=5)
        self.assertEqual(ctx.exception.code, 403)
        req_host_ok = urllib.request.Request(
            f"{self.base_url}/v1/ra/contacts?_start=0&_end=1",
            headers={"Host": "evil.example", "Authorization": f"Bearer {self.cfg['crm_api_token']}"},
        )
        with urllib.request.urlopen(req_host_ok, timeout=5) as resp:
            self.assertEqual(resp.status, 200)

        # 5) Allowed Origins echoed exactly (never '*')
        for allowed in ("http://127.0.0.1:8787", "https://bretts-mac-studio.tail3af61f.ts.net"):
            req_ok = urllib.request.Request(f"{self.base_url}/v1/analytics/funnel-health", headers={"Origin": allowed})
            with urllib.request.urlopen(req_ok, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.headers.get("Access-Control-Allow-Origin"), allowed)

        # 6) Ingest auth: 401 unauth, 200 HMAC, 200 Bearer duplicate
        email = f"{self.prefix}_http@example.invalid"
        raw = json.dumps({"email": email, "role": "contractor", "video_id": "VID_HTTP"}).encode("utf-8")
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(urllib.request.Request(f"{self.base_url}/v1/ingest/lead-magnet", data=raw, headers={"Content-Type": "application/json"}, method="POST"), timeout=5)
        self.assertEqual(ctx.exception.code, 401)
        sig = hmac.new(self.cfg["hmac_secret"].encode("utf-8"), raw, hashlib.sha256).hexdigest()
        with urllib.request.urlopen(urllib.request.Request(f"{self.base_url}/v1/ingest/lead-magnet", data=raw, headers={"Content-Type": "application/json", "X-SCG-Signature": f"sha256={sig}"}, method="POST"), timeout=5) as resp:
            contact_id = json.loads(resp.read().decode("utf-8"))["contact_id"]
        with urllib.request.urlopen(urllib.request.Request(f"{self.base_url}/v1/ingest/lead-magnet", data=raw, headers={"Content-Type": "application/json", "Authorization": f"Bearer {self.cfg['ingest_token']}"}, method="POST"), timeout=5) as resp:
            self.assertTrue(json.loads(resp.read().decode("utf-8"))["duplicate"])

        with urllib.request.urlopen(f"{self.base_url}/v1/ra/contacts?_start=0&_end=10&q={self.prefix}_http", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIsNotNone(resp.headers.get("X-Total-Count"))
            self.assertEqual(json.loads(resp.read().decode("utf-8"))[0]["id"], contact_id)

        with connect(self.cfg) as conn:
            ra_delete(conn, "contacts", str(contact_id))

    def test_p0_guards_ab_double_count_savepoint_dlq_onboarding_and_lead_fields(self) -> None:
        from crm_daemon import _dlq_event_id, _savepoint

        # 1) A/B conversion double-count guard: two paid orders/retries with same session_id count once
        ab_email = f"{self.prefix}_abdc@example.invalid"
        ab_sid = f"cs_live_{self.prefix}_abdc"
        lane = f"test_{self.prefix}"
        lead_deal_id = None
        try:
            with connect(self.cfg) as conn:
                contact = upsert_contact(conn, {"email": ab_email, "role": "contractor"})
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO ab_variants (lane, step_id, variant_id, subject, sends) VALUES (%s, 'dc', 'v1', 'Sub', 1) ON CONFLICT DO NOTHING",
                        (lane,),
                    )
                    cur.execute(
                        "INSERT INTO email_deliveries (idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status, sent_at) VALUES (%s, %s, %s, %s, 'dc', 'v1', 'Sub', 'sent', NOW())",
                        (f"{self.prefix}_dc_1", contact["id"], ab_email, lane),
                    )
                    cur.execute(
                        "INSERT INTO email_deliveries (idempotency_key, contact_id, email, lane, step_id, variant_id, subject, status, sent_at) VALUES (%s, %s, %s, %s, 'dc', 'v1', 'Sub', 'sent', NOW() - INTERVAL '5 minutes')",
                        (f"{self.prefix}_dc_2", contact["id"], ab_email, lane),
                    )
                upsert_order(conn, {"stripe_session_id": ab_sid, "email": ab_email, "product_keys": ["blueprint_29"], "amount_cents": 2900, "status": "paid"})
                upsert_order(conn, {"stripe_session_id": ab_sid, "email": ab_email, "product_keys": ["blueprint_29"], "amount_cents": 2900, "status": "paid"})
                with conn.cursor() as cur:
                    cur.execute("SELECT conversions FROM ab_variants WHERE lane = %s AND step_id = 'dc' AND variant_id = 'v1'", (lane,))
                    self.assertEqual(cur.fetchone()["conversions"], 1)
                    cur.execute("SELECT COUNT(*) AS n FROM email_deliveries WHERE converted_order_id = %s", (ab_sid,))
                    self.assertEqual(cur.fetchone()["n"], 1)

                # 2) SAVEPOINT recovery keeps transaction healthy for enqueue_dlq + deterministic SHA-256 DLQ key
                p_a = {"b": 2, "a": 1}
                p_b = {"a": 1, "b": 2}
                self.assertEqual(_dlq_event_id("quote-lead", p_a), _dlq_event_id("quote-lead", p_b))
                self.assertTrue(_dlq_event_id("quote-lead", p_a).startswith("vercel_quote-lead_"))
                with self.assertRaises(Exception):
                    with _savepoint(conn, "sp_test_bad"):
                        with conn.cursor() as cur:
                            cur.execute("SELECT 1 / 0")
                dlq_id = f"{self.prefix}_sp_dlq"
                enqueue_dlq(conn, event_id=dlq_id, event_type="quote-lead", payload={"x": 1}, error="div0")
                with conn.cursor() as cur:
                    cur.execute("SELECT event_id FROM dead_letter_queue WHERE event_id = %s", (dlq_id,))
                    self.assertEqual(cur.fetchone()["event_id"], dlq_id)

                # 3) /ai-stack/success/ onboarding submission does NOT create duplicate qualified deal
                onb_email = f"{self.prefix}_onb@example.invalid"
                ingest_event(conn, "stripe-event", {
                    "stripe_session_id": f"cs_live_{self.prefix}_onb", "email": onb_email,
                    "product_keys": ["SCG-VOICE"], "amount_cents": 100000, "status": "paid", "livemode": True,
                })
                res_onb = ingest_event(conn, "ai-waitlist", {
                    "email": onb_email, "source_page": "/ai-stack/success/?sku=SCG-VOICE",
                    "notes": "Preferred greeting ready", "waitlist_id": f"{self.prefix}_onb_wl",
                })
                self.assertTrue(res_onb["onboarding_only"])
                with conn.cursor() as cur:
                    cur.execute("SELECT pipeline, stage, notes FROM deals WHERE contact_id = %s", (res_onb["contact_id"],))
                    deals = cur.fetchall()
                    self.assertEqual(len(deals), 1)
                    self.assertEqual((deals[0]["pipeline"], deals[0]["stage"]), ("ai_stack", "won"))
                    self.assertIn("Preferred greeting ready", deals[0]["notes"])

                # 4) /api/lead zip5 + market_slug + commercial_parking_lot + video-submission why_motivation + guards
                lead_email = f"{self.prefix}_comm@example.invalid"
                res_lead = ingest_event(conn, "quote-lead", {
                    "lead_id": f"{self.prefix}_ld", "email": lead_email, "zip5": "19901",
                    "market_slug": "dover-de", "service_type": "commercial_parking_lot",
                    "property_name": "Bayview Plaza", "approx_spaces": "45", "budget_bracket": "$5k-$10k",
                    "estimated_value_cents": "not_an_int",
                })
                lead_deal_id = res_lead["deal_id"]
                with conn.cursor() as cur:
                    cur.execute("SELECT zip_code, tags FROM contacts WHERE id = %s", (res_lead["contact_id"],))
                    lc = cur.fetchone()
                    self.assertEqual(lc["zip_code"], "19901")
                    self.assertIn("market:dover-de", lc["tags"])
                    cur.execute("SELECT pipeline, value_cents, notes FROM deals WHERE id = %s", (lead_deal_id,))
                    ld = cur.fetchone()
                    self.assertEqual((ld["pipeline"], ld["value_cents"]), ("commercial_lot", 0))
                    self.assertIn("Bayview Plaza", ld["notes"])

                res_no_email = ingest_event(conn, "quote-lead", {"lead_id": f"{self.prefix}_noem", "zip5": "19901"})
                self.assertEqual(res_no_email.get("skipped"), "missing_email")

                vs_email = f"{self.prefix}_vs@example.invalid"
                res_vs = ingest_event(conn, "video-submission", {
                    "submission_id": f"{self.prefix}_sub", "email": vs_email,
                    "creator_type": "pro_sealcoater", "why_motivation": "Grow my crew",
                })
                with conn.cursor() as cur:
                    cur.execute("SELECT why_motivation FROM contacts WHERE id = %s", (res_vs["contact_id"],))
                    self.assertEqual(cur.fetchone()["why_motivation"], "Grow my crew")
                conn.commit()
        finally:
            if lead_deal_id is not None:
                with connect(self.cfg) as conn:
                    with conn.cursor() as cur:
                        cur.execute("DELETE FROM deals WHERE id = %s", (lead_deal_id,))
                    conn.commit()


class TestDailyHygieneAndStatuses(unittest.TestCase):
    def test_spam_quarantine_dedup_merge_and_lifecycle_statuses(self) -> None:
        from crm_daily_hygiene import compute_lifecycle_status, dedup_and_merge_contacts, is_spam_or_synthetic, quarantine_and_update_statuses

        self.assertTrue(is_spam_or_synthetic("alahuv.o.h.ep.i.765@gmail.com"))
        self.assertFalse(is_spam_or_synthetic("brett.schick@gmail.com"))
        self.assertEqual(compute_lifecycle_status({"email": "a@b.com", "owned_products": ["SCG-VOICE"]}, deals=[], orders=[], deliveries=[]), "vip_retainer")
        self.assertEqual(compute_lifecycle_status({"email": "a@b.com", "owned_products": ["blueprint_29"]}, deals=[], orders=[], deliveries=[]), "customer")
        self.assertEqual(compute_lifecycle_status({"email": "a@b.com", "role": "sponsor"}, deals=[{"pipeline": "sponsors", "stage": "contacted"}], orders=[], deliveries=[]), "sponsor_contacted")

        cfg = load_config()
        pfx = f"hyg_{uuid.uuid4().hex[:6]}"
        with connect(cfg) as conn:
            ensure_schema(conn)
            c1 = upsert_contact(conn, {"email": f"{pfx}.user@gmail.com", "name": "Dup One", "role": "contractor"})
            c2 = upsert_contact(conn, {"email": f"{pfx}user@gmail.com", "phone": "302-555-0100", "role": "contractor", "tags": ["merged_tag"]})
            spam_c = upsert_contact(conn, {"email": f"a.b.c.d.e.{pfx}@gmail.com", "role": "unknown"})
            try:
                self.assertGreaterEqual(dedup_and_merge_contacts(conn, dry_run=False), 1)
                with conn.cursor() as cur:
                    cur.execute("SELECT phone, tags FROM contacts WHERE id = %s", (c1["id"],))
                    kept = cur.fetchone()
                    self.assertEqual(kept["phone"], "302-555-0100")
                    self.assertIn("merged_tag", kept["tags"])
                quarantine_and_update_statuses(conn, dry_run=False)
                with conn.cursor() as cur:
                    cur.execute("SELECT lifecycle_status, bounced, unsubscribed FROM contacts WHERE id = %s", (spam_c["id"],))
                    sr = cur.fetchone()
                    self.assertEqual(sr["lifecycle_status"], "spam_blocked")
                    self.assertTrue(sr["bounced"] and sr["unsubscribed"])
            finally:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM contacts WHERE id IN (%s, %s, %s)", (c1["id"], c2["id"], spam_c["id"]))
                conn.commit()


class TestSixBugFixesRegression(unittest.TestCase):
    def test_funnel_header_requires_bearer_commercial_role_and_ab_dedup(self) -> None:
        from crm_daemon import _eligible_lanes_for_contact
        from crm_server import check_local_api_auth

        cfg = load_config()
        # Tailscale Funnel public header must NEVER bypass auth even on known hostname
        ok_no_auth, _ = check_local_api_auth(
            {"Host": "bretts-mac-studio.tail3af61f.ts.net", "Tailscale-Funnel-Request": "?1"},
            cfg,
        )
        self.assertFalse(ok_no_auth)
        ok_host_only, _ = check_local_api_auth({"Host": "bretts-mac-studio.tail3af61f.ts.net"}, cfg)
        self.assertFalse(ok_host_only)
        ok_spoof_origin, _ = check_local_api_auth(
            {"Host": "evil.example", "Origin": "https://bretts-mac-studio.tail3af61f.ts.net"},
            cfg,
        )
        self.assertFalse(ok_spoof_origin)
        ok_tailnet_serve, _ = check_local_api_auth(
            {"Host": "bretts-mac-studio.tail3af61f.ts.net", "Tailscale-User-Login": "brett@premiumpin.com"},
            cfg,
        )
        self.assertTrue(ok_tailnet_serve)
        ok_bearer, _ = check_local_api_auth(
            {
                "Host": "bretts-mac-studio.tail3af61f.ts.net",
                "Tailscale-Funnel-Request": "?1",
                "Authorization": f"Bearer {cfg['crm_api_token']}",
            },
            cfg,
        )
        self.assertTrue(ok_bearer)

        # Commercial / striping quote leads keep full_name, role=commercial_pm, and never enter homeowner DIY drip
        pfx = f"fix_{uuid.uuid4().hex[:6]}"
        em_comm = f"{pfx}_comm@example.invalid"
        em_ab_live = f"{pfx}_ab_live@example.invalid"
        em_ab_test = f"{pfx}_ab_test@example.invalid"
        sid_ab_live = f"cs_live_ab_{pfx}"
        sid_ab_test = f"cs_test_ab_{pfx}"
        with connect(cfg) as conn:
            ensure_schema(conn)
            try:
                res_comm = ingest_event(
                    conn,
                    "quote-lead",
                    {
                        "lead_id": f"lead_{pfx}",
                        "email": em_comm,
                        "full_name": "Jordan PM",
                        "service_type": "parking_lot_striping",
                        "zip5": "30301",
                    },
                    source="test",
                )
                with conn.cursor() as cur:
                    cur.execute("SELECT name, role, tags FROM contacts WHERE id = %s", (res_comm["contact_id"],))
                    crow = dict(cur.fetchone())
                self.assertEqual(crow["name"], "Jordan PM")
                self.assertEqual(crow["role"], "commercial_pm")
                self.assertIn("commercial_pm", crow["tags"])
                self.assertNotIn("homeowner", [ln for ln, _, _ in _eligible_lanes_for_contact(crow)])

                # Legacy mis-tagged homeowner with commercial_pm or commercial tag stays out of homeowner DIY lane
                self.assertNotIn(
                    "homeowner",
                    [ln for ln, _, _ in _eligible_lanes_for_contact({"role": "homeowner", "tags": ["service:commercial_parking_lot"]})],
                )
                self.assertNotIn(
                    "homeowner",
                    [ln for ln, _, _ in _eligible_lanes_for_contact({"role": "homeowner", "tags": ["commercial_pm"]})],
                )

                # Live checkout.session.expired with recovery_email_sent=True records ab:<sid>:ab_hr1 as sent
                ingest_event(
                    conn,
                    "stripe-event",
                    {
                        "event_id": f"evt_exp_live_{pfx}",
                        "event_type": "checkout.session.expired",
                        "session_id": sid_ab_live,
                        "livemode": True,
                        "buyer_email": em_ab_live,
                        "recovery_email_sent": True,
                        "recovery_url": "https://checkout.stripe.com/recover/live",
                    },
                    source="test",
                )
                # Test-mode expired session must NOT pollute email_deliveries
                ingest_event(
                    conn,
                    "stripe-event",
                    {
                        "event_id": f"evt_exp_test_{pfx}",
                        "event_type": "checkout.session.expired",
                        "session_id": sid_ab_test,
                        "livemode": False,
                        "buyer_email": em_ab_test,
                        "recovery_email_sent": True,
                        "recovery_url": "https://checkout.stripe.com/recover/test",
                    },
                    source="test",
                )
                with conn.cursor() as cur:
                    cur.execute("SELECT status FROM email_deliveries WHERE idempotency_key = %s", (f"ab:{sid_ab_live}:ab_hr1",))
                    d_live = cur.fetchone()
                    cur.execute("SELECT status FROM email_deliveries WHERE idempotency_key = %s", (f"ab:{sid_ab_test}:ab_hr1",))
                    d_test = cur.fetchone()
                self.assertIsNotNone(d_live)
                self.assertEqual(d_live["status"], "sent")
                self.assertIsNone(d_test)
            finally:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM email_deliveries WHERE email IN (%s, %s, %s)", (em_comm, em_ab_live, em_ab_test))
                    cur.execute("DELETE FROM orders WHERE stripe_session_id IN (%s, %s)", (sid_ab_live, sid_ab_test))
                    cur.execute(
                        "DELETE FROM events WHERE event_id IN (%s, %s, %s)",
                        (f"quote_lead:lead_{pfx}", f"stripe:evt_exp_live_{pfx}", f"stripe:evt_exp_test_{pfx}"),
                    )
                    cur.execute("DELETE FROM contacts WHERE email IN (%s, %s, %s)", (em_comm, em_ab_live, em_ab_test))
                conn.commit()


class TestNeonCloudDrain(unittest.TestCase):
    def _make_fake_conn(self, events_log: list[str] | None = None):
        log = events_log if events_log is not None else []

        class _FakeCursor:
            def execute(self, sql, _params=None):
                log.append(f"sql:{sql}")

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

            def commit(self):
                log.append("commit")

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        return _FakeConn()

    def _base_metrics(self, dlq_open: int = 0) -> dict:
        return {
            "contacts": 1,
            "deals": 0,
            "paid_orders": 0,
            "open_orders": 0,
            "expired_orders": 0,
            "refunded_orders": 0,
            "emails_opened": 0,
            "emails_clicked": 0,
            "emails_bounced": 0,
            "events": 1,
            "dlq_open": dlq_open,
        }

    def test_config_defaults_fallback_and_secret_redaction(self) -> None:
        token = "scg_drain_super_secret_token_987654"
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text(f"SCG_CRM_INGEST_TOKEN={token}\n", encoding="utf-8")
            with patch.dict("os.environ", {"SCG_CLOUD_DRAIN_TOKEN": "", "SCG_CRM_INGEST_TOKEN": "", "SCG_CLOUD_EVENTS_URL": ""}, clear=False):
                cfg = load_config(env_path)
            self.assertEqual(cfg["cloud_events_url"], "https://thesealcoatguru.com/api/cloud-events")
            self.assertEqual(cfg["cloud_drain_token"], token)

            redacted = redact_secrets(f"Bearer {token} leaked in error", cfg)
            self.assertNotIn(token, redacted)
            self.assertIn("[REDACTED]", redacted)

        # HTTP error paths in pull and ack also scrub cloud_drain_token
        def fail_http(_req, timeout=20):
            raise urllib.error.HTTPError(
                "https://thesealcoatguru.com/api/cloud-events",
                502,
                "Bad Gateway",
                {},
                fp=_DummyErrorBody(f"upstream failed with {token}"),
            )

        cfg_test = {"cloud_events_url": "https://example.invalid/api/cloud-events", "cloud_drain_token": token}
        with patch("crm_daemon.urllib.request.urlopen", side_effect=fail_http):
            evs, pull_err = pull_neon_cloud_events(cfg_test, limit=25)
            acked, ack_err = ack_neon_cloud_events(cfg_test, ["ev_1"])
        self.assertEqual(evs, [])
        self.assertEqual(acked, 0)
        self.assertIsNotNone(pull_err)
        self.assertIsNotNone(ack_err)
        self.assertNotIn(token, pull_err)
        self.assertNotIn(token, ack_err)
        self.assertIn("[REDACTED]", pull_err)
        self.assertIn("[REDACTED]", ack_err)

        # Empty ack_ids skips HTTP call completely
        with patch("crm_daemon.urllib.request.urlopen", side_effect=AssertionError("must not call HTTP")):
            self.assertEqual(ack_neon_cloud_events(cfg_test, []), (0, None))

    def test_neon_drain_happy_path_commits_before_ack_and_skips_vercel_logs(self) -> None:
        order: list[str] = []
        requests_seen: list[tuple[str, str, str, bytes | None]] = []
        token = "scg_drain_happy_token_123456"
        cfg = {
            "studio_root": "/tmp",
            "cloud_events_url": "https://thesealcoatguru.com/api/cloud-events",
            "cloud_drain_token": token,
        }
        fake_conn = self._make_fake_conn(order)
        sample_events = [
            {"event_id": "ne_1", "event_type": "lead-magnet", "payload": {"email": "a@example.invalid"}, "created_at": "2026-12-22T00:00:00Z"},
            {"event_id": "ne_2", "event_type": "quote-lead", "payload": {"email": "b@example.invalid"}, "created_at": "2026-12-22T00:01:00Z"},
        ]

        def fake_urlopen(req, timeout=20):
            requests_seen.append((req.get_method(), req.full_url, req.get_header("Authorization"), req.data))
            if req.get_method() == "GET":
                order.append("pull")
                return _DummyResp({"ok": True, "count": 2, "events": sample_events})
            order.append("ack")
            return _DummyResp({"ok": True, "acked": 2})

        def fake_ingest(_conn, ev_type, _payload, *, source, studio_root=None):
            order.append(f"ingest:{source}:{ev_type}")
            return {"event_id": "ok"}

        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / ".seeded"
            marker.write_text("ok", encoding="utf-8")
            with (
                patch("crm_daemon.LEGACY_SEED_MARKER", marker),
                patch("crm_daemon.connect", return_value=fake_conn),
                patch("crm_daemon.ensure_schema"),
                patch("crm_daemon.urllib.request.urlopen", side_effect=fake_urlopen),
                patch("crm_daemon.ingest_event", side_effect=fake_ingest),
                patch("crm_daemon.pull_vercel_logs", side_effect=AssertionError("vercel logs must not be called")),
                patch("crm_daemon.reconcile_stripe_sessions", return_value={"skipped": True, "processed": 0}),
                patch("crm_daemon.run_drip_scheduler", return_value={"planned": 0, "sent": 0}),
                patch("crm_daemon.replay_dlq", return_value={"due": 0, "resolved": 0, "failed": 0}),
                patch("crm_daemon.funnel_health", return_value=self._base_metrics(dlq_open=0)),
                patch("crm_daemon.record_health_check"),
                patch("crm_daemon.maybe_send_fault_alert"),
                patch.dict("os.environ", {"SCG_PULL_VERCEL_LOGS": ""}, clear=False),
            ):
                report = run_once(cfg, dry_run=False)

        self.assertTrue(report["ok"])
        self.assertEqual(report["neon_events"], 2)
        self.assertEqual(report["neon_acked"], 2)
        self.assertNotIn("neon_error", report)
        self.assertNotIn("neon_ack_error", report)
        self.assertNotIn("vercel_events", report)

        # Verify HTTP contract and auth headers
        self.assertEqual(requests_seen[0][0], "GET")
        self.assertEqual(requests_seen[0][1], "https://thesealcoatguru.com/api/cloud-events?limit=100")
        self.assertEqual(requests_seen[0][2], f"Bearer {token}")
        self.assertEqual(requests_seen[1][0], "POST")
        self.assertEqual(requests_seen[1][1], "https://thesealcoatguru.com/api/cloud-events")
        self.assertEqual(requests_seen[1][2], f"Bearer {token}")
        self.assertEqual(json.loads(requests_seen[1][3].decode("utf-8")), {"ack_ids": ["ne_1", "ne_2"]})

        # Verify commit strictly precedes ack and source is neon_cloud
        self.assertIn("ingest:neon_cloud:lead-magnet", order)
        self.assertIn("ingest:neon_cloud:quote-lead", order)
        first_commit = order.index("commit")
        ack_idx = order.index("ack")
        self.assertLess(first_commit, ack_idx)

    def test_neon_dlq_on_bad_event_still_acks_poisoned_event_id(self) -> None:
        order: list[str] = []
        dlq_calls: list[dict] = []
        acked_ids_seen: list[str] = []
        cfg = {
            "studio_root": "/tmp",
            "cloud_events_url": "https://thesealcoatguru.com/api/cloud-events",
            "cloud_drain_token": "scg_drain_dlq_token_123456",
        }
        fake_conn = self._make_fake_conn(order)
        events = [
            {"event_id": "ne_bad", "event_type": "lead-magnet", "payload": {"bad": True}},
            {"event_id": "ne_good", "event_type": "lead-magnet", "payload": {"email": "ok@example.invalid"}},
        ]

        def fake_ingest(_conn, _ev_type, payload, *, source, studio_root=None):
            if payload.get("bad"):
                raise RuntimeError("boom poisoned row")
            order.append(f"ingested:{source}")
            return {"ok": True}

        def fake_dlq(_conn, **kwargs):
            dlq_calls.append(kwargs)
            order.append(f"dlq:{kwargs['event_id']}")

        def fake_ack(_cfg, ids):
            order.append("ack")
            acked_ids_seen.extend(ids)
            return len(ids), None

        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / ".seeded"
            marker.write_text("ok", encoding="utf-8")
            with (
                patch("crm_daemon.LEGACY_SEED_MARKER", marker),
                patch("crm_daemon.connect", return_value=fake_conn),
                patch("crm_daemon.ensure_schema"),
                patch("crm_daemon.pull_neon_cloud_events", return_value=(events, None)),
                patch("crm_daemon.ingest_event", side_effect=fake_ingest),
                patch("crm_daemon.enqueue_dlq", side_effect=fake_dlq),
                patch("crm_daemon.ack_neon_cloud_events", side_effect=fake_ack),
                patch("crm_daemon.pull_vercel_logs", side_effect=AssertionError("should not fallback")),
                patch("crm_daemon.reconcile_stripe_sessions", return_value={"skipped": True, "processed": 0}),
                patch("crm_daemon.run_drip_scheduler", return_value={"planned": 0, "sent": 0}),
                patch("crm_daemon.replay_dlq", return_value={"due": 0, "resolved": 0, "failed": 0}),
                patch("crm_daemon.funnel_health", return_value=self._base_metrics(dlq_open=1)),
                patch("crm_daemon.record_health_check"),
                patch("crm_daemon.maybe_send_fault_alert"),
                patch.dict("os.environ", {"SCG_PULL_VERCEL_LOGS": ""}, clear=False),
            ):
                report = run_once(cfg, dry_run=False)

        self.assertEqual(report["neon_events"], 1)
        self.assertEqual(report["neon_acked"], 2)
        self.assertEqual(len(dlq_calls), 1)
        self.assertEqual(dlq_calls[0]["event_id"], "ne_bad")
        self.assertEqual(acked_ids_seen, ["ne_bad", "ne_good"])
        self.assertLess(order.index("dlq:ne_bad"), order.index("commit"))
        self.assertLess(order.index("commit"), order.index("ack"))

    def test_neon_http_error_falls_back_to_pull_vercel_logs_and_marks_unhealthy(self) -> None:
        cfg = {
            "studio_root": "/tmp",
            "cloud_events_url": "https://thesealcoatguru.com/api/cloud-events",
            "cloud_drain_token": "scg_drain_err_token_123456",
        }
        fake_conn = self._make_fake_conn()
        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / ".seeded"
            marker.write_text("ok", encoding="utf-8")
            with (
                patch("crm_daemon.LEGACY_SEED_MARKER", marker),
                patch("crm_daemon.connect", return_value=fake_conn),
                patch("crm_daemon.ensure_schema"),
                patch("crm_daemon.pull_neon_cloud_events", return_value=([], "HTTP 503: down")),
                patch("crm_daemon.pull_vercel_logs", return_value=([("lead-magnet", {"email": "fb@example.invalid"})], None)) as mock_vercel,
                patch("crm_daemon.ingest_event", return_value={"ok": True}) as mock_ingest,
                patch("crm_daemon.ack_neon_cloud_events") as mock_ack,
                patch("crm_daemon.reconcile_stripe_sessions", return_value={"skipped": True, "processed": 0}),
                patch("crm_daemon.run_drip_scheduler", return_value={"planned": 0, "sent": 0}),
                patch("crm_daemon.replay_dlq", return_value={"due": 0, "resolved": 0, "failed": 0}),
                patch("crm_daemon.funnel_health", return_value=self._base_metrics(dlq_open=0)),
                patch("crm_daemon.record_health_check"),
                patch("crm_daemon.maybe_send_fault_alert"),
            ):
                report = run_once(cfg, dry_run=False)

        mock_vercel.assert_called_once()
        mock_ingest.assert_called_once()
        mock_ack.assert_not_called()
        self.assertFalse(report["ok"])
        self.assertEqual(report["neon_error"], "HTTP 503: down")
        self.assertEqual(report["neon_events"], 0)
        self.assertEqual(report["neon_acked"], 0)
        self.assertEqual(report["vercel_events"], 1)

    def test_neon_dry_run_skips_ack_and_commit(self) -> None:
        order: list[str] = []
        cfg = {
            "studio_root": "/tmp",
            "cloud_events_url": "https://thesealcoatguru.com/api/cloud-events",
            "cloud_drain_token": "scg_drain_dry_token_123456",
        }
        fake_conn = self._make_fake_conn(order)
        events = [{"event_id": "ne_dry_1", "event_type": "lead-magnet", "payload": {"email": "d@example.invalid"}}]
        with (
            patch("crm_daemon.connect", return_value=fake_conn),
            patch("crm_daemon.ensure_schema"),
            patch("crm_daemon.pull_neon_cloud_events", return_value=(events, None)),
            patch("crm_daemon.ingest_event", side_effect=AssertionError("dry_run must not ingest")),
            patch("crm_daemon.ack_neon_cloud_events", side_effect=AssertionError("dry_run must not ack")),
            patch("crm_daemon.pull_vercel_logs", side_effect=AssertionError("dry_run must not pull vercel logs")),
            patch("crm_daemon.reconcile_stripe_sessions", return_value={"skipped": True, "processed": 0}),
            patch("crm_daemon.run_drip_scheduler", return_value={"planned": 0, "sent": 0}),
            patch("crm_daemon.replay_dlq", return_value={"due": 0, "resolved": 0, "failed": 0}),
            patch("crm_daemon.funnel_health", return_value=self._base_metrics(dlq_open=0)),
            patch("crm_daemon.maybe_send_fault_alert"),
            patch.dict("os.environ", {"SCG_PULL_VERCEL_LOGS": ""}, clear=False),
        ):
            report = run_once(cfg, dry_run=True)

        self.assertTrue(report["ok"])
        self.assertEqual(report["neon_events"], 1)
        self.assertEqual(report["neon_acked"], 0)
        self.assertNotIn("commit", order)

    def test_neon_ack_error_marks_unhealthy(self) -> None:
        cfg = {
            "studio_root": "/tmp",
            "cloud_events_url": "https://thesealcoatguru.com/api/cloud-events",
            "cloud_drain_token": "scg_drain_ackerr_token_123456",
        }
        fake_conn = self._make_fake_conn()
        events = [{"event_id": "ne_1", "event_type": "lead-magnet", "payload": {"email": "a@example.invalid"}}]
        with tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / ".seeded"
            marker.write_text("ok", encoding="utf-8")
            with (
                patch("crm_daemon.LEGACY_SEED_MARKER", marker),
                patch("crm_daemon.connect", return_value=fake_conn),
                patch("crm_daemon.ensure_schema"),
                patch("crm_daemon.pull_neon_cloud_events", return_value=(events, None)),
                patch("crm_daemon.ingest_event", return_value={"ok": True}),
                patch("crm_daemon.ack_neon_cloud_events", return_value=(0, "HTTP 500: ack failed")),
                patch("crm_daemon.pull_vercel_logs", side_effect=AssertionError("should not fallback on ack error")),
                patch("crm_daemon.reconcile_stripe_sessions", return_value={"skipped": True, "processed": 0}),
                patch("crm_daemon.run_drip_scheduler", return_value={"planned": 0, "sent": 0}),
                patch("crm_daemon.replay_dlq", return_value={"due": 0, "resolved": 0, "failed": 0}),
                patch("crm_daemon.funnel_health", return_value=self._base_metrics(dlq_open=0)),
                patch("crm_daemon.record_health_check"),
                patch("crm_daemon.maybe_send_fault_alert"),
                patch.dict("os.environ", {"SCG_PULL_VERCEL_LOGS": ""}, clear=False),
            ):
                report = run_once(cfg, dry_run=False)

        self.assertFalse(report["ok"])
        self.assertEqual(report["neon_events"], 1)
        self.assertEqual(report["neon_acked"], 0)
        self.assertEqual(report["neon_ack_error"], "HTTP 500: ack failed")


class _DummyErrorBody:
    def __init__(self, text: str) -> None:
        self._raw = text.encode("utf-8")

    def read(self) -> bytes:
        return self._raw

    def close(self) -> None:
        pass


if __name__ == "__main__":
    unittest.main()
