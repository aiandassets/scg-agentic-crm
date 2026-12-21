"""Evergreen 3-lane Resend email sequences + Abandoned Checkout recovery.

All copy obeys PremiumPin LLC / The Sealcoat Guru evergreen rules:
- Plain English, zero hype, no bare years, no banned jargon.
- Cure rule: "24 hours to walk, 48 hours to drive"
- Sprinkler rule: "24 hours before and 24 hours after"
- Carrier approval phrasing: "carrier texting approval"
- Only paid/owned partner links (QuoteIQ, Amazon tag=brettschick-20, Skool, Patreon, owned site).
- CAN-SPAM footer on every email with physical address + unsubscribe instruction.
"""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import Any

BASE_URL = "https://thesealcoatguru.com"
SKOOL_URL = "https://www.skool.com/the-sealcoat-guru-academy-4079"
PATREON_URL = "https://www.patreon.com/c/BrettSchick"
QUOTEIQ_URL = "https://admin-quoteiq.web.app/register?via=brett-schickler"
QUOTEIQ_CODE = "J9CGJJGP"
AMAZON_TAG = "brettschick-20"
AMAZON_HOMEOWNER_KIT_URL = f"https://www.amazon.com/s?k=asphalt+driveway+sealer+squeegee+brush+kit&tag={AMAZON_TAG}"
AMAZON_CRACKFILL_URL = f"https://www.amazon.com/s?k=asphalt+driveway+crack+filler+pour+pot&tag={AMAZON_TAG}"

CAN_SPAM_ADDRESS = "PremiumPin LLC, 8 The Green, Dover, DE 19901"

AI_STACK_SKUS = (
    "SCG-VOICE",
    "SCG-TALK",
    "SCG-CRM",
    "SCG-WEB",
    "SCG-FULL-AI-STACK",
    "SCG-LEADS",
)

CONTRACTOR_LADDER = [
    ("blueprint_29", "The $250K 1-Year Playbook ($29)", f"{BASE_URL}/blueprint/?utm_source=email&utm_campaign=contractor_drip"),
    ("sales_training_67", "One-Call Close Sales Playbook ($67)", f"{BASE_URL}/sales-training/?utm_source=email&utm_campaign=contractor_drip"),
    ("skool_49", "The Sealcoat Guru Academy on Skool ($49/mo)", SKOOL_URL),
    ("starter_99", "Ready-to-Post Ad Video Packs ($99 to $299)", f"{BASE_URL}/broll-pack/?utm_source=email&utm_campaign=contractor_drip"),
    ("SCG-FULL-AI-STACK", "Done-For-You AI Stack", f"{BASE_URL}/ai-stack/?utm_source=email&utm_campaign=contractor_drip"),
    ("video_submit", "Send Raw Footage for a Rating", f"{BASE_URL}/submit-video/?utm_source=email&utm_campaign=contractor_drip"),
]

AD_PACK_KEYS = {"starter_99", "pro_199", "agency_299"}
SALES_PLAYBOOK_KEYS = {"sales_training_67", "sales_training_47_oto"}

# Ordered specific -> general to match all 5 <option> values from /calculator/can-i-quit-my-job/
WHY_HOOKS: dict[str, dict[str, str]] = {
    "ai-proof": {
        "hook": "AI is rewriting desk jobs fast, and nobody is downloading an app that seals a real asphalt driveway in person.",
        "cta_note": "Local hands-on trades give you a skill people still pay cash to get done right.",
    },
    "leave for my kids": {
        "hook": "Building a clean, honest service business you can leave for your kids starts with simple numbers and repeat work.",
        "cta_note": "Every neat job on a neighbor's street turns into a referral your family can be proud of.",
    },
    "cap on my paycheck": {
        "hook": "Working for someone else puts a ceiling on every hour you give them — running your own route puts the upside back in your hands.",
        "cta_note": "Price every driveway by the real square footage and prep so each job pays you what it should.",
    },
    "weekend side hustle": {
        "hook": "Testing sealcoating as a weekend side hustle first does not require a huge rig or a pile of debt.",
        "cta_note": "A tight starter setup and clear bidding rules can pay for itself on your first few driveways.",
    },
    "full-time": {
        "hook": "You started looking at sealcoating so you could stop trading every daylight hour for someone else's schedule.",
        "cta_note": "Build a repeatable route and simple pricing so you own your week.",
    },
}

_WHY_ALIASES: tuple[tuple[tuple[str, ...], str], ...] = (
    (("ai-proof", "desk job", "ai anxiety", "replace my"), "ai-proof"),
    (("leave for my kids", "family legacy", "for my kids"), "leave for my kids"),
    (("cap on my paycheck", "uncapped", "for someone else"), "cap on my paycheck"),
    (("weekend side hustle", "side hustle", "side income"), "weekend side hustle"),
    (("full-time", "full time", "time freedom", "control of my schedule"), "full-time"),
)

DEFAULT_WHY_HOOK = {
    "hook": "Starting a clean, profitable sealcoating route comes down to three things: clear math, solid prep, and answering the phone.",
    "cta_note": "Pick one step below and knock it out today.",
}


@dataclass(frozen=True)
class DripStep:
    lane: str
    step_id: str
    delay_hours: int
    subjects: tuple[tuple[str, str], ...]  # (variant_id, subject)
    tier_key: str | None = None


DRIP_STEPS: tuple[DripStep, ...] = (
    # Homeowner lane: Days 2, 5, 9, 14
    DripStep(
        lane="homeowner",
        step_id="ho_day2",
        delay_hours=2 * 24,
        subjects=(
            ("v1", "The driveway prep checklist before you seal"),
            ("v2", "Do this before a single drop of sealer hits asphalt"),
            ("v3", "Simple sprinkler and cleaning rules for homeowners"),
        ),
    ),
    DripStep(
        lane="homeowner",
        step_id="ho_day5",
        delay_hours=5 * 24,
        subjects=(
            ("v1", "DIY vs hiring a local pro: honest math"),
            ("v2", "Tools worth buying if you seal it yourself"),
            ("v3", "Should you DIY this driveway or call a local crew?"),
        ),
    ),
    DripStep(
        lane="homeowner",
        step_id="ho_day9",
        delay_hours=9 * 24,
        subjects=(
            ("v1", "How to avoid sticky tires after sealcoating"),
            ("v2", "24 hours to walk, 48 hours to drive — here is why"),
        ),
    ),
    DripStep(
        lane="homeowner",
        step_id="ho_day14",
        delay_hours=14 * 24,
        subjects=(
            ("v1", "Want Brett to review your driveway footage?"),
            ("v2", "Get a local quote or send us your driveway video"),
        ),
    ),
    # Contractor Motivation ("What's Your Why?") lane: Days 1, 3, 5, 9, 14, 21
    DripStep(
        lane="contractor",
        step_id="ct_day1",
        delay_hours=1 * 24,
        tier_key="blueprint_29",
        subjects=(
            ("v1", "Your first step toward a real sealcoating route"),
            ("v2", "The simple numbers behind your why"),
            ("v3", "Start with clear math, not guesswork"),
        ),
    ),
    DripStep(
        lane="contractor",
        step_id="ct_day3",
        delay_hours=3 * 24,
        tier_key="sales_training_67",
        subjects=(
            ("v1", "How to close the bid in one driveway visit"),
            ("v2", "Stop sending quotes that get ghosted"),
            ("v3", "A plain-English script for winning local jobs"),
        ),
    ),
    DripStep(
        lane="contractor",
        step_id="ct_day5",
        delay_hours=5 * 24,
        tier_key="skool_49",
        subjects=(
            ("v1", "Crew SOPs, cure rules, and daily support"),
            ("v2", "Inside the Sealcoat Guru Academy"),
        ),
    ),
    DripStep(
        lane="contractor",
        step_id="ct_day9",
        delay_hours=9 * 24,
        tier_key="starter_99",
        subjects=(
            ("v1", "Need ad footage before your own trucks roll?"),
            ("v2", "Run clean local ads with ready-made 1080p clips"),
            ("v3", "How contractors book estimates without a camera crew"),
        ),
    ),
    DripStep(
        lane="contractor",
        step_id="ct_day14",
        delay_hours=14 * 24,
        tier_key="SCG-FULL-AI-STACK",
        subjects=(
            ("v1", "Never miss another driveway quote call"),
            ("v2", "Let AI answer phones while you stay on the job"),
        ),
    ),
    DripStep(
        lane="contractor",
        step_id="ct_day21",
        delay_hours=21 * 24,
        tier_key="video_submit",
        subjects=(
            ("v1", "Send us raw job footage — we will rate your work"),
            ("v2", "Want your sealcoating crew featured and rated?"),
        ),
    ),
    # AI Stack High-Ticket VSL + Buy-Link lane: Hour 4, Day 2, Day 5, Day 10
    DripStep(
        lane="ai_vsl",
        step_id="ai_hr4",
        delay_hours=4,
        subjects=(
            ("v1", "Watch the walkthrough: stop missing driveway calls"),
            ("v2", "Your AI Stack demo link is inside"),
            ("v3", "How busy sealcoaters book jobs while spraying"),
        ),
    ),
    DripStep(
        lane="ai_vsl",
        step_id="ai_day2",
        delay_hours=2 * 24,
        subjects=(
            ("v1", "The real cost of one missed estimate call"),
            ("v2", "Answer every lead in seconds, day or night"),
        ),
    ),
    DripStep(
        lane="ai_vsl",
        step_id="ai_day5",
        delay_hours=5 * 24,
        subjects=(
            ("v1", "Website, receptionist, and texting under one roof"),
            ("v2", "Carrier texting approval handled during onboarding"),
            ("v3", "Pick the single AI tool that fixes your bottleneck"),
        ),
    ),
    DripStep(
        lane="ai_vsl",
        step_id="ai_day10",
        delay_hours=10 * 24,
        subjects=(
            ("v1", "Ready to activate your Sealcoat Guru AI Stack?"),
            ("v2", "Direct setup link for your local market"),
        ),
    ),
    # Abandoned Checkout Recovery: Hour 1, Hour 24, Hour 72
    DripStep(
        lane="abandoned_checkout",
        step_id="ab_hr1",
        delay_hours=1,
        subjects=(
            ("v1", "Did something interrupt your checkout?"),
            ("v2", "Your Sealcoat Guru link is saved right here"),
        ),
    ),
    DripStep(
        lane="abandoned_checkout",
        step_id="ab_hr24",
        delay_hours=24,
        subjects=(
            ("v1", "Quick question about your order"),
            ("v2", "Still want to pick up where you left off?"),
        ),
    ),
    DripStep(
        lane="abandoned_checkout",
        step_id="ab_hr72",
        delay_hours=72,
        subjects=(
            ("v1", "Last reminder: your saved checkout link"),
            ("v2", "Closing out your saved checkout link"),
        ),
    ),
)

STEP_MAP: dict[tuple[str, str], DripStep] = {(s.lane, s.step_id): s for s in DRIP_STEPS}


def all_ab_seed_rows() -> list[tuple[str, str, str, str]]:
    """Return (lane, step_id, variant_id, subject) tuples for DB seeding."""
    rows: list[tuple[str, str, str, str]] = []
    for step in DRIP_STEPS:
        for variant_id, subject in step.subjects:
            rows.append((step.lane, step.step_id, variant_id, subject))
    return rows


def normalize_owned_products(owned_products: Any) -> set[str]:
    if not owned_products:
        return set()
    if isinstance(owned_products, (list, tuple, set)):
        return {str(x).strip() for x in owned_products if str(x).strip()}
    return set()


def owns_any_ai_stack(owned_products: Any) -> bool:
    owned = normalize_owned_products(owned_products)
    return any(sku in owned for sku in AI_STACK_SKUS)


def tier_is_owned(tier_key: str | None, owned_products: Any) -> bool:
    if not tier_key:
        return False
    owned = normalize_owned_products(owned_products)
    if tier_key == "starter_99":
        return bool(owned & AD_PACK_KEYS)
    if tier_key == "sales_training_67":
        return bool(owned & SALES_PLAYBOOK_KEYS)
    if tier_key == "SCG-FULL-AI-STACK":
        return any(sku in owned for sku in AI_STACK_SKUS)
    return tier_key in owned


def expand_product_equivalents(product_keys: Any) -> set[str]:
    owned = normalize_owned_products(product_keys)
    if owned & SALES_PLAYBOOK_KEYS:
        owned = owned | SALES_PLAYBOOK_KEYS
    return owned


def next_unowned_contractor_offer(owned_products: Any, preferred_tier: str | None = None) -> tuple[str, str, str]:
    """Return (tier_key, label, url) for the next unowned offer on the ladder."""
    start_idx = 0
    if preferred_tier:
        for idx, (key, _label, _url) in enumerate(CONTRACTOR_LADDER):
            if key == preferred_tier:
                start_idx = idx
                break
    ordered = CONTRACTOR_LADDER[start_idx:] + CONTRACTOR_LADDER[:start_idx]
    for key, label, url in ordered:
        if not tier_is_owned(key, owned_products):
            return key, label, url
    return CONTRACTOR_LADDER[-1]


def resolve_why_hook(why_motivation: str | None) -> dict[str, str]:
    raw = (why_motivation or "").strip().lower()
    if not raw:
        return DEFAULT_WHY_HOOK
    for needles, hook_key in _WHY_ALIASES:
        if any(needle in raw for needle in needles):
            return WHY_HOOKS[hook_key]
    return DEFAULT_WHY_HOOK


def _render_html(
    greeting: str,
    paragraphs: list[str],
    cta_label: str,
    cta_url: str,
    extra_links: list[tuple[str, str]] | None = None,
    unsubscribe_url: str | None = None,
) -> str:
    body_p = "".join(
        f'<p style="margin:0 0 14px;line-height:1.55;color:#1f2937;font-size:15px;">{html.escape(p)}</p>'
        for p in paragraphs
    )
    extra_html = ""
    if extra_links:
        items = "".join(
            f'<li style="margin:0 0 8px;"><a href="{html.escape(u, quote=True)}" style="color:#0f5132;text-decoration:underline;">{html.escape(lbl)}</a></li>'
            for lbl, u in extra_links
        )
        extra_html = f'<ul style="margin:14px 0 18px;padding-left:20px;color:#1f2937;font-size:14px;">{items}</ul>'
    button = (
        f'<p style="margin:20px 0 22px;">'
        f'<a href="{html.escape(cta_url, quote=True)}" '
        f'style="display:inline-block;background:#f59e0b;color:#111827;font-weight:700;'
        f'padding:12px 22px;border-radius:6px;text-decoration:none;font-size:15px;">'
        f'{html.escape(cta_label)}</a></p>'
    )
    unsub_html = (
        f'<a href="{html.escape(unsubscribe_url, quote=True)}" style="color:#6b7280;text-decoration:underline;">Unsubscribe</a> (or reply <strong>UNSUBSCRIBE</strong>).'
        if unsubscribe_url
        else 'Reply <strong>UNSUBSCRIBE</strong> anytime to opt out.'
    )
    footer = (
        '<hr style="border:none;border-top:1px solid #e5e7eb;margin:28px 0 14px;" />'
        '<p style="margin:0;color:#6b7280;font-size:12px;line-height:1.5;">'
        f'{html.escape(CAN_SPAM_ADDRESS)} &bull; {unsub_html}'
        '</p>'
    )
    return (
        '<div style="font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,sans-serif;'
        'max-width:580px;margin:0 auto;padding:24px;background:#ffffff;color:#111827;">'
        f'<p style="margin:0 0 14px;font-size:15px;color:#111827;">{html.escape(greeting)}</p>'
        f'{body_p}{button}{extra_html}'
        '<p style="margin:18px 0 0;font-size:14px;color:#1f2937;">— Brett Schick<br />The Sealcoat Guru</p>'
        f'{footer}</div>'
    )


def _render_text(
    greeting: str,
    paragraphs: list[str],
    cta_label: str,
    cta_url: str,
    extra_links: list[tuple[str, str]] | None = None,
    unsubscribe_url: str | None = None,
) -> str:
    lines = [greeting, ""]
    for p in paragraphs:
        lines.extend([p, ""])
    lines.extend([f"{cta_label}: {cta_url}", ""])
    if extra_links:
        for lbl, u in extra_links:
            lines.append(f"- {lbl}: {u}")
        lines.append("")
    unsub_line = (
        f"{CAN_SPAM_ADDRESS} | UNSUBSCRIBE: {unsubscribe_url}"
        if unsubscribe_url
        else f"{CAN_SPAM_ADDRESS} | Reply UNSUBSCRIBE anytime to opt out."
    )
    lines.extend(["— Brett Schick", "The Sealcoat Guru", "", unsub_line])
    return "\n".join(lines)


def render_email(
    *,
    lane: str,
    step_id: str,
    subject: str,
    contact_name: str | None = None,
    why_motivation: str | None = None,
    owned_products: Any = None,
    sku: str | None = None,
    recovery_url: str | None = None,
    unsubscribe_url: str | None = None,
) -> dict[str, str]:
    """Render plain-text and HTML email body for a lane/step."""
    first = (contact_name or "").strip().split(" ")[0]
    greeting = f"Hey {first}," if first else "Hey there,"

    if lane == "homeowner":
        if step_id == "ho_day2":
            paragraphs = [
                "Before any sealer touches your asphalt, prep makes or breaks the job. Edge the grass back cleanly, sweep and blow off dust, treat oil spots, and fill cracks first.",
                "One rule most people miss: turn off lawn sprinklers 24 hours before and 24 hours after sealing so moisture does not ruin the bond.",
            ]
            cta_label, cta_url = "Get a Local Quote", f"{BASE_URL}/quote/?utm_source=email&utm_campaign=homeowner_drip"
            extras = [("Crack Filler Supplies on Amazon", AMAZON_CRACKFILL_URL)]
        elif step_id == "ho_day5":
            paragraphs = [
                "Doing a single-car driveway yourself can save money if you already have a weekend free and the right brush or squeegee. Larger or sloped driveways usually look cleaner and cure faster with a local pro crew.",
                "If you go the DIY route, pick solid tools once instead of fighting cheap rollers.",
            ]
            cta_label, cta_url = "See Recommended DIY Tools", AMAZON_HOMEOWNER_KIT_URL
            extras = [("Request a Local Pro Quote", f"{BASE_URL}/quote/?utm_source=email&utm_campaign=homeowner_drip")]
        elif step_id == "ho_day9":
            paragraphs = [
                "Tire marks and scuffing almost always come from driving on fresh sealer too early or laying coats too thick.",
                "Follow the simple cure window every time: 24 hours to walk, 48 hours to drive. Give shaded spots extra patience when humidity sits high.",
            ]
            cta_label, cta_url = "Compare Local Driveway Pros", f"{BASE_URL}/quote/?utm_source=email&utm_campaign=homeowner_drip"
            extras = [("Watch Practical Guides on YouTube", "https://www.youtube.com/@BrettSchick_")]
        else:
            paragraphs = [
                "Working on your own driveway or just finished sealing it? Send over your raw clip and we will rate the prep, finish, and edges honestly.",
                "If you would rather hand it off to a local contractor, drop your ZIP code for an estimate.",
            ]
            cta_label, cta_url = "Submit Your Driveway Video", f"{BASE_URL}/submit-video/?utm_source=email&utm_campaign=homeowner_drip"
            extras = [("Request a Quote", f"{BASE_URL}/quote/?utm_source=email&utm_campaign=homeowner_drip")]

    elif lane == "contractor":
        why = resolve_why_hook(why_motivation)
        step = STEP_MAP[(lane, step_id)]
        offer_key, offer_label, offer_url = next_unowned_contractor_offer(owned_products, step.tier_key)

        if step_id == "ct_day1":
            paragraphs = [
                why["hook"],
                why["cta_note"],
                "If you have not locked in the numbers yet, start with the exact playbook we use for clean pricing, crew prep, and repeat driveway routes.",
            ]
        elif step_id == "ct_day3":
            paragraphs = [
                why["hook"],
                "A clean quote only pays off when the homeowner says yes. Walk the edges, note the sprinkler rule (24 hours before and 24 hours after) and cure rule (24 hours to walk, 48 hours to drive), and close with clear options on the spot.",
            ]
        elif step_id == "ct_day5":
            paragraphs = [
                "Good crews run checklists, not memory. From morning blow-off to day-end cleanup, repeating the same steps protects your reputation and stops callbacks.",
                "Inside the Sealcoat Guru Academy on Skool ($49/mo), contractors get crew SOPs, live Q&A, and direct feedback from the field.",
            ]
        elif step_id == "ct_day9":
            paragraphs = [
                "Waiting for word-of-mouth slows down every new route. Running clean 1080p sealcoating clips in local ads gets homeowners calling before your competitors even post.",
                "Use QuoteIQ to track estimates fast (code J9CGJJGP), and grab ready-made unbranded ad packs if you want footage live today.",
            ]
        elif step_id == "ct_day14":
            paragraphs = [
                "When you are spraying a driveway, you cannot pick up the phone. Every missed ring goes straight to the next company on Google.",
                "Our Done-For-You AI Stack answers calls, texts back leads after carrier texting approval, and puts booked estimates straight on your calendar.",
            ]
        else:
            paragraphs = [
                "Want real feedback on your crew's work or fresh exposure for your local brand? Send raw job footage straight to our team.",
                "We review prep, edges, squeegee/spray technique, and help pros sharpen every detail.",
            ]

        cta_label, cta_url = f"Next Step: {offer_label}", offer_url
        extras = [
            ("QuoteIQ Estimating App (code " + QUOTEIQ_CODE + ")", QUOTEIQ_URL),
            ("Join Skool Academy ($49/mo)", SKOOL_URL),
            ("Patreon Support", PATREON_URL),
        ]
        # Avoid duplicating the exact primary CTA inside extras
        extras = [(lbl, u) for lbl, u in extras if u != cta_url]

    elif lane == "ai_vsl":
        chosen_sku = (sku or "SCG-FULL-AI-STACK").strip().upper()
        if chosen_sku not in AI_STACK_SKUS:
            chosen_sku = "SCG-FULL-AI-STACK"
        checkout_url = f"{BASE_URL}/api/checkout?sku={chosen_sku}&utm_source=email&utm_campaign=ai_vsl_drip"
        vsl_url = f"{BASE_URL}/ai-stack/?utm_source=email&utm_campaign=ai_vsl_drip"
        if step_id == "ai_hr4":
            paragraphs = [
                "You requested details on The Sealcoat Guru AI Stack. Here is the direct page with the full walkthrough and live pricing for each module.",
                "Start with the single piece that plugs your biggest leak — phone answering, talking website, or automated follow-up — or bundle the Full AI Stack.",
            ]
            cta_label, cta_url = "Watch the Walkthrough", vsl_url
            extras = [(f"Go Straight to Checkout ({chosen_sku})", checkout_url)]
        elif step_id == "ai_day2":
            paragraphs = [
                "Most driveway jobs are won by the first contractor who actually picks up. Missing just two residential calls a week costs far more than putting a 24/7 AI receptionist on the line.",
                "Every call gets answered clearly, lead info is captured, and estimates hit your phone while you stay focused on spraying.",
            ]
            cta_label, cta_url = "Activate Your AI Stack", checkout_url
            extras = [("Review All Packages & Walkthrough", vsl_url)]
        elif step_id == "ai_day5":
            paragraphs = [
                "When we onboard a contractor, we handle the technical setup end-to-end — including local website, call routing, and carrier texting approval for follow-up messages.",
                "You approve your pricing rules and we keep the leads moving.",
            ]
            cta_label, cta_url = f"Start Checkout ({chosen_sku})", checkout_url
            extras = [("Compare Individual Modules", vsl_url)]
        else:
            paragraphs = [
                "If you are tired of losing driveway quotes to voicemail, your direct activation link is ready below.",
                "Pick the Full AI Stack or a single module and we will kick off onboarding right after checkout.",
            ]
            cta_label, cta_url = f"Complete Setup ({chosen_sku})", checkout_url
            extras = [("See Full Details", vsl_url)]

    elif lane == "abandoned_checkout":
        chosen_sku = (sku or "blueprint_29").strip()
        target_url = recovery_url or f"{BASE_URL}/api/checkout?sku={chosen_sku}&utm_source=email&utm_campaign=abandoned_checkout"
        if step_id == "ab_hr1":
            paragraphs = [
                "Looks like your checkout did not finish a little while ago. No pressure — we saved the link here in case your phone cut out or a job call pulled you away.",
            ]
        elif step_id == "ab_hr24":
            paragraphs = [
                "Just checking in on your saved Sealcoat Guru checkout. If you ran into a question about what is included or how delivery works, hit reply and ask us directly.",
            ]
        else:
            paragraphs = [
                "This is our last quick reminder with your saved checkout link. Jump back in anytime you are ready, or reply if you need help choosing the right option.",
            ]
        cta_label, cta_url = "Return to Checkout", target_url
        extras = [("Browse The Sealcoat Guru", f"{BASE_URL}/?utm_source=email&utm_campaign=abandoned_checkout")]

    else:
        raise ValueError(f"Unknown email lane: {lane}")

    return {
        "subject": subject,
        "text": _render_text(greeting, paragraphs, cta_label, cta_url, extras, unsubscribe_url=unsubscribe_url),
        "html": _render_html(greeting, paragraphs, cta_label, cta_url, extras, unsubscribe_url=unsubscribe_url),
    }
