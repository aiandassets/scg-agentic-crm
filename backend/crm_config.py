"""Environment, secret, SKU catalog, and signed-unsubscribe helpers for SCG CRM.

Reads credentials strictly in memory from local .env / studio secrets files.
Never logs or prints secret values.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import urllib.parse
from pathlib import Path
from typing import Any

CRM_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = CRM_ROOT / ".env"
DEFAULT_STUDIO_ROOT = Path("/Users/premiumpin/Desktop/BrettSchick/sealcoat_studio")
DEFAULT_DIST_DIR = CRM_ROOT / "dist"
BASE_URL = "https://thesealcoatguru.com"

_FALLBACK_AI_PRICING: dict[str, tuple[int, int]] = {
    "SCG-VOICE": (100000, 49900),
    "SCG-TALK": (100000, 29900),
    "SCG-CRM": (50000, 19900),
    "SCG-WEB": (100000, 9700),
    "SCG-FULL-AI-STACK": (250000, 69900),
    "SCG-LEADS": (100000, 150000),
}
_SKU_CACHE: dict[str, dict[str, Any]] = {}


def parse_dotenv(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            values[key] = val
    return values


def load_config(env_path: Path | None = None) -> dict[str, Any]:
    """Return merged runtime config with CRM .env taking precedence over defaults."""
    file_vals = parse_dotenv(env_path or DEFAULT_ENV_PATH)

    def _pick(key: str, default: str, *sources: dict[str, str]) -> str:
        if os.environ.get(key):
            return os.environ[key]
        for src in sources:
            if key in src and src[key] != "":
                return src[key]
        return default

    studio_root = Path(_pick("SEALCOAT_STUDIO_ROOT", str(DEFAULT_STUDIO_ROOT), file_vals))
    studio_env = parse_dotenv(studio_root / "secrets" / ".env")
    get = lambda k, d="": _pick(k, d, file_vals)
    get_studio_secret = lambda k, d="": _pick(k, d, file_vals, studio_env)

    db_host = get("SCG_CRM_DB_HOST", "127.0.0.1")
    db_port = int(get("SCG_CRM_DB_PORT", "5432"))
    db_name = get("SCG_CRM_DB_NAME", "scg_crm")
    db_user = get("SCG_CRM_DB_USER", "scg_crm")
    db_password = get("SCG_CRM_DB_PASSWORD", "")
    database_url = get("DATABASE_URL", "")
    if not database_url and db_password:
        database_url = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"

    stripe_restricted_key = ""
    stripe_json_path = studio_root / "secrets" / "stripe.json"
    if stripe_json_path.is_file():
        try:
            stripe_restricted_key = str(
                json.loads(stripe_json_path.read_text(encoding="utf-8")).get("restricted_key") or ""
            ).strip()
        except (OSError, json.JSONDecodeError):
            stripe_restricted_key = ""

    ingest_token = get("SCG_CRM_INGEST_TOKEN", "").strip()
    cloud_drain_token = get("SCG_CLOUD_DRAIN_TOKEN", ingest_token).strip()
    return {
        "crm_root": CRM_ROOT,
        "studio_root": studio_root,
        "dist_dir": Path(get("SCG_CRM_DIST_DIR", str(DEFAULT_DIST_DIR))),
        "db_host": db_host,
        "db_port": db_port,
        "db_name": db_name,
        "db_user": db_user,
        "db_password": db_password,
        "database_url": database_url,
        "bind_host": get("SCG_CRM_BIND_HOST", "127.0.0.1"),
        "bind_port": int(get("SCG_CRM_BIND_PORT", "8787")),
        "ingest_token": ingest_token,
        "cloud_events_url": get("SCG_CLOUD_EVENTS_URL", f"{BASE_URL}/api/cloud-events").strip(),
        "cloud_drain_token": cloud_drain_token,
        "crm_api_token": get("CRM_API_TOKEN", get("SCG_CRM_API_TOKEN", ingest_token)).strip(),
        "hmac_secret": get("SCG_CRM_HMAC_SECRET", "").strip(),
        "unsubscribe_secret": get_studio_secret("SCG_UNSUBSCRIBE_SECRET", "").strip(),
        "alert_email": get("SCG_CRM_ALERT_EMAIL", "brettschickler1@gmail.com"),
        "resend_api_key": get_studio_secret("RESEND_API_KEY", "").strip(),
        "resend_from": get_studio_secret(
            "RESEND_FROM_EMAIL",
            get("RESEND_FROM_DEFAULT", "The Sealcoat Guru <hello@thesealcoatguru.com>"),
        ).strip(),
        "stripe_restricted_key": stripe_restricted_key,
    }


def load_sku_catalog(studio_root: Path | None = None) -> dict[str, Any]:
    """Load canonical SKU pricing and Stripe price_id mappings from monetization.json."""
    root = Path(studio_root) if studio_root else DEFAULT_STUDIO_ROOT
    cache_key = str(root)
    if cache_key in _SKU_CACHE:
        return _SKU_CACHE[cache_key]

    by_sku: dict[str, dict[str, Any]] = {}
    by_price_id: dict[str, str] = {}

    def _add(sku: str, setup_cents: int, recurring_cents: int = 0, mode: str = "payment", price_ids: tuple[str, ...] = ()) -> None:
        by_sku[sku] = {
            "sku": sku,
            "setup_cents": int(setup_cents),
            "recurring_cents": int(recurring_cents),
            "mode": mode,
        }
        for pid in price_ids:
            if pid:
                by_price_id[pid] = sku

    cfg_path = root / "config" / "monetization.json"
    if cfg_path.is_file():
        try:
            m = json.loads(cfg_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            m = {}
        bp = m.get("starter_blueprint_stripe") or {}
        if bp.get("price_id"):
            _add("blueprint_29", int(bp.get("price_usd") or 29) * 100, price_ids=(str(bp["price_id"]),))
        st = m.get("sales_training_stripe") or {}
        if st.get("price_id"):
            _add("sales_training_67", int(st.get("price_usd") or 67) * 100, price_ids=(str(st["price_id"]),))
        if st.get("oto_47_price_id"):
            _add("sales_training_47_oto", 4700, price_ids=(str(st["oto_47_price_id"]),))
        for tier in (m.get("broll_ad_packs") or {}).get("tiers") or []:
            tid = str(tier.get("tier_id") or "").strip()
            pid = str(tier.get("price_id") or "").strip()
            if tid:
                _add(tid, int(tier.get("price_usd") or 0) * 100, price_ids=(pid,) if pid else ())
        for item in (m.get("scg_ai_stack_waitlist") or {}).get("skus") or []:
            sku = str(item.get("sku") or "").strip().upper()
            if not sku:
                continue
            _add(
                sku,
                int(item.get("install_usd") or 0) * 100,
                int(item.get("monthly_usd") or 0) * 100,
                mode="subscription",
                price_ids=(
                    str(item.get("stripe_setup_price_id") or "").strip(),
                    str(item.get("stripe_monthly_price_id") or "").strip(),
                ),
            )

    for sku, (setup, rec) in _FALLBACK_AI_PRICING.items():
        if sku not in by_sku:
            _add(sku, setup, rec, mode="subscription")

    result = {"by_sku": by_sku, "by_price_id": by_price_id}
    _SKU_CACHE[cache_key] = result
    return result


def estimate_ai_stack_cents(package_codes: list[str], studio_root: Path | None = None) -> tuple[int, int]:
    """Return (setup_cents, recurring_cents) for AI Stack package selections."""
    by_sku = load_sku_catalog(studio_root)["by_sku"]
    norm = [str(c).strip().upper() for c in package_codes if str(c).strip()]

    def _pair(code: str) -> tuple[int, int]:
        rec = by_sku.get(code)
        if rec and rec["mode"] == "subscription":
            return int(rec["setup_cents"]), int(rec["recurring_cents"])
        return _FALLBACK_AI_PRICING.get(code, (0, 0))

    if "SCG-FULL-AI-STACK" in norm:
        setup, rec = _pair("SCG-FULL-AI-STACK")
        if "SCG-LEADS" in norm:
            ls, lr = _pair("SCG-LEADS")
            setup += ls
            rec += lr
        return setup, rec
    pairs = [_pair(c) for c in dict.fromkeys(norm)]
    return sum(p[0] for p in pairs), sum(p[1] for p in pairs)


def build_unsubscribe_url(email: str, secret: str, base_url: str = BASE_URL) -> str | None:
    """Return HMAC-SHA256 signed one-click unsubscribe URL or None if secret/email missing."""
    clean = (email or "").strip().lower()
    sec = (secret or "").strip()
    if not clean or "@" not in clean or not sec:
        return None
    sig = hmac.new(sec.encode("utf-8"), clean.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{base_url.rstrip('/')}/api/unsubscribe?email={urllib.parse.quote(clean, safe='')}&sig={sig}"


def redact_secrets(text: str, cfg: dict[str, Any] | None = None) -> str:
    """Scrub known secret tokens from error strings before storing in DB/logs."""
    out = text or ""
    if cfg:
        for key in (
            "db_password",
            "ingest_token",
            "cloud_drain_token",
            "crm_api_token",
            "hmac_secret",
            "unsubscribe_secret",
            "resend_api_key",
            "stripe_restricted_key",
        ):
            val = str(cfg.get(key) or "")
            if len(val) >= 8 and val in out:
                out = out.replace(val, "[REDACTED]")
    return out
