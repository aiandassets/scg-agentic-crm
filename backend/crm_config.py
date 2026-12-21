"""Environment and secret loading helpers for SCG Agentic CRM.

Reads credentials strictly in memory from local .env / studio secrets files.
Never logs or prints secret values.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

CRM_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_ENV_PATH = CRM_ROOT / ".env"
DEFAULT_STUDIO_ROOT = Path("/Users/premiumpin/Desktop/BrettSchick/sealcoat_studio")
DEFAULT_DIST_DIR = CRM_ROOT / "dist"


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

    def get(key: str, default: str = "") -> str:
        if key in os.environ and os.environ[key] != "":
            return os.environ[key]
        return file_vals.get(key, default)

    studio_root = Path(get("SEALCOAT_STUDIO_ROOT", str(DEFAULT_STUDIO_ROOT)))
    studio_env = parse_dotenv(studio_root / "secrets" / ".env")

    def get_studio_secret(key: str, default: str = "") -> str:
        if key in os.environ and os.environ[key] != "":
            return os.environ[key]
        if key in file_vals and file_vals[key] != "":
            return file_vals[key]
        return studio_env.get(key, default)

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
            stripe_obj = json.loads(stripe_json_path.read_text(encoding="utf-8"))
            stripe_restricted_key = str(stripe_obj.get("restricted_key") or "").strip()
        except (OSError, json.JSONDecodeError):
            stripe_restricted_key = ""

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
        "ingest_token": get("SCG_CRM_INGEST_TOKEN", ""),
        "hmac_secret": get("SCG_CRM_HMAC_SECRET", ""),
        "alert_email": get("SCG_CRM_ALERT_EMAIL", "brettschickler1@gmail.com"),
        "resend_api_key": get_studio_secret("RESEND_API_KEY", "").strip(),
        "resend_from": get_studio_secret(
            "RESEND_FROM_EMAIL",
            get("RESEND_FROM_DEFAULT", "The Sealcoat Guru <hello@thesealcoatguru.com>"),
        ).strip(),
        "stripe_restricted_key": stripe_restricted_key,
    }


def redact_secrets(text: str, cfg: dict[str, Any] | None = None) -> str:
    """Scrub known secret tokens from error strings before storing in DB/logs."""
    out = text or ""
    if cfg:
        for key in (
            "db_password",
            "ingest_token",
            "hmac_secret",
            "resend_api_key",
            "stripe_restricted_key",
        ):
            val = str(cfg.get(key) or "")
            if len(val) >= 8 and val in out:
                out = out.replace(val, "[REDACTED]")
    return out
