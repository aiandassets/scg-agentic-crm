-- SCG Agentic CRM — PostgreSQL 17 Schema
-- Lean normalized schema for The Sealcoat Guru (PremiumPin LLC).
-- Idempotent: safe to re-run.

CREATE TABLE IF NOT EXISTS contacts (
    id SERIAL PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    name TEXT,
    phone TEXT,
    company TEXT,
    role TEXT DEFAULT 'unknown',
    why_motivation TEXT,
    zip_code TEXT,
    state_code TEXT,
    first_utm_source TEXT,
    first_utm_medium TEXT,
    first_utm_campaign TEXT,
    first_utm_content TEXT,
    first_video_id TEXT,
    first_landing_page TEXT,
    first_referrer TEXT,
    last_utm_source TEXT,
    last_video_id TEXT,
    unsubscribed BOOLEAN NOT NULL DEFAULT FALSE,
    bounced BOOLEAN NOT NULL DEFAULT FALSE,
    complained BOOLEAN NOT NULL DEFAULT FALSE,
    owned_products JSONB NOT NULL DEFAULT '[]'::jsonb,
    tags JSONB NOT NULL DEFAULT '[]'::jsonb,
    lifecycle_status TEXT NOT NULL DEFAULT 'new_lead',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE contacts ADD COLUMN IF NOT EXISTS lifecycle_status TEXT NOT NULL DEFAULT 'new_lead';

CREATE INDEX IF NOT EXISTS idx_contacts_role ON contacts (role);
CREATE INDEX IF NOT EXISTS idx_contacts_first_video_id ON contacts (first_video_id);
CREATE INDEX IF NOT EXISTS idx_contacts_state_code ON contacts (state_code);
CREATE INDEX IF NOT EXISTS idx_contacts_lifecycle_status ON contacts (lifecycle_status);
CREATE INDEX IF NOT EXISTS idx_contacts_created_at ON contacts (created_at DESC);

CREATE TABLE IF NOT EXISTS deals (
    id SERIAL PRIMARY KEY,
    contact_id INTEGER NOT NULL REFERENCES contacts(id) ON DELETE CASCADE,
    pipeline TEXT NOT NULL,
    stage TEXT NOT NULL,
    package_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    value_cents INTEGER NOT NULL DEFAULT 0,
    recurring_cents INTEGER NOT NULL DEFAULT 0,
    source_video_id TEXT,
    notes TEXT,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE deals ADD COLUMN IF NOT EXISTS metadata JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE INDEX IF NOT EXISTS idx_deals_contact_id ON deals (contact_id);
CREATE INDEX IF NOT EXISTS idx_deals_pipeline_stage ON deals (pipeline, stage);
CREATE INDEX IF NOT EXISTS idx_deals_source_video_id ON deals (source_video_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_deals_stripe_session_id
    ON deals ((metadata->>'stripe_session_id'))
    WHERE metadata->>'stripe_session_id' IS NOT NULL AND metadata->>'stripe_session_id' <> '';

CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    source TEXT NOT NULL,
    contact_email TEXT,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    processed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_events_type_created ON events (event_type, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_events_contact_email ON events (contact_email);

CREATE TABLE IF NOT EXISTS orders (
    stripe_session_id TEXT PRIMARY KEY,
    contact_id INTEGER REFERENCES contacts(id) ON DELETE SET NULL,
    email TEXT NOT NULL,
    product_keys JSONB NOT NULL DEFAULT '[]'::jsonb,
    amount_cents INTEGER NOT NULL DEFAULT 0,
    mode TEXT NOT NULL DEFAULT 'payment',
    subscription_id TEXT,
    status TEXT NOT NULL DEFAULT 'open',
    utm_source TEXT,
    utm_campaign TEXT,
    video_id TEXT,
    recovery_url TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_email_status ON orders (email, status);
CREATE INDEX IF NOT EXISTS idx_orders_contact_id ON orders (contact_id);
CREATE INDEX IF NOT EXISTS idx_orders_video_id ON orders (video_id);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders (created_at DESC);

CREATE TABLE IF NOT EXISTS email_deliveries (
    id SERIAL PRIMARY KEY,
    idempotency_key TEXT UNIQUE NOT NULL,
    contact_id INTEGER NOT NULL REFERENCES contacts(id) ON DELETE CASCADE,
    email TEXT NOT NULL,
    lane TEXT NOT NULL,
    step_id TEXT NOT NULL,
    variant_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    resend_email_id TEXT,
    status TEXT NOT NULL DEFAULT 'queued',
    opened_at TIMESTAMPTZ,
    clicked_at TIMESTAMPTZ,
    bounced_at TIMESTAMPTZ,
    complained_at TIMESTAMPTZ,
    converted_order_id TEXT REFERENCES orders(stripe_session_id) ON DELETE SET NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMPTZ,
    last_error TEXT,
    sent_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_email_deliveries_contact_id ON email_deliveries (contact_id);
CREATE INDEX IF NOT EXISTS idx_email_deliveries_email_lane ON email_deliveries (email, lane);
CREATE INDEX IF NOT EXISTS idx_email_deliveries_status_retry ON email_deliveries (status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_email_deliveries_resend_id ON email_deliveries (resend_email_id);

CREATE TABLE IF NOT EXISTS ab_variants (
    lane TEXT NOT NULL,
    step_id TEXT NOT NULL,
    variant_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    sends INTEGER NOT NULL DEFAULT 0,
    opens INTEGER NOT NULL DEFAULT 0,
    clicks INTEGER NOT NULL DEFAULT 0,
    conversions INTEGER NOT NULL DEFAULT 0,
    revenue_cents INTEGER NOT NULL DEFAULT 0,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (lane, step_id, variant_id)
);

CREATE TABLE IF NOT EXISTS dead_letter_queue (
    id SERIAL PRIMARY KEY,
    event_id TEXT UNIQUE NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    error TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 1,
    next_attempt_at TIMESTAMPTZ,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_unresolved ON dead_letter_queue (next_attempt_at) WHERE resolved_at IS NULL;

CREATE TABLE IF NOT EXISTS health_checks (
    id SERIAL PRIMARY KEY,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ok BOOLEAN NOT NULL,
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    remediations JSONB NOT NULL DEFAULT '[]'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_health_checks_checked_at ON health_checks (checked_at DESC);
