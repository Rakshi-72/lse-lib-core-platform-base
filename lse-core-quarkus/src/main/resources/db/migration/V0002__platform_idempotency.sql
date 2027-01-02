-- Platform idempotency store (ADR-006, LSE-65).
-- Logical scope tuple is the ADR-006 4-field key: (organization_id, principal_id,
-- http_method_path, idempotency_key). organization_id uses the nil UUID when a
-- scope has no organization so columns stay NOT NULL.
-- scope_hash is a length-prefixed SHA-256 hex digest of the 4 scope fields so the
-- B-tree primary key never exceeds PostgreSQL's ~2704-byte index entry limit for
-- long uncompressible TEXT scope values.
-- Version V0002 follows V0001__platform_outbox_inbox.sql in lse-core-messaging;
-- consuming services run both migrations with Flyway.
CREATE TABLE idempotency_record (
  scope_hash CHAR(64) PRIMARY KEY,
  organization_id UUID NOT NULL,
  principal_id TEXT NOT NULL,
  http_method_path TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  payload_hash VARCHAR(128) NOT NULL,
  status VARCHAR(20) NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
  response_status INT,
  response_body BYTEA,
  content_type TEXT,
  response_headers JSONB NOT NULL DEFAULT '{}'::jsonb,
  claimed_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_idempotency_record_expires_at ON idempotency_record (expires_at);
