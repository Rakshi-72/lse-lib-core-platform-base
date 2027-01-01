-- Platform idempotency store (ADR-006, LSE-65).
-- Scope tuple is the ADR-006 4-field key: (organization_id, principal_id,
-- http_method_path, idempotency_key). organization_id uses the nil UUID when a
-- scope has no organization, so the primary key never contains NULL.
-- Version V0002 follows V0001__platform_outbox_inbox.sql in lse-core-messaging;
-- consuming services run both migrations with Flyway.
CREATE TABLE idempotency_record (
  organization_id UUID NOT NULL,
  principal_id VARCHAR(200) NOT NULL,
  http_method_path VARCHAR(500) NOT NULL,
  idempotency_key VARCHAR(200) NOT NULL,
  payload_hash VARCHAR(128) NOT NULL,
  status VARCHAR(20) NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
  response_status INT,
  response_body BYTEA,
  content_type VARCHAR(200),
  response_headers JSONB NOT NULL DEFAULT '{}'::jsonb,
  claimed_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (organization_id, principal_id, http_method_path, idempotency_key)
);

CREATE INDEX idx_idempotency_record_expires_at ON idempotency_record (expires_at);
