-- Runtime settings (the admin API changes them), the audit log, and an id for invites so that the
-- admin API can name one without ever showing its token.

CREATE TABLE settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

-- Who did what and when. No address, no content: only the account that acted (NULL for the
-- command line), the action, and what it was done to (an id).
CREATE TABLE audit_log (
    id     BIGSERIAL PRIMARY KEY,
    at     BIGINT NOT NULL,
    actor  UUID REFERENCES accounts (id) ON DELETE SET NULL,
    action TEXT NOT NULL,
    target TEXT
);
CREATE INDEX audit_log_at ON audit_log (at DESC, id DESC);

ALTER TABLE invites ADD COLUMN id UUID NOT NULL DEFAULT gen_random_uuid();
CREATE UNIQUE INDEX invites_id ON invites (id);
