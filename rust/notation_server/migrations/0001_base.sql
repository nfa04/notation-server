-- Timestamps are unix seconds (BIGINT). Ids are UUIDs made by the server. Secrets are stored only as hashes.

CREATE TABLE accounts (
    id          UUID PRIMARY KEY,
    username    TEXT NOT NULL UNIQUE,
    auth_salt   BYTEA NOT NULL,
    auth_hash   BYTEA NOT NULL,
    mode        TEXT NOT NULL CHECK (mode IN ('blind', 'transparent')),
    is_admin    BOOLEAN NOT NULL DEFAULT FALSE,
    quota_bytes BIGINT NOT NULL CHECK (quota_bytes >= 0),
    created_at  BIGINT NOT NULL,
    disabled    BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE invites (
    token_hash   BYTEA PRIMARY KEY,
    created_by   UUID REFERENCES accounts (id) ON DELETE SET NULL,
    created_at   BIGINT NOT NULL,
    expires_at   BIGINT NOT NULL,
    grants_admin BOOLEAN NOT NULL DEFAULT FALSE,
    username     TEXT,
    used_by      UUID REFERENCES accounts (id) ON DELETE SET NULL,
    used_at      BIGINT
);

CREATE TABLE devices (
    id         UUID PRIMARY KEY,
    account_id UUID NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    token_hash BYTEA NOT NULL UNIQUE,
    name       TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    last_seen  BIGINT,
    revoked_at BIGINT
);
CREATE INDEX devices_account ON devices (account_id);

CREATE TABLE keybags (
    account_id UUID PRIMARY KEY REFERENCES accounts (id) ON DELETE CASCADE,
    bytes      BYTEA NOT NULL,
    version    BIGINT NOT NULL
);

-- Metadata only; the contents are on disk under DATA_DIR/store/<account_id>/<path>.
CREATE TABLE files (
    account_id  UUID NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    path        TEXT NOT NULL,
    size        BIGINT NOT NULL CHECK (size >= 0),
    etag        TEXT NOT NULL,
    modified_at BIGINT NOT NULL,
    PRIMARY KEY (account_id, path)
);
CREATE INDEX files_prefix ON files (account_id, path text_pattern_ops);
