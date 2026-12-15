-- Sharing between accounts: the owner shares a folder (`place`, a path prefix inside the owner's own
-- store) with another account. The files stay in the owner's store; the grantee must accept before
-- the share can be used. Deleting either account deletes the share.
CREATE TABLE shares (
    id         UUID PRIMARY KEY,
    owner_id   UUID NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    place      TEXT NOT NULL,
    grantee_id UUID NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    role       TEXT NOT NULL CHECK (role IN ('read', 'write')),
    accepted   BOOLEAN NOT NULL DEFAULT FALSE,
    created_at BIGINT NOT NULL,
    CHECK (owner_id <> grantee_id),
    UNIQUE (owner_id, place, grantee_id)
);
CREATE INDEX shares_grantee ON shares (grantee_id);
