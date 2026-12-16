-- Blind-mode live rooms: server-sequenced op log and snapshot metadata.
-- Snapshot bytes live on disk at DATA_DIR/blind_rooms/<account_id>/<room_id>.snap.
CREATE TABLE blind_rooms (
    id            UUID PRIMARY KEY,
    account_id    UUID NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    path          TEXT NOT NULL,
    next_seq      BIGINT NOT NULL DEFAULT 1,
    snapshot_seq  BIGINT NOT NULL DEFAULT 0,
    snapshot_size BIGINT NOT NULL DEFAULT 0,
    updated_at    BIGINT NOT NULL,
    UNIQUE (account_id, path)
);

CREATE TABLE blind_room_ops (
    room_id    UUID NOT NULL REFERENCES blind_rooms (id) ON DELETE CASCADE,
    seq        BIGINT NOT NULL,
    sender_id  TEXT NOT NULL,
    payload    BYTEA NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (room_id, seq)
);
