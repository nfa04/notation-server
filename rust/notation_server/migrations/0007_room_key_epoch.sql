-- Rotated whenever a share of an account is revoked, left, or downgraded from write to read,
-- so former write grantees cannot predict future transparent/fallback room secrets.
ALTER TABLE accounts ADD COLUMN IF NOT EXISTS room_key_epoch BIGINT NOT NULL DEFAULT 0;
