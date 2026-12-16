ALTER TABLE accounts ADD COLUMN share_public_key BYTEA;
ALTER TABLE shares ADD COLUMN wrapped_key BYTEA;
