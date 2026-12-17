-- A random salt of this server for the clients' password keys. It replaces the address in the
-- Argon2 salt, so an account opens from every address the server has (localhost, a tunnel, a domain).
-- Not a secret; /api/info shows it. Accounts made against the address salt must be made again.
INSERT INTO settings (key, value)
VALUES ('kdf_salt', replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', ''))
ON CONFLICT (key) DO NOTHING;
