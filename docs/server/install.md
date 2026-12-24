# Installing Notation Server

The server runs as three containers from one compose file: the server (with the host worker for
transparent live rooms inside the same image), PostgreSQL 16, and Caddy as the front door. You
need no Rust or Dart toolchain.

## Requirements

- A machine with Docker Engine 24 or newer and the Compose plugin (`docker compose version`).
  1 GB of RAM is enough for a few people; the file store and the database grow with the notes.
- For an internet-facing server: a DNS name pointing at the machine and ports 80 and 443 open
  (443 over UDP too, for HTTP/3). Caddy gets and renews the certificate itself.
- For trying it out on one computer: nothing but Docker (see "Trying it out locally").

## First start

```
git clone https://github.com/nfa04/notation-server.git
cd notation-server
cp .env.example .env
```

Edit `.env`:

- `POSTGRES_PASSWORD`: letters and digits only, for example `openssl rand -hex 24`.
- `DOMAIN`: the DNS name of the server.
- `COMPOSE_PROFILES=https` (a server on the internet) or `local` (see below).

Then:

```
docker compose up -d
docker compose ps          # postgres and notation-server say "healthy"
curl https://your.domain/api/info
```

The image is `ghcr.io/nfa04/notation-server` (`linux/amd64` and `linux/arm64`; `NOTATION_TAG` in
`.env`: `latest`, or the commit id of a build). `docker compose build` builds it from this checkout
instead. The database schema is created and migrated by the server at every start.

### Trying it out locally

Set `COMPOSE_PROFILES=local` in `.env` and run `docker compose up -d`. The server answers on
`http://localhost:8080` (`LOCAL_PORT` changes the number) from this machine only, without a
certificate. Browsers treat `localhost` as a secure context, so the web app and the sign-in work.
Do not put this variant on the internet: there is no TLS.

### Reverse proxy

The compose file ships Caddy because it needs no setup. Any other proxy works if it
forwards WebSockets (`/api/sync/...`, `/api/live/...`, `/api/room/...`, `/api/blind-room/...`,
`/api/shared-room/...`, `/api/shared-blind-room/...`), sets `X-Forwarded-For`
(the server uses its last entry for rate limits when `TRUST_PROXY=1`, which compose sets), and
allows request bodies up to `MAX_FILE_BYTES` (64 MiB by default). To use your own proxy, remove
`COMPOSE_PROFILES`, add `ports: ["127.0.0.1:8080:8080"]` to `notation-server` in a
`docker-compose.override.yml`, and point the proxy at it. Never publish port 8080 without a proxy
in front while `TRUST_PROXY=1`: anyone could then claim any client address.

## The first admin and the users

Registration is by invite only. Make the first admin (the command prints a one-time invite that
only this name can use):

```
docker compose exec notation-server notation-server admin create alice
```

In the app, open the sync settings, choose "Notation Server", enter the server address and
register with that invite and a password. Choose blind or transparent for the account there (see
below). Further people:

```
docker compose exec notation-server notation-server invite create --expires 7d
docker compose exec notation-server notation-server user list
docker compose exec notation-server notation-server user set-quota bob 20G
docker compose exec notation-server notation-server user disable bob
```

Give the invite to the person over a channel you trust; it works once.

## Blind or transparent

Each account chooses at registration.

| | Blind | Transparent |
|---|---|---|
| Server stores | sealed files (the app encrypts before upload) | the notes as plain files |
| Operator can read notes | no | yes |
| Live editing | the server only sequences sealed operations | the server runs the session (host worker) and sees every edit |
| Server always the host | yes, as a relay | yes, as a real host |

The operator sees user names, device names, file paths, sizes and times in both modes. Tell your
users which mode you run and what that means; the full list is in [security.md](security.md).

## The web app (optional)

The server can serve the app's web build at `/` (with the cross-origin isolation headers the
models need). Build it in the app repository with
`flutter build web --release --no-web-resources-cdn --wasm`, copy the contents of `build/web`
into `./web` next to `docker-compose.yml` (or set `WEB_PATH`), set `WEB_DIR=/srv/web` in `.env`
and run `docker compose up -d`. `/api/info` then lists `web_app` among its features. Without
`WEB_DIR` the server speaks only `/api`.

## Backup

Back up the database and the data volume together, from the same moment (stop writes or accept
that the two can differ by a few seconds of changes):

```
docker compose exec notation-server notation-server backup     # says what to save
docker compose exec -T postgres pg_dump -U notation --format=custom notation > notation.dump
docker run --rm -v notation_data:/data -v "$PWD":/backup debian:stable-slim \
  tar -czf /backup/notation-data.tar.gz -C /data .
```

The data volume holds the files of every account and `server_secret` (do not lose it: live-room
secrets derive from it; do not publish it). Restore: start only postgres
(`docker compose up -d postgres`), `docker compose exec -T postgres pg_restore -U notation -d notation --clean --if-exists < notation.dump`,
unpack the tarball into the data volume with the same `docker run` and `tar -xzf`, then
`docker compose up -d`. Practise a restore once before you need one. Caddy's certificates
live in the `notation_caddy_data` volume; losing them only means asking for new ones.

## Upgrade

```
git pull                      # the compose file and docs
docker compose pull           # the new image (or: docker compose build)
docker compose up -d
```

Migrations run when the server starts and are forward-only: take a backup first, and do not
start an older image on a database a newer one has migrated. PostgreSQL stays on major version 16
(a major upgrade needs a dump and restore; it is not done by changing the tag).

### App and server versions

`/api/info` reports `version` and `edit_format_version`. The edit format is the wire format of
live editing: the server's host worker and the apps must agree on it, and a client whose format
differs falls back to blind-mode live rooms (sequencing relay with client-sealed ops, surfaced as
`blind_fallback` in `/api/admin/stats`; nothing is lost). The rule: update the server first when
a new app release says it needs a newer edit format, and keep the apps within one release of the
server. Plain sync works across any app version the file formats allow.

## Troubleshooting

- `docker compose logs notation-server` (set `RUST_LOG=notation_server=debug` for more).
- `docker compose ps` shows health. The check is `notation-server healthcheck`, which asks
  `/api/health` from inside the container.
- `transparent_rooms` missing from `/api/info` means the host worker is not usable
  (`HOST_WORKER_BIN` is set by the image; check the logs for the reason).
- `docker compose run --rm notation-server check-worker` starts the host worker once and says whether
  the kernel confines it to the files of one account. That needs Linux 5.13 or newer with Landlock
  (6.2 or newer is better) and a container runtime that allows it (Docker does by default since 23.0). Without it
  rooms still work, with a warning in the log; set `HOST_WORKER_SANDBOX=require` in `.env` to refuse them.
- Certificate not issued: ports 80/443 closed, or the DNS name does not point here yet.
