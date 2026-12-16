# UniWA Alerts

**A real service for students, run on Kubernetes.**

UniWA Alerts watches the University of West Attica department sites, and when a new announcement is posted it sends it on Telegram to every student who follows that source, category or keyword. It is a small multi-service system that runs on Kubernetes and serves real users (GDG on Campus UniWA members first). The [failure scenarios](#failure-scenarios) break it on purpose to test how it is detected and recovered.

> **Status:** early development. The `scraper` (with health checks, metrics and a container image) and the shared core are built and tested. The queue, `notifier`, `api`, and Kubernetes deployment are next. Sections marked _(planned)_ describe the target design, not running code.

---

## Table of Contents

- [Architecture](#architecture)
- [How It Works](#how-it-works)
- [Design Decisions](#design-decisions)
- [Reliability & Delivery Semantics](#reliability--delivery-semantics)
- [Observability & SLOs](#observability--slos)
- [Failure Scenarios](#failure-scenarios)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Local Development](#local-development)
- [Configuration](#configuration)
- [Testing](#testing)
- [Privacy](#privacy)
- [Roadmap](#roadmap)

---

## Architecture

```mermaid
flowchart LR
    feed["ice.uniwa.gr<br/>RSS feed"] -->|"poll every ~5 min<br/>(ETag / If-Modified-Since)"| scraper
    scraper -->|"INSERT … ON CONFLICT DO NOTHING"| pg[("PostgreSQL")]
    scraper -->|"XADD announcement_id"| redis[("Redis Stream")]
    redis -->|XREADGROUP| notifier
    notifier -->|"load announcement,<br/>match subscriptions"| pg
    notifier -->|sendMessage| tg["Telegram"]
    user["Student"] -->|"/follow, /list, …"| tg
    tg -->|webhook| api
    api -->|"users, subscriptions"| pg
```

| Service      | Role                                                                                         | Replicas                       | Status    |
| ------------ | -------------------------------------------------------------------------------------------- | ------------------------------ | --------- |
| `scraper`    | Polls sources, stores new announcements, queues their IDs                                     | **1** (polite to the site)     | built     |
| `notifier`   | Reads the stream, matches subscriptions, sends to Telegram, records deliveries               | 1+ (consumer group)            | _planned_ |
| `api`        | Telegram webhook: `/start`, `/follow`, `/unfollow`, `/list`, `/delete`                        | 2+ with HPA (user-facing)      | _planned_ |
| PostgreSQL   | Source of truth: announcements, source state, users, subscriptions, deliveries               | StatefulSet + PVC              | built     |
| Redis        | Streams queue between `scraper` and `notifier`                                               | 1                              | _planned_ |

Every service follows the same contract: config from env vars, JSON logs to stdout, `/healthz` + `/ready`, Prometheus `/metrics`, graceful `SIGTERM` shutdown, no in-memory state.

---

## How It Works

### 1. Scrape

1. The `scraper` fetches each source with a conditional request (`If-None-Match` / `If-Modified-Since`). A `304` means nothing changed, and the cycle ends there.
2. The feed is parsed into announcements of one shared shape (`sources/` is an interface: a new source is one new file).
3. **An empty feed is an error** (`EmptyFeed`), never "0 new posts". This catches silent upstream breakage.
4. Rows are inserted with `ON CONFLICT (source_id, external_id) DO NOTHING RETURNING id`. Only truly new IDs come back.
5. The new `etag` / `last_modified` are saved **in the same transaction** as the new rows. No DB connection is held during the HTTP fetch.
6. On the very first scrape of a source, the rows are stored but nothing is notified (see [D3](#d3-first-scrape-of-a-source-is-a-silent-baseline)).

### 2. Queue _(planned)_

New IDs are pushed with `XADD`. The stream carries **only the ID**. Postgres stays the single source of truth.

### 3. Notify _(planned)_

The `notifier` reads with `XREADGROUP`, loads the announcement, and matches it against subscriptions (source, category or keyword). Keyword matching runs on Greek-normalised text on both sides: lowercase, accents stripped, final `ς` → `σ` (`alerts_core/text.py`). Then it sends, records the delivery and `XACK`s.

### 4. Subscribe _(planned)_

Students talk to the bot. Telegram calls the `api` webhook, which verifies the `X-Telegram-Bot-Api-Secret-Token` header and updates `users` / `subscriptions`.

---

## Design Decisions

Each decision lists what was chosen, the alternatives, why, and what it costs. Decisions are never edited to change them. A new decision is appended that supersedes the old one.

| #  | Decision                                                                 | Date       |
| -- | ------------------------------------------------------------------------ | ---------- |
| D1 | [Async SQLAlchemy + asyncpg](#d1-async-sqlalchemy--asyncpg)               | 2026-12-07 |
| D2 | [Alembic migrations, run separately](#d2-alembic-migrations-run-separately-from-the-services) | 2026-12-07 |
| D3 | [First scrape is a silent baseline](#d3-first-scrape-of-a-source-is-a-silent-baseline) | 2026-12-07 |
| D4 | [Edited posts are ignored](#d4-edited-posts-are-ignored)                  | 2026-12-07 |
| D6 | [Health server inside the scraper's event loop](#d6-health-server-inside-the-scrapers-event-loop) | 2026-12-10 |
| D7 | [Liveness means the loop is alive](#d7-liveness-means-the-loop-is-alive) | 2026-12-10 |
| D8 | [Images ship only the virtualenv](#d8-images-ship-only-the-virtualenv) | 2026-12-10 |

### D1. Async SQLAlchemy + asyncpg

- **Decision:** all services use SQLAlchemy 2.0 async with the asyncpg driver. Shared DB code lives in `alerts_core.db`.
- **Alternatives:** sync SQLAlchemy + psycopg 3 (simpler for the scraper alone); async with psycopg 3 (one driver for sync and async, libpq-based, so `sslmode` and `PG*` env vars work as in `psql`).
- **Why:** `api` (FastAPI) and `notifier` will be async, and one style in `alerts_core` beats keeping a sync and an async copy. asyncpg + SQLAlchemy async is the most common, best-documented pairing. Speed was **not** the reason: at ~10 posts every 5 minutes it doesn't matter.
- **Cost:** `await` everywhere and async test fixtures. Alembic needs `connection.run_sync(...)`. Not libpq, so TLS options differ from `sslmode`, and the prepared-statement cache breaks behind PgBouncer in transaction mode (`prepared_statement_cache_size=0`). Switching to psycopg 3 later means changing the URL scheme and one dependency.

### D2. Alembic migrations, run separately from the services

- **Decision:** schema changes are Alembic revisions autogenerated from `alerts_core.models` and reviewed by hand. They run once per deploy (`alembic upgrade head`) as a Kubernetes Job / Helm hook, **never** at service start. `alembic.ini` holds no URL; `migrations/env.py` reads `DATABASE_URL`.
- **Alternatives:** raw SQL in `docker-entrypoint-initdb.d` (runs only on an empty volume, can't change an existing schema, drifts from the models); `Base.metadata.create_all()` at startup (creates tables but never alters them); migrations in each service at startup (two replicas race each other).
- **Why:** versioned, reviewable schema history that goes through Git with the code. Upgrade and downgrade can be tested before a deploy. A separate step fits Kubernetes and avoids startup races.
- **Cost:** autogenerate can be wrong (renames become drop + add), so every file must be read. Changes must stay compatible with the running version during a rolling update: new columns nullable or with a `server_default`.

### D3. First scrape of a source is a silent baseline

- **Decision:** the first successful scrape of a source stores every item but returns no IDs to notify. `source_state.initialized` marks that it happened.
- **Alternatives:** notify everything on the first run (users get 10+ old posts the moment a source is added or the DB is reset); notify only posts newer than N hours (depends on `published_at` being right, and on server clock and timezone).
- **Why:** users subscribe to get _new_ announcements. A flag is simple, needs no time logic and is easy to test.
- **Cost:** a post published between "source added" and "first scrape" is never sent. Resetting `source_state` (or the DB) re-baselines silently. That is intended, but must be remembered when debugging "why was nothing sent?".

### D4. Edited posts are ignored

- **Decision:** announcements are inserted with `ON CONFLICT (source_id, external_id) DO NOTHING RETURNING id`. A stored row is never updated, and only truly new rows are notified.
- **Alternatives:** upsert with a content hash and no re-notify (stored text stays current, but adds `content_hash` / `updated_at` and more logic); upsert and re-notify on change (users get spammed by typo fixes).
- **Why:** simplest correct dedup; `RETURNING` gives exactly the new IDs to queue. Safe when two scraper pods overlap during a rolling update: the unique constraint decides, and only one pod gets each new ID. The link always points to the live post, so users see the current text.
- **Cost:** stored title and summary can go stale. That matters if keyword matching ever runs on old rows, or if an edit adds a keyword after the first scrape. Revisit if users report missed "updated" announcements.

### D6. Health server inside the scraper's event loop

- **Decision:** the scraper runs uvicorn + FastAPI as a task in its own event loop, serving `/healthz`, `/ready` and `/metrics`. uvicorn's signal capture is disabled by overriding `Server.capture_signals`, so `main.py` alone handles `SIGTERM`.
- **Alternatives:** `prometheus_client.start_http_server` (separate thread, metrics only, no health logic); a hand-written `asyncio.start_server` handler (no dependencies, but own HTTP parsing); a sidecar.
- **Why:** one process, same stack as the future `api`, and a blocked event loop also stops answering probes.
- **Cost:** two extra dependencies, and `capture_signals` is not a public uvicorn API, so it must be re-checked on upgrades.

### D7. Liveness means the loop is alive

- **Decision:** `/healthz` returns 503 when no cycle has finished for `2 × interval + timeout`. A failed scrape still counts as a finished cycle. `/ready` always returns 200.
- **Alternatives:** fail liveness when scrapes fail; check the database in `/healthz` or `/ready`.
- **Why:** restarting the pod fixes a hung loop, not a broken upstream site or database. The scraper receives no traffic, so readiness has nothing to protect.
- **Cost:** a scraper that fails every cycle looks healthy to Kubernetes. It must be caught by an alert on `scraper_last_success_timestamp_seconds`.

### D8. Images ship only the virtualenv

- **Decision:** multi-stage build. Dependencies and workspace packages are installed non-editable into `.venv`, and the runtime stage copies only that, running as UID 10001.
- **Alternatives:** single stage with uv and sources (simpler, bigger); copy sources plus editable install.
- **Why:** no build tools or source tree in the runtime image, and cached dependency layers.
- **Cost:** every workspace member's `pyproject.toml` must be copied in each Dockerfile, and both stages must use the same base image.

---

## Reliability & Delivery Semantics

| Concern                         | Approach                                                                                                       |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| Duplicate announcements          | Unique `(source_id, external_id)`; dedup key for ice.uniwa.gr is the WordPress post ID from `<guid>` (`?p=…`). |
| Two scrapers overlap briefly     | The unique constraint decides; only one pod gets each new ID back.                                             |
| Upstream breaks silently         | Empty feed raises `EmptyFeed`; `source_state.last_ok_at` / `last_error` record health.                          |
| Politeness to the site           | One scraper replica, one request per source every ~5 min, conditional requests, clear User-Agent with contact. `robots.txt` allows `/feed/` (checked 2026-12-10).  |
| Duplicate Telegram messages _(planned)_ | `deliveries` row, unique `(announcement_id, chat_id)`, status `pending` → `sent`; `XACK` only after sending. |
| Crashed notifier _(planned)_     | Stuck stream entries are reclaimed with `XAUTOCLAIM`.                                                          |
| Telegram rate limits _(planned)_ | Respect `retry_after` on `429`, exponential backoff with jitter.                                               |
| Pod shutdown                     | `SIGTERM` lets the current cycle finish, then the process exits.                                               |

The crash window between `pending` and `sent` is a trade-off between at-least-once and at-most-once delivery. It will be recorded as a decision when the `notifier` is built.

---

## Observability & SLOs

The `scraper` exposes `/metrics`: `scraper_fetch_total{source,outcome}`, `scraper_new_announcements_total`, `scraper_last_success_timestamp_seconds` and `scraper_cycle_duration_seconds`.

_(planned)_ kube-prometheus-stack (Prometheus, Grafana, Alertmanager).

| SLO                     | Target                                                   | SLI                                    |
| ----------------------- | -------------------------------------------------------- | -------------------------------------- |
| Delivery latency        | 99% of new announcements delivered within 10 minutes     | `sent_at − published_at` from `deliveries` |
| API availability        | 99.5%                                                    | non-5xx webhook responses               |

---

## Failure Scenarios

Each scenario is a script in `chaos/` that injects the failure, waits, and records what happened. The record shows whether an alert fired, how long detection took and how the service recovered.

1. Bad image tag (`notifier`) · 2. Wrong Redis URL in ConfigMap · 3. Memory limit too low (`scraper` OOMKilled) · 4. Deleted or misnamed Service · 5. NetworkPolicy blocks `api` → Postgres · 6. Secret rotated with a wrong DB password · 7. Replicas scaled to 0 · 8. Bad readiness probe path · 9. Upstream feed changes (scraper finds nothing) · 10. Telegram rate limiting (queue backs up) · 11. Postgres PVC full · 12. Node drained or killed · 13. CPU limit too low under load · 14. Wrong timezone/env causing duplicate notifications

---

## Tech Stack

**Backend:** Python 3.12+ · FastAPI · Pydantic + `pydantic-settings` · `structlog` · `prometheus-client`
**Data:** PostgreSQL 17 · SQLAlchemy 2.0 async + asyncpg · Alembic · Redis Streams
**Scraping:** `httpx` · `feedparser`
**Messaging:** Telegram Bot API over plain `httpx` (no wrapper library)
**Tooling:** uv workspace · ruff · pytest + pytest-asyncio + respx
**Platform:** Docker (multi-stage, non-root) · k3d → k3s on EC2 · Helm · Traefik · Terraform · GitHub Actions → GHCR

---

## Project Structure

```text
.
├── packages/alerts-core/      # shared code (import name: alerts_core): settings, logs, db, models, text
├── services/
│   └── scraper/               # polls sources, stores announcements
│       └── src/scraper/
│           ├── sources/       # one file per source (base.py = interface, ice.py)
│           ├── fetch.py       # conditional HTTP fetch with size limit
│           ├── scrape.py      # one cycle over all sources
│           ├── store.py       # insert + source_state update in one transaction
│           ├── metrics.py     # Prometheus metric definitions
│           └── server.py      # /healthz, /ready, /metrics
├── migrations/                # Alembic revisions (run as a Job, never at service start)
├── deploy/                    # k8s manifests, Helm chart, Terraform (planned)
├── observability/             # dashboards, alert rules (planned)
├── chaos/                     # failure-scenario scripts (planned)
├── .github/workflows/         # CI (planned)
├── docker-compose.yml         # local Postgres on host port 5433
├── Makefile
└── pyproject.toml / uv.lock   # uv workspace root
```

---

## Local Development

Requirements: Python 3.12+, [uv](https://docs.astral.sh/uv/), Docker.

```bash
cp .env.example .env      # set POSTGRES_PASSWORD, DATABASE_URL and SCRAPER_USER_AGENT
make install              # uv sync --all-packages
make db                   # start Postgres (host port 5433) and wait until healthy
make migrate              # alembic upgrade head
make scrape               # run one scrape cycle
```

Run the long-running loop with `uv run python -m scraper`. It serves `/healthz`, `/ready` and `/metrics` on port 8000.

To run it as a container:

```bash
make image                # build scraper:dev
make run-image            # host network, reads .env
```

**Reset:**

| What                | Command                                                         |
| ------------------- | --------------------------------------------------------------- |
| Data only           | `TRUNCATE announcements, source_state RESTART IDENTITY;`        |
| Schema              | `uv run alembic downgrade base && make migrate`                 |
| Everything          | `make db-reset` (deletes the volume, including `alerts_test`)   |

---

## Configuration

| Variable                    | Used by       | Default | Notes                                                    |
| --------------------------- | ------------- | ------- | -------------------------------------------------------- |
| `DATABASE_URL`              | all, Alembic  | —       | `postgresql+asyncpg://…`; required                       |
| `LOG_LEVEL`                 | all           | `INFO`  |                                                          |
| `SCRAPER_USER_AGENT`        | scraper       | —       | Required. Must include contact info.                     |
| `SCRAPER_INTERVAL_SECONDS`  | scraper       | `300`   | Time between cycles                                      |
| `SCRAPER_TIMEOUT_SECONDS`   | scraper       | `20.0`  | HTTP timeout                                             |
| `SCRAPER_MAX_BYTES`         | scraper       | `5000000` | Max response size                                      |
| `SCRAPER_HTTP_PORT`         | scraper       | `8000`  | Health and metrics port                                  |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | docker-compose | — | Local DB only |

---

## Testing

```bash
make test     # pytest
make lint     # ruff check + format check
make fmt      # ruff autofix + format
```

- Tests never hit ice.uniwa.gr. HTTP is mocked with `respx` and the feed comes from `services/scraper/tests/fixtures/ice_feed.xml`.
- DB integration tests run only when `TEST_DATABASE_URL` is set. They drop all tables, so point it at `alerts_test`, **never** `alerts`.

---

## Privacy

Only the Telegram chat ID and the user's subscriptions are stored. `/delete` erases the user and their subscriptions. No university credentials are ever collected or stored.

---

## Roadmap

- [x] `alerts-core`, first migration, `scraper` for ice.uniwa.gr with conditional requests, JSON logs, `SIGTERM` shutdown, unit + DB tests
- [x] `/healthz` + `/metrics` on the scraper, scraper Dockerfile, `robots.txt` check
- [ ] Deploy to k3d by hand (Postgres StatefulSet, scraper Deployment, ConfigMap, Secret, probes, limits) and break it on purpose
- [ ] Redis + `notifier` (Telegram to one user)
- [ ] `api` + sign-ups, launch to GDG members
- [ ] Helm chart, default-deny NetworkPolicies, HPA on `api`, Prometheus/Grafana, SLOs, CI to GHCR
- [ ] Failure-scenario scripts
- [ ] k3s on EC2 with Terraform
