# UniWA Alerts

**A real service for students, run on Kubernetes.**

UniWA Alerts watches the University of West Attica department sites, and when a new announcement is posted it sends it on Telegram to every student who follows that source, category or keyword. It is a small multi-service system that runs on Kubernetes and serves real users (GDG on Campus UniWA members first). The [failure scenarios](#failure-scenarios) break it on purpose to test how it is detected and recovered.

> **Status:** early development. The `scraper` (with health checks, metrics and a container image) and the shared core are built and tested. The queue (outbox + Redis Stream) is built on the scraper side. The `notifier`, `api`, and the Redis deployment in Kubernetes are next. Sections marked _(planned)_ describe the target design, not running code.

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
| Redis        | Streams queue between `scraper` and `notifier` (AOF on)                                      | 1                              | built (compose only) |

Every service follows the same contract: config from env vars, JSON logs to stdout, `/healthz` + `/ready`, Prometheus `/metrics`, graceful `SIGTERM` shutdown, no in-memory state.

---

## How It Works

### 1. Scrape

1. The `scraper` fetches each source with a conditional request (`If-None-Match` / `If-Modified-Since`). A `304` means nothing changed, and the cycle ends there.
2. The feed is parsed into announcements of one shared shape (`sources/` is an interface: a new source is one new file).
3. **An empty feed is an error** (`EmptyFeed`), never "0 new posts". This catches silent upstream breakage.
4. Rows are inserted with `ON CONFLICT (source_id, external_id) DO NOTHING RETURNING id`. Only truly new IDs come back.
5. The new `etag` / `last_modified` are saved **in the same transaction** as the new rows. No DB connection is held during the HTTP fetch.
6. On the very first scrape of a source, the rows are stored but nothing is notified (see [D3](DESIGN_DECISIONS.md#d3-first-scrape-of-a-source-is-a-silent-baseline)).

### 2. Queue

New rows are stored with `announcements.queued_at = NULL` (the outbox). After each cycle `publish_pending` selects those rows (`FOR UPDATE SKIP LOCKED`), pushes their IDs with `XADD` to the `announcements` stream, and sets `queued_at`, all in one DB transaction. The stream carries **only the ID**. Postgres stays the single source of truth.

- Redis down: the transaction rolls back, the rows stay `NULL`, and the next cycle retries them. The cycle counts as a failure and `scraper_publish_failures_total` rises.
- Crash between `XADD` and the commit: the ID can be pushed twice. Delivery is at-least-once, so the `notifier` must be idempotent (`deliveries` unique key).
- Baseline rows are stored already marked queued, so they never enter the stream.
- The stream is trimmed to about 10,000 entries and Redis runs with AOF. See [D11](DESIGN_DECISIONS.md#d11-outbox-column-for-queue-failures) and [D12](DESIGN_DECISIONS.md#d12-redis-with-aof-and-a-capped-stream).

### 3. Notify _(planned)_

The `notifier` reads with `XREADGROUP`, loads the announcement, and matches it against subscriptions (source, category or keyword). Keyword matching runs on Greek-normalised text on both sides: lowercase, accents stripped, final `ς` → `σ` (`alerts_core/text.py`). Then it sends, records the delivery and `XACK`s.

### 4. Subscribe _(planned)_

Students talk to the bot. Telegram calls the `api` webhook, which verifies the `X-Telegram-Bot-Api-Secret-Token` header and updates `users` / `subscriptions`.

---

## Design Decisions

Every choice, with its alternatives, reasons and costs, is recorded in [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md).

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

The `scraper` exposes `/metrics`: `scraper_fetch_total{source,outcome}`, `scraper_new_announcements_total`, `scraper_queued_total`, `scraper_publish_failures_total`, `scraper_last_success_timestamp_seconds` and `scraper_cycle_duration_seconds`.

_(planned)_ kube-prometheus-stack (Prometheus, Grafana, Alertmanager).

| SLO                     | Target                                                   | SLI                                    |
| ----------------------- | -------------------------------------------------------- | -------------------------------------- |
| Delivery latency        | 99% of new announcements delivered within 10 minutes     | `sent_at − published_at` from `deliveries` |
| API availability        | 99.5%                                                    | non-5xx webhook responses               |

---

## Failure Scenarios

Each scenario is a script in `chaos/` that injects the failure, waits, and records what happened. The record shows whether an alert fired, how long detection took and how the service recovered. Experiments run by hand so far are logged in [chaos/manual-experiments.md](chaos/manual-experiments.md).

| #  | Scenario                                              | Status                   |
| -- | ----------------------------------------------------- | ------------------------ |
| 1  | Bad image tag (`notifier`)                            | tried by hand (`scraper`) |
| 2  | Wrong Redis URL in ConfigMap                          | planned                  |
| 3  | Memory limit too low (`scraper` OOMKilled)            | tried by hand            |
| 4  | Deleted or misnamed Service                           | planned                  |
| 5  | NetworkPolicy blocks `api` → Postgres                 | planned                  |
| 6  | Secret rotated with a wrong DB password               | planned                  |
| 7  | Replicas scaled to 0                                  | planned                  |
| 8  | Bad readiness probe path                              | tried by hand            |
| 9  | Upstream feed changes (scraper finds nothing)         | planned                  |
| 10 | Telegram rate limiting (queue backs up)               | planned                  |
| 11 | Postgres PVC full                                     | planned                  |
| 12 | Node drained or killed                                | planned                  |
| 13 | CPU limit too low under load                          | planned                  |
| 14 | Wrong timezone/env causing duplicate notifications   | planned                  |

A Postgres outage (pod deleted, then scaled to 0) was also tried by hand. None of these has a script in `chaos/` yet.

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
├── DESIGN_DECISIONS.md        # why things are built this way (D1…)
├── docker-compose.yml         # local Postgres on host port 5433
├── Makefile
└── pyproject.toml / uv.lock   # uv workspace root
```

---

## Local Development

Requirements: Python 3.12+, [uv](https://docs.astral.sh/uv/), Docker.

```bash
cp .env.example .env      # set POSTGRES_PASSWORD, DATABASE_URL, REDIS_URL and SCRAPER_USER_AGENT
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
| `REDIS_URL`                 | scraper, notifier | — | `redis://…`; required by services that use the queue     |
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
- Redis tests run only when `TEST_REDIS_URL` is set (use `redis://localhost:6379/1`: the stream is deleted).
- DB integration tests run only when `TEST_DATABASE_URL` is set. They drop all tables, so point it at `alerts_test`, **never** `alerts`.

---

## Privacy

Only the Telegram chat ID and the user's subscriptions are stored. `/delete` erases the user and their subscriptions. No university credentials are ever collected or stored.

---

## Roadmap

- [x] `alerts-core`, first migration, `scraper` for ice.uniwa.gr with conditional requests, JSON logs, `SIGTERM` shutdown, unit + DB tests
- [x] `/healthz` + `/metrics` on the scraper, scraper Dockerfile, `robots.txt` check
- [x] Deploy to k3d by hand (Postgres StatefulSet, scraper Deployment, ConfigMap, Secret, probes, limits) and break it on purpose
- [x] Redis stream + outbox on the scraper side (`deliveries` table, migration, tests)
- [ ] `notifier` (Telegram to one user), Redis in k3d
- [ ] `api` + sign-ups, launch to GDG members
- [ ] Helm chart, default-deny NetworkPolicies, HPA on `api`, Prometheus/Grafana, SLOs, CI to GHCR
- [ ] Failure-scenario scripts
- [ ] k3s on EC2 with Terraform
