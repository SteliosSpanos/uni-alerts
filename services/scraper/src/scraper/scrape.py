from datetime import UTC, datetime

import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from alerts_core.models import SourceState
from scraper.fetch import Fetcher
from scraper.metrics import (
    CYCLE_DURATION,
    FETCHES,
    LAST_SUCCESS,
    NEW_ANNOUNCEMENTS,
    PUBLISH_FAILURES,
    QUEUED,
)
from scraper.queue import Queue, publish_pending
from scraper.sources.base import Source
from scraper.store import get_state, insert_new

log = structlog.get_logger()

# Type alias
Sessions = async_sessionmaker[AsyncSession]


class EmptyFeed(Exception):
    """Feed parsed but held no valid items: site changed or broke"""


# Pass the interface as a parameter
async def scrape_source(
    source: Source, fetcher: Fetcher, sessions: Sessions
) -> list[int]:
    """Fetch, parse, store one source. Return IDs to notify about"""
    # Open a read session to only read etag and last_modified
    async with sessions() as session:
        state = await session.get(SourceState, source.id)
        etag = state.etag if state else None
        last_modified = state.last_modified if state else None

    page = await fetcher.get(source.url, etag, last_modified)

    # With sessions.begin() we open a write transaction
    async with sessions.begin() as session:
        state = await get_state(session, source.id)
        new_ids: list[int] = []

        if not page.not_modified:
            items = source.parse(page.content)
            if not items:
                raise EmptyFeed(source.id)  # The session will automatically rollback

            baseline = not state.initialized
            new_ids = await insert_new(session, source.id, items, queued=baseline)
            if baseline:
                log.info("baseline_stored", source=source.id, count=len(new_ids))
                new_ids = []

            # When the 'with' block ends, the updates are automatically commited in the DB
            state.etag = page.etag
            state.last_modified = page.last_modified
            state.initialized = True
        state.last_ok_at = datetime.now(UTC)
        state.last_error = None

    log.info(
        "source_scraped",
        source=source.id,
        not_modified=page.not_modified,
        new=len(new_ids),
    )

    # After every fetch update the metrics
    outcome = "not_modified" if page.not_modified else "ok"
    FETCHES.labels(source=source.id, outcome=outcome).inc()
    NEW_ANNOUNCEMENTS.labels(source=source.id).inc(len(new_ids))
    LAST_SUCCESS.labels(source=source.id).set_to_current_time()

    return new_ids


async def run_cycle(
    sources: list[Source], fetcher: Fetcher, sessions: Sessions, queue: Queue
) -> int:
    """Scrape every source. One failure does not stop the rest. Return failures"""
    failures = 0
    # Context manager of Histogram that counts automatically how much time the loop takes
    with CYCLE_DURATION.time():
        for source in sources:
            try:
                await scrape_source(source, fetcher, sessions)
            except Exception as e:
                failures += 1
                FETCHES.labels(source=source.id, outcome="error").inc()
                log.exception("source_failed", source=source.id)
                await _record_error(sessions, source.id, repr(e))

        try:
            QUEUED.inc(await publish_pending(sessions, queue))
        except Exception:
            failures += 1
            PUBLISH_FAILURES.inc()
            log.exception("publish_failed")
    return failures


async def _record_error(sessions: Sessions, source_id: str, message: str) -> None:
    try:
        async with sessions.begin() as session:
            state = await get_state(session, source_id)
            state.last_error = message[:1000]
    except Exception:
        log.exception("record_error_failed", source=source_id)
