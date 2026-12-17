"""scrape.py against a real Postgres. See conftest.py for TEST_DATABASE_URL."""

from datetime import UTC, datetime

import pytest
from sqlalchemy import func, select

from alerts_core.models import Announcement, SourceState
from scraper.fetch import Page
from scraper.queue import publish_pending
from scraper.scrape import EmptyFeed, run_cycle, scrape_source
from scraper.sources.base import Item


def make_item(post_id: str) -> Item:
    return Item(
        external_id=post_id,
        title=f"Post {post_id}",
        url=f"https://ice.uniwa.gr/{post_id}/",
        summary="",
        categories=("Ανακοινώσεις",),
        published_at=datetime(2026, 12, 7, tzinfo=UTC),
    )


class FakeSource:
    url = "https://ice.uniwa.gr/feed/"

    def __init__(self, items: list[Item], source_id: str = "fake"):
        self.id = source_id
        self.items = items
        self.parse_calls = 0

    def parse(self, content: bytes) -> list[Item]:
        self.parse_calls += 1
        return self.items


class FakeQueue:
    """Records published IDs. Set fail=True to simulate Redis being down."""

    def __init__(self, fail: bool = False):
        self.fail = fail
        self.published: list[int] = []

    async def publish(self, ids: list[int]) -> None:
        if self.fail:
            raise ConnectionError("redis down")
        self.published.extend(ids)


class FakeFetcher:
    """Returns pages from a list and records the headers it was asked for."""

    def __init__(self, *pages: Page):
        self.pages = list(pages)
        self.requests: list[tuple[str | None, str | None]] = []

    async def get(self, url, etag, last_modified) -> Page:
        self.requests.append((etag, last_modified))
        return self.pages.pop(0)


def page(etag: str = '"v1"') -> Page:
    return Page(content=b"<rss/>", etag=etag, last_modified="Mon, 07 Dec 2026")


async def count_rows(sessions) -> int:
    async with sessions() as session:
        return await session.scalar(select(func.count()).select_from(Announcement))


async def get_state(sessions, source_id: str = "fake") -> SourceState | None:
    async with sessions() as session:
        return await session.get(SourceState, source_id)


async def test_first_run_stores_baseline_without_notifying(sessions):
    source = FakeSource([make_item("1"), make_item("2")])

    new_ids = await scrape_source(source, FakeFetcher(page()), sessions)

    assert new_ids == []
    assert await count_rows(sessions) == 2
    state = await get_state(sessions)
    assert state.initialized
    assert state.etag == '"v1"'
    assert state.last_ok_at is not None


async def test_second_run_returns_only_new_items(sessions):
    source = FakeSource([make_item("1")])
    fetcher = FakeFetcher(page('"v1"'), page('"v2"'))
    await scrape_source(source, fetcher, sessions)

    source.items = [make_item("1"), make_item("2")]
    new_ids = await scrape_source(source, fetcher, sessions)

    assert len(new_ids) == 1
    async with sessions() as session:
        new = await session.get(Announcement, new_ids[0])
    assert new.external_id == "2"
    assert new.categories == ["Ανακοινώσεις"]
    # second request sent the stored etag (conditional GET)
    assert fetcher.requests[1] == ('"v1"', "Mon, 07 Dec 2026")


async def test_not_modified_skips_parse(sessions):
    source = FakeSource([make_item("1")])
    await scrape_source(source, FakeFetcher(page()), sessions)

    new_ids = await scrape_source(
        source, FakeFetcher(Page(not_modified=True)), sessions
    )

    assert new_ids == []
    assert source.parse_calls == 1
    assert (await get_state(sessions)).etag == '"v1"'


async def test_empty_feed_raises_and_saves_nothing(sessions):
    with pytest.raises(EmptyFeed):
        await scrape_source(FakeSource([]), FakeFetcher(page()), sessions)

    assert await count_rows(sessions) == 0
    # transaction rolled back: no etag stored, so next run fetches in full
    assert await get_state(sessions) is None


async def test_cycle_records_error_and_continues(sessions):
    broken = FakeSource([], source_id="broken")
    healthy = FakeSource([make_item("1")], source_id="healthy")

    failures = await run_cycle(
        [broken, healthy], FakeFetcher(page(), page()), sessions, FakeQueue()
    )

    assert failures == 1
    assert "EmptyFeed" in (await get_state(sessions, "broken")).last_error
    assert (await get_state(sessions, "healthy")).initialized


async def queued_at_of(sessions, external_id: str):
    async with sessions() as session:
        return await session.scalar(
            select(Announcement.queued_at).where(
                Announcement.external_id == external_id
            )
        )


async def test_baseline_rows_are_never_queued(sessions):
    await scrape_source(FakeSource([make_item("1")]), FakeFetcher(page()), sessions)
    queue = FakeQueue()

    assert await publish_pending(sessions, queue) == 0
    assert queue.published == []
    assert await queued_at_of(sessions, "1") is not None


async def test_new_item_is_queued_once(sessions):
    source = FakeSource([make_item("1")])
    fetcher = FakeFetcher(page('"v1"'), page('"v2"'))
    await scrape_source(source, fetcher, sessions)
    source.items = [make_item("1"), make_item("2")]
    new_ids = await scrape_source(source, fetcher, sessions)
    assert await queued_at_of(sessions, "2") is None
    queue = FakeQueue()

    assert await publish_pending(sessions, queue) == 1
    assert queue.published == new_ids
    assert await queued_at_of(sessions, "2") is not None
    assert await publish_pending(sessions, queue) == 0


async def test_redis_failure_leaves_row_for_retry(sessions):
    source = FakeSource([make_item("1")])
    fetcher = FakeFetcher(page('"v1"'), page('"v2"'))
    await scrape_source(source, fetcher, sessions)
    source.items = [make_item("1"), make_item("2")]
    await scrape_source(source, fetcher, sessions)

    with pytest.raises(ConnectionError):
        await publish_pending(sessions, FakeQueue(fail=True))

    assert await queued_at_of(sessions, "2") is None
    queue = FakeQueue()
    assert await publish_pending(sessions, queue) == 1


async def test_cycle_counts_publish_failure(sessions):
    source = FakeSource([make_item("1")])
    fetcher = FakeFetcher(page('"v1"'), page('"v2"'))
    await run_cycle([source], fetcher, sessions, FakeQueue())
    source.items = [make_item("1"), make_item("2")]

    failures = await run_cycle([source], fetcher, sessions, FakeQueue(fail=True))

    assert failures == 1
    assert await queued_at_of(sessions, "2") is None
