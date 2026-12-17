"""Queue against a real Redis. Set TEST_REDIS_URL (use a spare DB number: the
stream is deleted)."""

import os

import pytest
from redis.asyncio import Redis

from alerts_core.streams import STREAM
from scraper.queue import Queue

TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL")


@pytest.fixture
async def redis():
    if not TEST_REDIS_URL:
        pytest.skip("set TEST_REDIS_URL to run redis tests")
    client = Redis.from_url(TEST_REDIS_URL)
    await client.delete(STREAM)
    yield client
    await client.delete(STREAM)
    await client.aclose()


async def test_publish_writes_only_the_id(redis):
    await Queue(redis).publish([5, 7])

    entries = await redis.xrange(STREAM)
    assert [e[1] for e in entries] == [{b"id": b"5"}, {b"id": b"7"}]
