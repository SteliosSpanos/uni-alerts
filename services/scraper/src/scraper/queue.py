import structlog
from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql import func

from alerts_core.models import Announcement
from alerts_core.streams import STREAM

log = structlog.get_logger()

Sessions = async_sessionmaker[AsyncSession]

BATCH_SIZE = 100
STREAM_MAX_LEN = 10_000


class Queue:
    """Writes announcement IDs to the Redis stream. Only the ID goes in the queue"""

    def __init__(self, client: Redis) -> None:
        self.client = client

    async def publish(self, ids: list[int]) -> None:
        async with self.client.pipeline(transaction=False) as pipe:
            for announcement_id in ids:
                pipe.xadd(
                    STREAM,
                    {"id": str(announcement_id)},
                    maxlen=STREAM_MAX_LEN,
                    approximate=True,
                )
            # Executes all the instructions in the pipe in a single connection with Redis server
            await pipe.execute()


async def publish_pending(sessions: Sessions, queue: Queue) -> int:
    """Push every stored announcement that was never queued. Return how many"""
    async with sessions.begin() as session:
        ids = list(
            await session.scalars(
                select(Announcement.id)
                .where(Announcement.queued_at.is_(None))
                .order_by(Announcement.id)
                .limit(BATCH_SIZE)
                .with_for_update(
                    skip_locked=True
                )  # Locks the selected rows until the transction is over
            )
        )

        if not ids:
            return 0

        await queue.publish(ids)
        await session.execute(
            update(Announcement)
            .where(Announcement.id.in_(ids))
            .values(
                queued_at=func.now()
            )  # Set queued_at so the record is not selected again in the future
        )

    log.info("announcements_queued", count=len(ids))
    return len(ids)
