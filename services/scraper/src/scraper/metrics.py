from prometheus_client import Counter, Gauge, Histogram

FETCHES = Counter(
    "scraper_fetch_total",
    "Source fetches by outcome",
    ["source", "outcome"],
)

NEW_ANNOUNCEMENTS = Counter(
    "scraper_new_announcements_total",
    "New announcements to notify about (baseline rows not counted)",
    ["source"],
)

QUEUED = Counter(
    "scraper_queued_total",
    "Announcement IDs pushed to the Redis stream",
)

PUBLISH_FAILURES = Counter(
    "scraper_publish_failures_total",
    "Cycles where pushing to the Redis stream failed",
)

LAST_SUCCESS = Gauge(
    "scraper_last_success_timestamp_seconds",
    "Unix time of the last successful scrape",
    ["source"],
)

CYCLE_DURATION = Histogram(
    "scraper_cycle_duration_seconds",
    "Time to scrape every source once",
    buckets=(0.5, 1, 2, 5, 10, 30, 60),
)

OUTCOMES = ("ok", "not_modified", "error")


def init_source_metrics(source_ids: list[str]) -> None:
    """Create every label set at 0 so rate() works before the first error"""
    for source_id in source_ids:
        for outcome in OUTCOMES:
            FETCHES.labels(source=source_id, outcome=outcome)
        NEW_ANNOUNCEMENTS.labels(source=source_id)
