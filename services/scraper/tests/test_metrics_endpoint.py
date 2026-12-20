import httpx

import scraper.metrics  # noqa: F401  registers metrics in the default registry
from scraper.server import Heartbeat, make_app


def test_fresh_heartbeat_is_alive():
    hb = Heartbeat(max_age_seconds=10)
    assert hb.is_alive(now=hb.last + 5)


def test_stale_heartbeat_is_dead():
    hb = Heartbeat(max_age_seconds=10)
    assert not hb.is_alive(now=hb.last + 11)


def test_heartbeat_at_exact_max_age_is_dead():
    hb = Heartbeat(max_age_seconds=10)
    assert not hb.is_alive(now=hb.last + 10)


def test_beat_revives_stale_heartbeat():
    hb = Heartbeat(max_age_seconds=10)
    hb.last -= 60
    hb.beat()
    assert hb.is_alive()


def _client(hb: Heartbeat) -> httpx.AsyncClient:
    transport = httpx.ASGITransport(app=make_app(hb))
    return httpx.AsyncClient(transport=transport, base_url="http://test")


async def test_healthz_ok():
    async with _client(Heartbeat(max_age_seconds=10)) as client:
        response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_healthz_stalled_returns_503():
    hb = Heartbeat(max_age_seconds=10)
    hb.last -= 60
    async with _client(hb) as client:
        response = await client.get("/healthz")
    assert response.status_code == 503
    assert response.json() == {"status": "stalled"}


async def test_ready_ok_even_when_stalled():
    hb = Heartbeat(max_age_seconds=10)
    hb.last -= 60
    async with _client(hb) as client:
        response = await client.get("/ready")
    assert response.status_code == 200


async def test_metrics_exposes_scraper_metrics():
    async with _client(Heartbeat(max_age_seconds=10)) as client:
        response = await client.get("/metrics")
    assert response.status_code == 200
    assert "scraper_cycle_duration_seconds_count" in response.text
    assert "# TYPE scraper_fetch_total counter" in response.text
