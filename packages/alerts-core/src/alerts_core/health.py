import contextlib
import time
from collections.abc import Iterator

import uvicorn
from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

HOST = "0.0.0.0"


class Heartbeat:
    """The loop calls beat() after every cycle. /healthz checks its age"""

    def __init__(self, max_age_seconds: float) -> None:
        self.max_age_seconds = max_age_seconds
        # Startup counts as a beat, so the first cycle has time to finish
        self.last = time.monotonic()

    def beat(self) -> None:
        self.last = time.monotonic()

    def is_alive(self, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        return now - self.last < self.max_age_seconds


def make_app(heartbeat: Heartbeat) -> FastAPI:
    app = FastAPI(
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )

    @app.get("/healthz")
    async def healthz(response: Response) -> dict[str, str]:
        if not heartbeat.is_alive():
            response.status_code = 503
            return {"status": "stalled"}
        return {"status": "ok"}

    @app.get("/ready")
    async def ready() -> dict[str, str]:
        # Scraper serves no traffic, so nothing to gate on
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


class _Server(uvicorn.Server):
    """uvicorn without its signal handlers: main.py owns SIGTERM"""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


def make_server(app: FastAPI, port: int) -> uvicorn.Server:
    config = uvicorn.Config(
        app,
        host=HOST,
        port=port,
        lifespan="off",
        log_config=None,
        access_log=False,
    )

    # It inherits the contructor uvicorn.Server(self, uvicorn.Config)
    return _Server(config)
