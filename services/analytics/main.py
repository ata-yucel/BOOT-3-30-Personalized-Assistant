import json
import time
import logging
import sqlite3

from threading import Thread
from logging.handlers import RotatingFileHandler
from contextlib import closing, asynccontextmanager
from fastapi import FastAPI, Request
from consumer import start_consumer


@asynccontextmanager
async def lifespan(app: FastAPI):
    consumer_thread = Thread(
        target=start_consumer,
        daemon=True
    )

    consumer_thread.start()

    yield


app = FastAPI(
    title="Analytics Service",
    lifespan=lifespan
)

logger = logging.getLogger("service")
logger.setLevel(logging.INFO)

handler = RotatingFileHandler(
    "/logs/access.log",
    maxBytes=10 * 1024 * 1024,
    backupCount=3
)

handler.setFormatter(
    logging.Formatter("%(asctime)s %(levelname)s %(message)s")
)

logger.addHandler(handler)


@app.middleware("http")
async def log_request(request: Request, call_next):
    correlation_id = request.headers.get("X-Correlation-ID", "unknown")
    start = time.perf_counter()

    status = 500

    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        duration = (time.perf_counter() - start) * 1000

        logger.info(
            "correlation_id=%s method=%s path=%s status=%s duration_ms=%.2f",
            correlation_id,
            request.method,
            request.url.path,
            status,
            duration
        )


DB_PATH = "/data/analytics.db"


with closing(sqlite3.connect(DB_PATH)) as db:
    db.execute("""
        CREATE TABLE IF NOT EXISTS events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            event_version INTEGER NOT NULL,
            correlation_id TEXT NOT NULL,
            source TEXT NOT NULL,
            payload TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            received_at TEXT NOT NULL
        )
    """)

    db.commit()


@app.get("/analytics")
def get_analytics():
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row

        events = db.execute("""
            SELECT * FROM events
            ORDER BY received_at DESC
        """).fetchall()

        result = []

        for row in events:
            event = dict(row)
            event["payload"] = json.loads(event["payload"])
            result.append(event)

        return result