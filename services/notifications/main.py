import logging
import time
import sqlite3

from logging.handlers import RotatingFileHandler
from contextlib import closing, asynccontextmanager
from threading import Thread
from fastapi import FastAPI, Request
from pydantic import BaseModel, PositiveInt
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
    title="Notifications Service",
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


DB_PATH = "/data/notifications.db"


class NotificationRequest(BaseModel):
    order_id: PositiveInt
    message: str


with closing(sqlite3.connect(DB_PATH)) as db:
    db.execute("""
        CREATE TABLE IF NOT EXISTS notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER NOT NULL,
            message TEXT NOT NULL
        )
    """)
    db.execute("""
    CREATE TABLE IF NOT EXISTS processed_events (
        event_id TEXT PRIMARY KEY,
        processed_at TEXT NOT NULL
    )
    """)

    db.commit()


@app.get("/notifications")
def get_notifications():
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        notifications = db.execute(
            "SELECT * FROM notifications"
        ).fetchall()

        return [dict(notification) for notification in notifications]


@app.post("/notifications")
def create_notification(request: NotificationRequest):
    with closing(sqlite3.connect(DB_PATH)) as db:
        result = db.execute(
            "INSERT INTO notifications (order_id, message) VALUES (?, ?)",
            (request.order_id, request.message)
        )

        db.commit()

        return {
            "notification_id": result.lastrowid,
            "status": "created"
        }