import logging
import time
import sqlite3

from outbox import start_outbox_worker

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

    outbox_thread = Thread(
        target=start_outbox_worker,
        daemon=True
    )

    consumer_thread.start()
    outbox_thread.start()

    yield

app = FastAPI(
    title="Payments Service",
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


DB_PATH = "/data/payments.db"


class PaymentRequest(BaseModel):
    order_id: PositiveInt
    amount: PositiveInt
    simulate_failure: bool = False


with closing(sqlite3.connect(DB_PATH)) as db:
    db.execute("""
        CREATE TABLE IF NOT EXISTS payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_id INTEGER NOT NULL,
            amount INTEGER NOT NULL,
            status TEXT NOT NULL
        )
    """)
    db.execute("""
    CREATE TABLE IF NOT EXISTS outbox (
        event_id TEXT PRIMARY KEY,
        event_type TEXT NOT NULL,
        payload TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        created_at TEXT NOT NULL,
        published_at TEXT
    )
    """)
    db.execute("""
    CREATE TABLE IF NOT EXISTS processed_events (
        event_id TEXT PRIMARY KEY,
        processed_at TEXT NOT NULL
    )
    """)

    db.commit()


@app.get("/payments")
def get_payments():
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        payments = db.execute("SELECT * FROM payments").fetchall()
        return [dict(payment) for payment in payments]


@app.post("/payments")
def create_payment(request: PaymentRequest):
    status = "failed" if request.simulate_failure else "completed"

    with closing(sqlite3.connect(DB_PATH)) as db:
        result = db.execute(
            "INSERT INTO payments (order_id, amount, status) VALUES (?, ?, ?)",
            (request.order_id, request.amount, status)
        )

        db.commit()

        return {
            "payment_id": result.lastrowid,
            "order_id": request.order_id,
            "status": status
        }