import os
import time
import logging
import sqlite3
import json
#import httpx
import pika

from consumer import start_consumer
from uuid import uuid4
from datetime import datetime, timezone
from outbox import start_outbox_worker
from threading import Thread

from logging.handlers import RotatingFileHandler
from contextlib import closing, asynccontextmanager
from fastapi import FastAPI, Request
from pydantic import BaseModel, PositiveInt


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
    title="Orders Service",
    lifespan=lifespan
)

logger = logging.getLogger("service") # service adında bir logger oluşturuyoruz. Bu logger, uygulamanın loglarını kaydetmek için kullanılacak.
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


DB_PATH = "/data/orders.db"

# INVENTORY_URL = os.getenv("INVENTORY_URL", "http://inventory:8000")
# PAYMENTS_URL = os.getenv("PAYMENTS_URL", "http://payments:8000")
# NOTIFICATIONS_URL = os.getenv("NOTIFICATIONS_URL", "http://notifications:8000")


class OrderRequest(BaseModel): # OrderRequest, bu class'tan inheritance yoluyla veri doğrulama (Data Validation) özelliklerini kazanıyor.
    product_id: PositiveInt
    quantity: PositiveInt
    amount: PositiveInt
    simulate_failure: bool = False


with closing(sqlite3.connect(DB_PATH)) as db:
    db.execute("""
    CREATE TABLE IF NOT EXISTS orders (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        product_id INTEGER NOT NULL,
        quantity INTEGER NOT NULL,
        amount INTEGER NOT NULL,
        status TEXT NOT NULL,
        stock_status TEXT NOT NULL DEFAULT 'pending',
        payment_status TEXT NOT NULL DEFAULT 'pending'
    )
    """)
    columns = {
    column[1]
    for column in db.execute("PRAGMA table_info(orders)").fetchall()  # PRAGMA table_info(orders) sorgusu, orders tablosunun sütun bilgilerini döndürür. Bu bilgiler, sütun adlarını ve diğer özellikleri içerir.
}

    if "stock_status" not in columns:
        db.execute("""
            ALTER TABLE orders
            ADD COLUMN stock_status TEXT NOT NULL DEFAULT 'pending'
        """)

    if "payment_status" not in columns:
        db.execute("""
            ALTER TABLE orders
            ADD COLUMN payment_status TEXT NOT NULL DEFAULT 'pending'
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


# def update_order_status(order_id, status):
#     with closing(sqlite3.connect(DB_PATH)) as db:
#         db.execute(
#             "UPDATE orders SET status = ? WHERE id = ?",
#             (status, order_id)
#         )

#         db.commit()


@app.get("/orders")
def get_orders():
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        orders = db.execute("SELECT * FROM orders").fetchall()
        return [dict(order) for order in orders]


@app.post("/orders", status_code=202)
def create_order(request: OrderRequest, http_request: Request):
    correlation_id = http_request.headers.get("X-Correlation-ID") or str(uuid4())

    with closing(sqlite3.connect(DB_PATH)) as conn:
        with conn:
            cursor = conn.execute(
                """
                INSERT INTO orders (product_id, quantity, amount, status)
                VALUES (?, ?, ?, ?)
                """,
                (request.product_id, request.quantity, request.amount, "pending")
            )

            order_id = cursor.lastrowid

            event = {
                "event_id": str(uuid4()), # her event için benzersiz bir kimlik oluşturmak için uuid4() fonksiyonu kullanılır
                "event_type": "OrderPlaced",
                "event_version": 1,
                "correlation_id": correlation_id,
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "source": "orders-service",
                "data": {
                    "order_id": order_id,
                    "product_id": request.product_id,
                    "quantity": request.quantity,
                    "amount": request.amount,
                    "currency": "TRY",
                    "simulate_failure": request.simulate_failure
                }
            }

            conn.execute(
                """
                INSERT INTO outbox (
                    event_id,
                    event_type,
                    payload,
                    status,
                    created_at
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    event["event_id"],
                    event["event_type"],
                    json.dumps(event),
                    "pending",
                    event["occurred_at"]
                )
            )

    logger.info(
        "correlation_id=%s event_id=%s order_id=%s event_type=OrderPlaced outbox_saved=true",
        correlation_id,
        event["event_id"],
        order_id
    )

    return {
        "order_id": order_id,
        "status": "pending"
    }