import logging
import time
import sqlite3

from logging.handlers import RotatingFileHandler
from contextlib import closing, asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, PositiveInt
from threading import Thread
from consumer import start_consumer
from outbox import start_outbox_worker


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
    title="Inventory Service",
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


DB_PATH = "/data/inventory.db"


class StockRequest(BaseModel):
    product_id: PositiveInt
    quantity: PositiveInt


with closing(sqlite3.connect(DB_PATH)) as db:
    db.execute("""
        CREATE TABLE IF NOT EXISTS products (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            stock INTEGER NOT NULL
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

    db.executemany(
        "INSERT OR IGNORE INTO products VALUES (?, ?, ?)",
        [
            (1, "Laptop", 10),
            (2, "Keyboard", 20),
            (3, "Mouse", 30)
        ]
    )

    db.execute("""
    CREATE TABLE IF NOT EXISTS stock_reservations (
        order_id INTEGER PRIMARY KEY,
        product_id INTEGER NOT NULL,
        quantity INTEGER NOT NULL,
        status TEXT NOT NULL
    )
    """)
    
    db.execute("""
    CREATE TABLE IF NOT EXISTS processed_events (
        event_id TEXT PRIMARY KEY,
        processed_at TEXT NOT NULL
    )
    """)

    db.commit()


@app.get("/inventory")
def get_inventory():
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        products = db.execute("SELECT * FROM products").fetchall()
        return [dict(product) for product in products]


@app.post("/inventory/reserve")
def reserve_stock(request: StockRequest):
    with closing(sqlite3.connect(DB_PATH)) as db:
        result = db.execute(
            """
            UPDATE products
            SET stock = stock - ?
            WHERE id = ? AND stock >= ?
            """,
            (request.quantity, request.product_id, request.quantity)
        )

        if result.rowcount == 0:
            raise HTTPException(
                status_code=409,
                detail="Product not found or insufficient stock"
            )

        db.commit()

    return {"status": "reserved"}


@app.post("/inventory/release")
def release_stock(request: StockRequest):
    with closing(sqlite3.connect(DB_PATH)) as db:
        result = db.execute(
            "UPDATE products SET stock = stock + ? WHERE id = ?",
            (request.quantity, request.product_id)
        )

        if result.rowcount == 0:
            raise HTTPException(
                status_code=404,
                detail="Product not found"
            )

        db.commit()

    return {"status": "released"}