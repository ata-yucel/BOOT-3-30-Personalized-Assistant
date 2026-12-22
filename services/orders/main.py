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
from secrets import compare_digest
from fastapi import Depends, FastAPI, Header, HTTPException, Path, Request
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
        payment_status TEXT NOT NULL DEFAULT 'pending',
        customer_id INTEGER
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
    if "customer_id" not in columns:
        db.execute("""
            ALTER TABLE orders
            ADD COLUMN customer_id INTEGER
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


def get_customer_id(request: Request) -> int:
    raw_customer_id = request.headers.get("X-Consumer-Custom-ID", "")

    try:
        customer_id = int(raw_customer_id)
    except ValueError:
        raise HTTPException(status_code=401, detail="Customer identity required") from None

    if not 1 <= customer_id <= 2**63 - 1: # sql lite'ın integer aralığında saklayabildiği değerler
        raise HTTPException(status_code=401, detail="Customer identity required")

    return customer_id


@app.get("/orders")
def get_orders(customer_id: int = Depends(get_customer_id)):
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        orders = db.execute(
            """
            SELECT id, product_id, quantity, amount, status,
                   stock_status, payment_status
            FROM orders
            WHERE customer_id = ?
            """,
            (customer_id,),
        ).fetchall()
        return [dict(order) for order in orders]

def require_assistant_service(
    assistant_token: str = Header(default="", alias="X-Assistant-Token"),
) -> None:
    try:
        with open("/run/secrets/assistant_orders_token", "rb") as secret_file:
            expected_token = secret_file.read().strip()
    except OSError:
        raise HTTPException(status_code=503, detail="Order lookup unavailable") from None

    if not expected_token:
        raise HTTPException(status_code=503, detail="Order lookup unavailable")

    if not compare_digest(assistant_token.encode("utf-8"), expected_token):
        raise HTTPException(status_code=401, detail="Invalid service credential")


@app.get(
    "/internal/orders/{order_id}/status",
    dependencies=[Depends(require_assistant_service)],
)
def get_order_status(
    order_id: int = Path(ge=1, le=2**63 - 1),
    customer_id: int = Depends(get_customer_id),
):
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row
        order = db.execute(
            """
            SELECT id AS order_id, status
            FROM orders
            WHERE id = ? AND customer_id = ?
            """,
            (order_id, customer_id),
        ).fetchone()

    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")

    return dict(order)


@app.post("/orders", status_code=202)
def create_order(
    request: OrderRequest,
    http_request: Request,
    customer_id: int = Depends(get_customer_id),
):
    correlation_id = http_request.headers.get("X-Correlation-ID") or str(uuid4())

    with closing(sqlite3.connect(DB_PATH)) as conn:
        with conn:
            cursor = conn.execute(
                """
                INSERT INTO orders (product_id, quantity, amount, status, customer_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                (request.product_id, request.quantity, request.amount, "pending", customer_id),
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