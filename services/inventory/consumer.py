import json
import pika
import sqlite3
import logging
import os
import time

from pathlib import Path
from contextlib import closing
from uuid import uuid4
from datetime import datetime, timezone


DB_PATH = os.getenv("DB_PATH", "/data/inventory.db")

logger = logging.getLogger("service")

def release_stock(db, data):
    reservation = db.execute(
        """
        SELECT product_id, quantity, status
        FROM stock_reservations
        WHERE order_id = ?
        """,
        (data["order_id"],)
    ).fetchone()

    if reservation is None:
        raise ValueError("Stock reservation not found")

    product_id, quantity, status = reservation

    if product_id != data["product_id"] or quantity != data["quantity"]:
        raise ValueError("Stock reservation mismatch")

    if status == "released":
        return

    if status != "reserved":
        raise ValueError("Invalid reservation status")

    cursor = db.execute(
        """
        UPDATE products
        SET stock = stock + ?
        WHERE id = ?
        """,
        (quantity, product_id)
    )

    if cursor.rowcount != 1:
        raise ValueError("Product not found")

    db.execute(
        """
        UPDATE stock_reservations
        SET status = ?
        WHERE order_id = ?
        """,
        ("released", data["order_id"])
    )

def handle_message(channel, method, properties, body):
    try:
        event = json.loads(body)

        correlation_id = event["correlation_id"]
        event_id = event["event_id"]
        event_type = event["event_type"]
        data = event["data"]

        with closing(sqlite3.connect(DB_PATH)) as db:
            with db:
                cursor = db.execute(
                    """
                    INSERT INTO processed_events (event_id, processed_at)
                    VALUES (?, ?)
                    ON CONFLICT(event_id) DO NOTHING
                    """,
                    (
                        event_id,
                        datetime.now(timezone.utc).isoformat()
                    )
                )

                if cursor.rowcount == 0:
                    logger.info(
                        "correlation_id=%s event_id=%s duplicate_event=true",
                        correlation_id,
                        event_id
                    )

                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    return

                result_data = {
                    "order_id": data["order_id"],
                    "product_id": data["product_id"],
                    "quantity": data["quantity"]
                }

                if event_type == "OrderPlaced":
                    reservation = db.execute(
                        """
                        SELECT product_id, quantity, status
                        FROM stock_reservations
                        WHERE order_id = ?
                        """,
                        (data["order_id"],)
                    ).fetchone()

                    if reservation is not None:
                        product_id, quantity, reservation_status = reservation

                        if product_id != data["product_id"] or quantity != data["quantity"]:
                            raise ValueError("Stock reservation mismatch")

                        logger.info(
                            "correlation_id=%s event_id=%s order_id=%s duplicate_reservation=true",
                            correlation_id,
                            event_id,
                            data["order_id"]
                        )

                        db.commit()
                        channel.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    cursor = db.execute(
                        """
                        UPDATE products
                        SET stock = stock - ?
                        WHERE id = ? AND stock >= ?
                        """,
                        (
                            data["quantity"],
                            data["product_id"],
                            data["quantity"]
                        )
                    )

                    if cursor.rowcount == 1:
                        db.execute(
                            """
                            INSERT INTO stock_reservations (
                                order_id,
                                product_id,
                                quantity,
                                status
                            )
                            VALUES (?, ?, ?, ?)
                            """,
                            (
                                data["order_id"],
                                data["product_id"],
                                data["quantity"],
                                "reserved"
                            )
                        )

                        result_type = "StockReserved"

                    else:
                        db.execute(
                            """
                            INSERT INTO stock_reservations (
                                order_id,
                                product_id,
                                quantity,
                                status
                            )
                            VALUES (?, ?, ?, ?)
                            """,
                            (
                                data["order_id"],
                                data["product_id"],
                                data["quantity"],
                                "rejected"
                            )
                        )

                        result_type = "StockRejected"
                        result_data["reason_code"] = "INSUFFICIENT_STOCK"
                        result_data["reason_message"] = "Not enough stock or product not found."

                elif event_type == "ReleaseStock":
                    release_stock(db, data)

                    result_type = "StockReleased"
                    result_data["stock_status"] = "released"

                else:
                    raise ValueError(f"Unsupported event type: {event_type}")

                result_event = {
                    "event_id": str(uuid4()),
                    "event_type": result_type,
                    "event_version": 1,
                    "correlation_id": correlation_id,
                    "occurred_at": datetime.now(timezone.utc).isoformat(),
                    "source": "inventory-service",
                    "data": result_data
                }

                db.execute(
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
                        result_event["event_id"],
                        result_event["event_type"],
                        json.dumps(result_event),
                        "pending",
                        result_event["occurred_at"]
                    )
                )

        logger.info(
            "correlation_id=%s event_id=%s order_id=%s result_event_id=%s result_event_type=%s outbox_saved=true",
            correlation_id,
            event_id,
            data["order_id"],
            result_event["event_id"],
            result_type
        )

        channel.basic_ack(delivery_tag=method.delivery_tag)

    except Exception:
        logger.exception(
            "correlation_id=%s event_processing_failed",
            properties.correlation_id
        )

        channel.basic_reject(
        delivery_tag=method.delivery_tag,
        requeue=True
        )

def start_consumer():
    username = Path("/run/secrets/rabbitmq_user").read_text().strip()
    password = Path("/run/secrets/rabbitmq_password").read_text().strip()

    credentials = pika.PlainCredentials(username, password)

    parameters = pika.ConnectionParameters(
        host="rabbitmq",
        port=5672,
        virtual_host="/",
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=10
    )

    while True:
        connection = None

        try:
            connection = pika.BlockingConnection(parameters)

            channel = connection.channel()

            channel.basic_qos(prefetch_count=1)

            channel.basic_consume(
                queue="inventory.queue",
                on_message_callback=handle_message,
                auto_ack=False
            )

            logger.info("consumer_connected=true")

            channel.start_consuming()

        except (pika.exceptions.AMQPError, OSError):
            logger.exception("consumer_connection_failed")

        finally:
            if connection is not None and connection.is_open:
                connection.close()

        time.sleep(5)