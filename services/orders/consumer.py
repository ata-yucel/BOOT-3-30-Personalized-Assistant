import json
import pika
import sqlite3
import logging

from pathlib import Path
from contextlib import closing
from uuid import uuid4
from datetime import datetime, time, timezone


DB_PATH = "/data/orders.db"

logger = logging.getLogger("service")

def create_compensation_command(db, event_type, correlation_id, data):
    event = {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "event_version": 1,
        "correlation_id": correlation_id,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "source": "orders-service",
        "data": data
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
            event["event_id"],
            event["event_type"],
            json.dumps(event),
            "pending",
            event["occurred_at"]
        )
    )

def handle_message(channel, method, properties, body):
    try:
        event = json.loads(body)

        correlation_id = event["correlation_id"]
        event_id = event["event_id"]
        event_type = event["event_type"]
        order_id = event["data"]["order_id"]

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
                if event_type == "StockReserved":
                    db.execute(
                        """
                        UPDATE orders SET stock_status = ?
                        WHERE id = ? AND stock_status = 'pending'
                        """,
                        ("reserved", order_id)
                    )

                elif event_type == "StockRejected":
                    db.execute(
                        """
                        UPDATE orders SET stock_status = ?
                        WHERE id = ? AND stock_status = 'pending'
                        """,
                        ("rejected", order_id)
                    )

                elif event_type == "PaymentCompleted":
                    db.execute(
                        """
                        UPDATE orders SET payment_status = ?
                        WHERE id = ? AND payment_status = 'pending'
                        """,
                        ("completed", order_id)
                    )

                elif event_type == "PaymentFailed":
                    db.execute(
                        """
                        UPDATE orders SET payment_status = ?
                        WHERE id = ? AND payment_status = 'pending'
                        """,
                        ("failed", order_id)
                    )
                elif event_type == "StockReleased":
                    db.execute(
                        """
                        UPDATE orders SET stock_status = ?
                        WHERE id = ?
                        AND stock_status = 'reserved'
                        AND status = 'compensating'
                        AND payment_status = 'failed'
                        """,
                        ("released", order_id)
                    )

                elif event_type == "PaymentRefunded":
                    db.execute(
                        """
                        UPDATE orders SET payment_status = ?
                        WHERE id = ?
                        AND payment_status = 'completed'
                        AND status = 'compensating'
                        AND stock_status = 'rejected'
                        """,
                        ("refunded", order_id)
    )

                else:
                    raise ValueError(f"Unsupported event type: {event_type}")

                order = db.execute(
                    """
                    SELECT stock_status, payment_status, status,
                           product_id, quantity, amount
                    FROM orders
                    WHERE id = ?
                    """,
                    (order_id,)
                ).fetchone()

                if order is None:
                    raise ValueError(f"Order not found: {order_id}")

                (
                    stock_status,
                    payment_status,
                    current_status,
                    product_id,
                    quantity,
                    amount
                ) = order

                status = current_status

                if current_status == "pending":

                    if stock_status == "reserved" and payment_status == "completed":
                        status = "completed"

                    elif stock_status == "rejected" and payment_status == "failed":
                        status = "failed"

                    elif stock_status == "reserved" and payment_status == "failed":
                        status = "compensating"

                        create_compensation_command(
                            db,
                            "ReleaseStock",
                            correlation_id,
                            {
                                "order_id": order_id,
                                "product_id": product_id,
                                "quantity": quantity,
                                "reason_code": "PAYMENT_DECLINED"
                            }
                        )

                    elif stock_status == "rejected" and payment_status == "completed":
                        status = "compensating"

                        create_compensation_command(
                            db,
                            "RefundPayment",
                            correlation_id,
                            {
                                "order_id": order_id,
                                "amount": amount,
                                "currency": "TRY",
                                "reason_code": "INSUFFICIENT_STOCK"
                            }
                        )
                    elif current_status == "compensating":
                        if stock_status == "released" and payment_status == "failed":
                            status = "failed"

                        elif stock_status == "rejected" and payment_status == "refunded":
                            status = "failed"

                db.execute(
                    "UPDATE orders SET status = ? WHERE id = ?",
                    (status, order_id)
                )

        logger.info(
            "correlation_id=%s event_id=%s event_type=%s order_id=%s stock_status=%s payment_status=%s order_status=%s",
            correlation_id,
            event_id,
            event_type,
            order_id,
            stock_status,
            payment_status,
            status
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
                queue="orders.queue",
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