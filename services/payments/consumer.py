import json
import pika
import sqlite3
import logging

from pathlib import Path
from contextlib import closing
from uuid import uuid4
from datetime import datetime, time, timezone


DB_PATH = "/data/payments.db"

logger = logging.getLogger("service")

def refund_payment(db, data):
    payment = db.execute(
        """
        SELECT id, amount, status
        FROM payments
        WHERE order_id = ?
        """,
        (data["order_id"],)
    ).fetchall()

    if len(payment) != 1:
        raise ValueError("Expected exactly one payment record")

    payment_id, amount, status = payment[0]

    if amount != data["amount"]:
        raise ValueError("Payment amount mismatch")

    if status == "refunded":
        return

    if status != "completed":
        raise ValueError("Invalid payment status")

    db.execute(
        """
        UPDATE payments
        SET status = ?
        WHERE id = ?
        """,
        ("refunded", payment_id)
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
                    "amount": data["amount"],
                    "currency": data["currency"]
                }

                if event_type == "OrderPlaced":
                    payment = db.execute(
                        """
                        SELECT amount, status
                        FROM payments
                        WHERE order_id = ?
                        """,
                        (data["order_id"],)
                    ).fetchone()

                    if payment is not None:
                        amount, payment_status = payment

                        if amount != data["amount"]:
                            raise ValueError("Payment amount mismatch")

                        logger.info(
                            "correlation_id=%s event_id=%s order_id=%s duplicate_payment=true",
                            correlation_id,
                            event_id,
                            data["order_id"]
                        )

                        db.commit()
                        channel.basic_ack(delivery_tag=method.delivery_tag)
                        return
                    status = "failed" if data["simulate_failure"] else "completed"

                    db.execute(
                        """
                        INSERT INTO payments (order_id, amount, status)
                        VALUES (?, ?, ?)
                        """,
                        (
                            data["order_id"],
                            data["amount"],
                            status
                        )
                    )

                    result_data["payment_status"] = status

                    if status == "completed":
                        result_type = "PaymentCompleted"
                    else:
                        result_type = "PaymentFailed"
                        result_data["reason_code"] = "PAYMENT_DECLINED"
                        result_data["reason_message"] = "Payment could not be completed."

                elif event_type == "RefundPayment":
                    refund_payment(db, data)

                    result_type = "PaymentRefunded"
                    result_data["payment_status"] = "refunded"

                else:
                    raise ValueError(f"Unsupported event type: {event_type}")

                result_event = {
                    "event_id": str(uuid4()),
                    "event_type": result_type,
                    "event_version": 1,
                    "correlation_id": correlation_id,
                    "occurred_at": datetime.now(timezone.utc).isoformat(),
                    "source": "payments-service",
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
                queue="payments.queue",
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