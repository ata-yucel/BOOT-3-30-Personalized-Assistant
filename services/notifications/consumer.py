import json
import pika
import sqlite3
import logging

from pathlib import Path
from contextlib import closing
from datetime import datetime, time, timezone


DB_PATH = "/data/notifications.db"

logger = logging.getLogger("service")


def handle_message(channel, method, properties, body):
    try:
        event = json.loads(body)

        correlation_id = event["correlation_id"]
        event_id = event["event_id"]
        data = event["data"]

        message = f"Order {data['order_id']} has been received."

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

                notification = db.execute(
                    """
                    SELECT id
                    FROM notifications
                    WHERE order_id = ? AND message = ?
                    """,
                    (data["order_id"], message)
                ).fetchone()

                if notification is not None:
                    logger.info(
                        "correlation_id=%s event_id=%s order_id=%s duplicate_notification=true",
                        correlation_id,
                        event_id,
                        data["order_id"]
                    )

                    db.commit()
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    return

                db.execute(
                    """
                    INSERT INTO notifications (order_id, message)
                    VALUES (?, ?)
                    """,
                    (
                        data["order_id"],
                        message
                    )
                )

        logger.info(
            "correlation_id=%s event_id=%s order_id=%s notification_created=true",
            correlation_id,
            event_id,
            data["order_id"]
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
                queue="notifications.queue",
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