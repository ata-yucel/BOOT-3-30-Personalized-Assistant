import json
import pika
import sqlite3
import logging
import time

from pathlib import Path
from contextlib import closing
from datetime import datetime, timezone


DB_PATH = "/data/analytics.db"

logger = logging.getLogger("service")


def handle_message(channel, method, properties, body):
    try:
        event = json.loads(body)

        event_id = event["event_id"]
        correlation_id = event["correlation_id"]
        event_type = event["event_type"]

        with closing(sqlite3.connect(DB_PATH)) as db:
            with db:
                cursor = db.execute(
                    """
                    INSERT INTO events (
                        event_id,
                        event_type,
                        event_version,
                        correlation_id,
                        source,
                        payload,
                        occurred_at,
                        received_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(event_id) DO NOTHING
                    """,
                    (
                        event_id,
                        event_type,
                        event["event_version"],
                        correlation_id,
                        event["source"],
                        json.dumps(event),
                        event["occurred_at"],
                        datetime.now(timezone.utc).isoformat()
                    )
                )

                duplicate = cursor.rowcount == 0

        if duplicate:
            logger.info(
                "correlation_id=%s event_id=%s duplicate_event=true",
                correlation_id,
                event_id
            )

        else:
            logger.info(
                "correlation_id=%s event_id=%s event_type=%s analytics_saved=true",
                correlation_id,
                event_id,
                event_type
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
                queue="analytics.queue",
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