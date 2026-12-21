import json
import time
import logging
import sqlite3
import pika

from contextlib import closing
from datetime import datetime, timezone
from publisher import publish_event


DB_PATH = "/data/inventory.db"
POLL_INTERVAL = 1

logger = logging.getLogger("service")


def get_pending_events():
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.row_factory = sqlite3.Row

        return db.execute(
            """
            SELECT event_id, payload
            FROM outbox
            WHERE status = 'pending'
            ORDER BY created_at
            """
        ).fetchall()


def mark_as_published(event_id):
    with closing(sqlite3.connect(DB_PATH)) as db:
        db.execute(
            """
            UPDATE outbox
            SET status = 'published', published_at = ?
            WHERE event_id = ?
            """,
            (datetime.now(timezone.utc).isoformat(), event_id)
        )

        db.commit()


def start_outbox_worker():
    while True:
        try:
            events = get_pending_events()

            for row in events:
                event = json.loads(row["payload"])

                try:
                    publish_event(event)

                    mark_as_published(event["event_id"])

                    logger.info(
                        "correlation_id=%s event_id=%s event_type=%s published=true",
                        event["correlation_id"],
                        event["event_id"],
                        event["event_type"]
                    )

                except (pika.exceptions.AMQPError, OSError):
                    logger.exception(
                        "event_id=%s outbox_publish_failed",
                        event["event_id"]
                    )
                    break

        except sqlite3.Error:
            logger.exception("outbox_database_error")

        time.sleep(POLL_INTERVAL)