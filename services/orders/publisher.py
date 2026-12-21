import json
import pika

from pathlib import Path


ROUTING_KEYS = {
    "OrderPlaced": "order.placed",
    "StockReserved": "stock.reserved",
    "StockRejected": "stock.rejected",
    "PaymentCompleted": "payment.completed",
    "PaymentFailed": "payment.failed",
    "ReleaseStock": "stock.release",
    "RefundPayment": "payment.refund"
}


def publish_event(event):
    routing_key = ROUTING_KEYS[event["event_type"]]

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

    connection = pika.BlockingConnection(parameters)

    try:
        channel = connection.channel()

        channel.confirm_delivery()

        channel.basic_publish(
            exchange="order.events",
            routing_key=routing_key,
            body=json.dumps(event),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                message_id=event["event_id"],
                correlation_id=event["correlation_id"]
            ),
            mandatory=True
        )

    finally:
        connection.close()