import json
import os
import ssl
import time
from http.client import HTTPSConnection, HTTPException
from pathlib import Path


def request_json(connection, api_key, path, payload=None):
    headers = {"apikey": api_key}
    method = "GET"
    body = None

    if payload is not None:
        method = "POST"
        headers["Content-Type"] = "application/json"
        body = json.dumps(payload).encode("utf-8")

    connection.request(method, path, body=body, headers=headers)
    response = connection.getresponse()
    content = response.read()

    if response.status != 200:
        return response.status, None

    return response.status, json.loads(content)


def wait_for_assistant(connection, api_key):
    for attempt in range(4):
        status, health = request_json(connection, api_key, "/assistant/health")

        if status == 200 and health == {"status": "ok"}:
            return

        if status not in {502, 503, 504}:
            break

        if attempt < 3:
            time.sleep(1)

    raise RuntimeError(f"Assistant readiness check failed (HTTP {status})")


def read_order_status(connection, api_key, order_id):
    status, orders = request_json(connection, api_key, "/orders")

    if status != 200 or not isinstance(orders, list):
        raise RuntimeError(f"Could not read the customer's orders (HTTP {status})")

    order = next((item for item in orders if item.get("id") == order_id), None)

    if order is None or not isinstance(order.get("status"), str):
        raise RuntimeError(f"Test order {order_id} was not found for this customer")

    return order["status"]


def main():
    api_key = os.environ["BOOT30_TEST_API_KEY"]
    order_id = int(os.environ["BOOT30_TEST_ORDER_ID"])
    deploy_dir = Path(os.environ["BOOT30_DEPLOY_DIR"])
    ca_file = deploy_dir / "secrets" / "local-ca" / "rootCA.pem"

    if order_id < 1:
        raise ValueError("BOOT30_TEST_ORDER_ID must be a positive integer")

    tls_context = ssl.create_default_context(cafile=str(ca_file))
    connection = HTTPSConnection("localhost", 8443, context=tls_context, timeout=35)

    try:
        wait_for_assistant(connection, api_key)
        expected_status = read_order_status(connection, api_key, order_id)

        http_status, answer = request_json(
            connection,
            api_key,
            "/assistant/chat",
            {
                "persona_id": "customer-support",
                "message": f"Where is order {order_id}?",
            },
        )

        if http_status != 200 or not isinstance(answer, dict):
            raise RuntimeError(f"Assistant chat request failed (HTTP {http_status})")

        lookup = answer.get("lookup")
        if not answer.get("model") or not isinstance(lookup, dict):
            raise RuntimeError("Assistant did not return a model-backed order lookup")

        if lookup.get("order_id") != order_id:
            raise RuntimeError(f"Assistant did not look up test order {order_id}")

        current_status = read_order_status(connection, api_key, order_id)
        if current_status != expected_status:
            raise RuntimeError("Test order status changed during the smoke test")

        if lookup.get("status") != expected_status:
            raise RuntimeError(
                f"Order status mismatch: expected {expected_status!r}, "
                f"got {lookup.get('status')!r}"
            )

        print(f"Smoke test passed: order {order_id} status is {expected_status}")
    finally:
        connection.close()


if __name__ == "__main__":
    try:
        main()
    except (KeyError, OSError, HTTPException, ValueError, RuntimeError) as exc:
        raise SystemExit(f"Smoke test failed: {exc}") from None