import pika
import json
import time


def test_order_flow():
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host="rabbitmq")
    )
    channel = connection.channel()

    channel.queue_declare(queue="order-placed", durable=True)
    channel.queue_declare(queue="order-status", durable=True)

    order = {
        "orderId": "test-integration-1",
        "productId": "product-1",
        "quantity": 1,
        "amount": 100
    }

    channel.basic_publish(
        exchange="",
        routing_key="order-placed",
        body=json.dumps(order),
    )

    time.sleep(2)  # allow processing

    method, properties, body = channel.basic_get("order-status", auto_ack=True)

    assert body is not None
    event = json.loads(body)
    assert event["orderId"] == "test-integration-1"
    assert event["status"] in ["FULFILLED", "FAILED"]

    connection.close()
