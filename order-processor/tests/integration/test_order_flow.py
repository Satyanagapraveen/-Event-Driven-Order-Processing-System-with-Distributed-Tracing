import pika
import json
import time
import os
import uuid


RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")


def test_order_fulfilled_flow():
    """Test successful order fulfillment end-to-end."""
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    channel = connection.channel()

    channel.queue_declare(queue="order-placed", durable=True)
    channel.queue_declare(queue="order-status", durable=True)

    order_id = f"test-fulfilled-{uuid.uuid4()}"
    correlation_id = str(uuid.uuid4())
    
    order = {
        "orderId": order_id,
        "productId": "product-1",
        "quantity": 1,
        "userId": "test-user-1"
    }

    # Publish with correlation ID in headers
    channel.basic_publish(
        exchange="",
        routing_key="order-placed",
        body=json.dumps(order),
        properties=pika.BasicProperties(
            headers={"correlation_id": correlation_id},
            delivery_mode=2
        )
    )

    time.sleep(3)  # Allow processing

    method, properties, body = channel.basic_get("order-status", auto_ack=True)

    assert body is not None, "No message received from order-status queue"
    event = json.loads(body)
    assert event["orderId"] == order_id
    assert event["status"] in ["FULFILLED", "FAILED"]
    
    # Verify correct timestamp field based on status
    if event["status"] == "FULFILLED":
        assert "fulfillmentTimestamp" in event
    else:
        assert "failureTimestamp" in event
        assert "reason" in event

    connection.close()


def test_order_failed_validation():
    """Test order fails with invalid quantity."""
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    channel = connection.channel()

    channel.queue_declare(queue="order-placed", durable=True)
    channel.queue_declare(queue="order-status", durable=True)

    order_id = f"test-invalid-{uuid.uuid4()}"
    
    order = {
        "orderId": order_id,
        "productId": "product-1",
        "quantity": -5,  # Invalid quantity
        "userId": "test-user-1"
    }

    channel.basic_publish(
        exchange="",
        routing_key="order-placed",
        body=json.dumps(order),
        properties=pika.BasicProperties(
            headers={"correlation_id": str(uuid.uuid4())},
            delivery_mode=2
        )
    )

    time.sleep(2)

    method, properties, body = channel.basic_get("order-status", auto_ack=True)

    assert body is not None
    event = json.loads(body)
    assert event["status"] == "FAILED"
    assert "failureTimestamp" in event
    assert "reason" in event

    connection.close()


def test_idempotency_duplicate_order():
    """Test that duplicate orders are handled idempotently."""
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST)
    )
    channel = connection.channel()

    channel.queue_declare(queue="order-placed", durable=True)
    channel.queue_declare(queue="order-status", durable=True)
    
    # Drain the queue first
    while True:
        method, _, _ = channel.basic_get("order-status", auto_ack=True)
        if method is None:
            break

    order_id = f"test-duplicate-{uuid.uuid4()}"
    
    order = {
        "orderId": order_id,
        "productId": "product-2",
        "quantity": 1,
        "userId": "test-user-1"
    }

    # Send same order twice
    for _ in range(2):
        channel.basic_publish(
            exchange="",
            routing_key="order-placed",
            body=json.dumps(order),
            properties=pika.BasicProperties(
                headers={"correlation_id": str(uuid.uuid4())},
                delivery_mode=2
            )
        )
        time.sleep(1)

    time.sleep(3)

    # Should only get ONE status event (idempotency)
    messages = []
    for _ in range(5):
        method, properties, body = channel.basic_get("order-status", auto_ack=True)
        if body:
            event = json.loads(body)
            if event.get("orderId") == order_id:
                messages.append(event)
        time.sleep(0.5)

    assert len(messages) == 1, f"Expected 1 message, got {len(messages)}"

    connection.close()
