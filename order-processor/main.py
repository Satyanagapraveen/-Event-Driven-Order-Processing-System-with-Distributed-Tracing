import json
import time
import pika
import os
import requests

from opentelemetry import trace
from opentelemetry.propagate import inject
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter


# ================= OpenTelemetry =================
resource = Resource.create({"service.name": "order-processor"})
provider = TracerProvider(resource=resource)
trace.set_tracer_provider(provider)

exporter = OTLPSpanExporter(endpoint="http://jaeger:4317", insecure=True)
provider.add_span_processor(BatchSpanProcessor(exporter))
tracer = trace.get_tracer(__name__)
# =================================================


RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
INVENTORY_URL = os.getenv(
    "INVENTORY_URL",
    "http://mock-inventory:8000/inventory/reserve"
)

ORDER_QUEUE = "order-placed"
ORDER_DLQ = "order-placed-dlq"
INVENTORY_QUEUE = "inventory-check"
ORDER_STATUS_QUEUE = "order-status"

MAX_RETRIES = 3
BASE_DELAY = 1  # seconds

# 🔐 In-memory idempotency store (acceptable per spec)
PROCESSED_ORDERS = set()


def connect():
    while True:
        try:
            print("🔌 Connecting to RabbitMQ...")
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
        except pika.exceptions.AMQPConnectionError:
            time.sleep(5)


def process_order(ch, method, properties, body):
    with tracer.start_as_current_span("process-order") as span:
        try:
            data = json.loads(body)
            order_id = data.get("orderId")
            product_id = data.get("productId")
            quantity = data.get("quantity")
            user_id = data.get("userId", "unknown")

            span.set_attribute("order.id", order_id)

            print("\n========== ORDER RECEIVED ==========")
            print("Raw:", data)

            # ---------- Validation ----------
            if not order_id or not product_id or not isinstance(quantity, int) or quantity <= 0:
                print("❌ Validation failed")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                return

            # ---------- Idempotency ----------
            if order_id in PROCESSED_ORDERS:
                print(f"⚠️ Duplicate order ignored: {order_id}")
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            PROCESSED_ORDERS.add(order_id)

            # ---------- Inventory HTTP call with retry ----------
            payload = {"productId": product_id, "quantity": quantity}

            for attempt in range(MAX_RETRIES):
                try:
                    res = requests.post(INVENTORY_URL, json=payload, timeout=3)

                    if res.status_code == 200 and res.json().get("success"):
                        event = {
                            "orderId": order_id,
                            "status": "FULFILLED",
                            "timestamp": time.time()
                        }

                        ch.basic_publish(
                            exchange="",
                            routing_key=ORDER_STATUS_QUEUE,
                            body=json.dumps(event)
                        )

                        print(f"✅ Order fulfilled: {order_id}")
                        ch.basic_ack(delivery_tag=method.delivery_tag)
                        return

                    else:
                        raise Exception("Inventory rejected")

                except Exception as e:
                    delay = BASE_DELAY * (2 ** attempt)
                    print(f"🔁 Retry {attempt + 1} after {delay}s")
                    time.sleep(delay)

            # ---------- Retries exhausted → DLQ ----------
            print("❌ Inventory retries exhausted → DLQ")

            fail_event = {
                "orderId": order_id,
                "status": "FAILED",
                "reason": "Inventory unavailable",
                "timestamp": time.time()
            }

            ch.basic_publish(
                exchange="",
                routing_key=ORDER_STATUS_QUEUE,
                body=json.dumps(fail_event)
            )

            # 🚨 Send to DLQ
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        except Exception as e:
            print("🔥 Fatal processing error:", e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def main():
    conn = connect()
    ch = conn.channel()

    # ---------- DLQ ----------
    ch.queue_declare(queue=ORDER_DLQ, durable=True)

    ch.queue_declare(
        queue=ORDER_QUEUE,
        durable=True,
        arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": ORDER_DLQ
        }
    )

    ch.queue_declare(queue=ORDER_STATUS_QUEUE, durable=True)

    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=ORDER_QUEUE, on_message_callback=process_order)

    print("🚀 Order Processor RUNNING with DLQ enabled...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
