import json
import time
import pika
import os
import random

from opentelemetry import trace
from opentelemetry.propagate import extract
from opentelemetry.context import attach, detach
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

# ---------- OpenTelemetry ----------
resource = Resource.create({"service.name": "payment-processor"})
provider = TracerProvider(resource=resource)
trace.set_tracer_provider(provider)

exporter = OTLPSpanExporter(endpoint="http://jaeger:4317", insecure=True)
provider.add_span_processor(BatchSpanProcessor(exporter))
tracer = trace.get_tracer(__name__)
# ----------------------------------

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

PAYMENT_QUEUE = "payment-requested"
PAYMENT_FAILED_QUEUE = "payment-failed"
ORDER_STATUS_QUEUE = "order-status"


def connect():
    while True:
        try:
            print("🔌 Connecting to RabbitMQ (Payment)...")
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
        except pika.exceptions.AMQPConnectionError:
            time.sleep(5)


def process_payment(ch, method, properties, body):
    data = json.loads(body)

    ctx = extract(properties.headers or {})
    token = attach(ctx)

    with tracer.start_as_current_span("process-payment") as span:
        order_id = data["orderId"]
        amount = data["amount"]

        span.set_attribute("order.id", order_id)
        span.set_attribute("payment.amount", amount)

        print("\n========== PAYMENT ==========")
        print("Raw:", data)

        time.sleep(2)

        success = random.choice([True, False])

        if success:
            event = {
                "orderId": order_id,
                "status": "PAID",
                "timestamp": time.time()
            }
            ch.basic_publish(
                exchange="",
                routing_key=ORDER_STATUS_QUEUE,
                body=json.dumps(event)
            )
            print(f"✅ PAYMENT SUCCESS {order_id}")

        else:
            event = {
                "orderId": order_id,
                "amount": amount,
                "reason": "Payment declined",
                "timestamp": time.time()
            }
            ch.basic_publish(
                exchange="",
                routing_key=PAYMENT_FAILED_QUEUE,
                body=json.dumps(event)
            )
            print(f"❌ PAYMENT FAILED {order_id}")

    detach(token)
    ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    conn = connect()
    ch = conn.channel()

    ch.queue_declare(queue=PAYMENT_QUEUE, durable=True)
    ch.queue_declare(queue=PAYMENT_FAILED_QUEUE, durable=True)
    ch.queue_declare(queue=ORDER_STATUS_QUEUE, durable=True)

    ch.basic_consume(queue=PAYMENT_QUEUE, on_message_callback=process_payment)
    print("💳 Payment Processor RUNNING...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
