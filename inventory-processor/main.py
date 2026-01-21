import json
import pika
import time
import os

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

# ---------- OpenTelemetry ----------
resource = Resource.create({"service.name": "inventory-processor"})
provider = TracerProvider(resource=resource)
trace.set_tracer_provider(provider)

exporter = OTLPSpanExporter(endpoint="http://jaeger:4317", insecure=True)
provider.add_span_processor(BatchSpanProcessor(exporter))
tracer = trace.get_tracer(__name__)
# ----------------------------------

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

INVENTORY_QUEUE = "inventory-check"
RELEASE_QUEUE = "inventory-release"

STOCK = {"product-1": 10}


def connect():
    while True:
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
        except pika.exceptions.AMQPConnectionError:
            time.sleep(5)


def check_inventory(ch, method, body):
    data = json.loads(body)

    with tracer.start_as_current_span("inventory-check"):
        pid = data["productId"]
        qty = data["quantity"]

        if STOCK.get(pid, 0) >= qty:
            STOCK[pid] -= qty
            print(f"✅ Reserved {qty} of {pid}")
        else:
            print(f"❌ Insufficient stock {pid}")

    ch.basic_ack(method.delivery_tag)


def release_inventory(ch, method, body):
    data = json.loads(body)

    with tracer.start_as_current_span("inventory-release"):
        pid = data["productId"]
        qty = data["quantity"]
        STOCK[pid] += qty
        print(f"🔄 Released {qty} of {pid}")

    ch.basic_ack(method.delivery_tag)


def main():
    conn = connect()
    ch = conn.channel()

    ch.queue_declare(queue=INVENTORY_QUEUE, durable=True)
    ch.queue_declare(queue=RELEASE_QUEUE, durable=True)

    ch.basic_consume(queue=INVENTORY_QUEUE, on_message_callback=lambda c, m, p, b: check_inventory(c, m, b))
    ch.basic_consume(queue=RELEASE_QUEUE, on_message_callback=lambda c, m, p, b: release_inventory(c, m, b))

    print("📦 Inventory Processor RUNNING...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
