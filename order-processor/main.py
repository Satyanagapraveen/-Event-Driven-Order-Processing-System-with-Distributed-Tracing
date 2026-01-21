import json
import time
import pika
import os
import requests
import logging
import uuid

from opentelemetry import trace
from opentelemetry.propagate import inject, extract
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

# ================= Structured Logging =================
class TraceLogFormatter(logging.Formatter):
    def format(self, record):
        span = trace.get_current_span()
        ctx = span.get_span_context()
        record.trace_id = format(ctx.trace_id, '032x') if ctx.trace_id else "N/A"
        record.span_id = format(ctx.span_id, '016x') if ctx.span_id else "N/A"
        return super().format(record)

logger = logging.getLogger("order-processor")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(TraceLogFormatter(
    '{"timestamp": "%(asctime)s", "level": "%(levelname)s", "message": "%(message)s", '
    '"trace_id": "%(trace_id)s", "span_id": "%(span_id)s"}'
))
logger.addHandler(handler)
# ======================================================

# ================= OpenTelemetry =================
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4317")
resource = Resource.create({"service.name": "order-processor"})
provider = TracerProvider(resource=resource)
trace.set_tracer_provider(provider)

exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT, insecure=True)
provider.add_span_processor(BatchSpanProcessor(exporter))
tracer = trace.get_tracer(__name__)
propagator = TraceContextTextMapPropagator()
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


PROCESSED_ORDERS = set()


def connect():
    while True:
        try:
            logger.info("Connecting to RabbitMQ...")
            return pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
        except pika.exceptions.AMQPConnectionError:
            logger.warning("RabbitMQ not ready, retrying in 5s...")
            time.sleep(5)


def validate_order(data):
    """Validate incoming order event payload."""
    order_id = data.get("orderId")
    product_id = data.get("productId")
    quantity = data.get("quantity")
    user_id = data.get("userId")
    
    if not order_id or not isinstance(order_id, str):
        return False, "orderId is required and must be a string"
    if not product_id or not isinstance(product_id, str):
        return False, "productId is required and must be a string"
    if not isinstance(quantity, int) or quantity <= 0:
        return False, "quantity must be a positive integer"
    if not user_id or not isinstance(user_id, str):
        return False, "userId is required and must be a string"
    return True, None


def process_order(ch, method, properties, body):
    # Extract trace context from message headers
    headers = properties.headers or {}
    ctx = extract(headers)
    
    with tracer.start_as_current_span("process-order", context=ctx) as span:
        correlation_id = headers.get("correlation_id", str(uuid.uuid4()))
        span.set_attribute("correlation_id", correlation_id)
        
        try:
            data = json.loads(body)
            order_id = data.get("orderId")
            product_id = data.get("productId")
            quantity = data.get("quantity")
            user_id = data.get("userId")

            span.set_attribute("order.id", order_id or "unknown")
            span.set_attribute("order.product_id", product_id or "unknown")
            span.set_attribute("order.quantity", quantity or 0)
            span.set_attribute("order.user_id", user_id or "unknown")

            logger.info(f"ORDER RECEIVED - orderId={order_id}, productId={product_id}, quantity={quantity}, userId={user_id}")

            # ---------- Validation ----------
            is_valid, error_reason = validate_order(data)
            if not is_valid:
                logger.warning(f"Validation failed for order {order_id}: {error_reason}")
                span.set_attribute("order.validation_error", error_reason)
                
                fail_event = {
                    "orderId": order_id or "unknown",
                    "status": "FAILED",
                    "reason": error_reason,
                    "failureTimestamp": time.time()
                }
                publish_event(ch, ORDER_STATUS_QUEUE, fail_event, correlation_id)
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                return

            # ---------- Idempotency ----------
            if order_id in PROCESSED_ORDERS:
                logger.info(f"Duplicate order ignored: {order_id}")
                span.set_attribute("order.duplicate", True)
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            PROCESSED_ORDERS.add(order_id)
            span.set_attribute("order.duplicate", False)

            # ---------- Inventory HTTP call with retry ----------
            with tracer.start_as_current_span("inventory-reservation") as inv_span:
                payload = {"productId": product_id, "quantity": quantity, "orderId": order_id}
                inv_span.set_attribute("inventory.product_id", product_id)
                inv_span.set_attribute("inventory.quantity", quantity)

                for attempt in range(MAX_RETRIES):
                    try:
                        # Inject trace context into HTTP headers
                        http_headers = {"Content-Type": "application/json"}
                        inject(http_headers)
                        http_headers["X-Correlation-ID"] = correlation_id
                        
                        res = requests.post(INVENTORY_URL, json=payload, headers=http_headers, timeout=3)
                        inv_span.set_attribute("http.status_code", res.status_code)

                        if res.status_code == 200 and res.json().get("success"):
                            event = {
                                "orderId": order_id,
                                "status": "FULFILLED",
                                "fulfillmentTimestamp": time.time()
                            }
                            publish_event(ch, ORDER_STATUS_QUEUE, event, correlation_id)
                            logger.info(f"Order fulfilled: {order_id}")
                            span.set_attribute("order.status", "FULFILLED")
                            ch.basic_ack(delivery_tag=method.delivery_tag)
                            return

                        else:
                            reason = res.json().get("reason", "Inventory rejected")
                            raise Exception(reason)

                    except Exception as e:
                        delay = BASE_DELAY * (2 ** attempt)
                        logger.warning(f"Retry {attempt + 1}/{MAX_RETRIES} after {delay}s - Error: {e}")
                        inv_span.set_attribute(f"retry.attempt_{attempt + 1}", str(e))
                        time.sleep(delay)

                # ---------- Retries exhausted → DLQ ----------
                logger.error(f"Inventory retries exhausted for order {order_id} → DLQ")
                inv_span.set_attribute("inventory.exhausted", True)

            fail_event = {
                "orderId": order_id,
                "status": "FAILED",
                "reason": "Inventory unavailable after retries",
                "failureTimestamp": time.time()
            }
            publish_event(ch, ORDER_STATUS_QUEUE, fail_event, correlation_id)
            span.set_attribute("order.status", "FAILED")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        except json.JSONDecodeError as e:
            logger.error(f"Invalid JSON in message: {e}")
            span.record_exception(e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        except Exception as e:
            logger.error(f"Fatal processing error: {e}")
            span.record_exception(e)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def publish_event(channel, queue, event, correlation_id):
    """Publish event with tracing context and correlation ID."""
    headers = {"correlation_id": correlation_id}
    inject(headers)
    
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(event),
        properties=pika.BasicProperties(
            headers=headers,
            delivery_mode=2  # Persistent
        )
    )
    logger.info(f"Published event to {queue}: {event.get('status', 'N/A')} for order {event.get('orderId')}")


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

    logger.info("Order Processor RUNNING with DLQ enabled...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
