import os
import logging
from fastapi import FastAPI, Request
from pydantic import BaseModel, validator
import uvicorn

from opentelemetry import trace
from opentelemetry.propagate import extract
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

# ================= Structured Logging =================
class TraceLogFormatter(logging.Formatter):
    def format(self, record):
        span = trace.get_current_span()
        ctx = span.get_span_context()
        record.trace_id = format(ctx.trace_id, '032x') if ctx.trace_id else "N/A"
        record.span_id = format(ctx.span_id, '016x') if ctx.span_id else "N/A"
        return super().format(record)

logger = logging.getLogger("mock-inventory")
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
resource = Resource.create({"service.name": "mock-inventory-service"})
provider = TracerProvider(resource=resource)
trace.set_tracer_provider(provider)

exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT, insecure=True)
provider.add_span_processor(BatchSpanProcessor(exporter))
tracer = trace.get_tracer(__name__)
# =================================================

app = FastAPI()

# Instrument FastAPI for automatic trace propagation
FastAPIInstrumentor.instrument_app(app)

# In-memory inventory state
inventory = {
    "product-1": 10,
    "product-2": 20,
    "product-3": 15
}

# Idempotency store for order reservations
processed_reservations = set()


class InventoryRequest(BaseModel):
    productId: str
    quantity: int
    orderId: str = None  # Optional for idempotency

    @validator('quantity')
    def quantity_must_be_positive(cls, v):
        if v <= 0:
            raise ValueError('quantity must be a positive integer')
        return v


@app.get("/health")
def health():
    return {"status": "UP"}


@app.post("/inventory/reserve")
def reserve_inventory(req: InventoryRequest, request: Request):
    with tracer.start_as_current_span("reserve-inventory") as span:
        correlation_id = request.headers.get("x-correlation-id", "N/A")
        span.set_attribute("correlation_id", correlation_id)
        span.set_attribute("product_id", req.productId)
        span.set_attribute("quantity", req.quantity)
        span.set_attribute("order_id", req.orderId or "N/A")
        
        logger.info(f"Reservation request - productId={req.productId}, quantity={req.quantity}, orderId={req.orderId}")

        # Idempotency check if orderId is provided
        if req.orderId:
            reservation_key = f"{req.orderId}:{req.productId}"
            if reservation_key in processed_reservations:
                logger.info(f"Duplicate reservation ignored for orderId={req.orderId}")
                span.set_attribute("duplicate", True)
                return {
                    "success": True,
                    "remainingQuantity": inventory.get(req.productId, 0),
                    "message": "Already processed (idempotent)"
                }
            
        available = inventory.get(req.productId, 0)
        span.set_attribute("available_quantity", available)

        if req.quantity <= available:
            inventory[req.productId] -= req.quantity
            
            # Mark as processed for idempotency
            if req.orderId:
                processed_reservations.add(f"{req.orderId}:{req.productId}")
            
            logger.info(f"Reservation SUCCESS - productId={req.productId}, remaining={inventory[req.productId]}")
            span.set_attribute("reservation.success", True)
            span.set_attribute("remaining_quantity", inventory[req.productId])
            
            return {
                "success": True,
                "remainingQuantity": inventory[req.productId]
            }

        logger.warning(f"Reservation FAILED - productId={req.productId}, requested={req.quantity}, available={available}")
        span.set_attribute("reservation.success", False)
        span.set_attribute("reason", "Insufficient stock")
        
        return {
            "success": False,
            "remainingQuantity": available,
            "reason": "Insufficient stock"
        }


@app.post("/inventory/release")
def release_inventory(req: InventoryRequest, request: Request):
    """Release previously reserved inventory (for saga compensation)."""
    with tracer.start_as_current_span("release-inventory") as span:
        correlation_id = request.headers.get("x-correlation-id", "N/A")
        span.set_attribute("correlation_id", correlation_id)
        span.set_attribute("product_id", req.productId)
        span.set_attribute("quantity", req.quantity)
        
        if req.productId in inventory:
            inventory[req.productId] += req.quantity
            
            # Remove from processed if orderId provided
            if req.orderId:
                reservation_key = f"{req.orderId}:{req.productId}"
                processed_reservations.discard(reservation_key)
            
            logger.info(f"Inventory released - productId={req.productId}, quantity={req.quantity}")
            span.set_attribute("release.success", True)
            return {"success": True, "remainingQuantity": inventory[req.productId]}
        
        return {"success": False, "reason": "Product not found"}


@app.get("/inventory/{product_id}")
def get_inventory(product_id: str):
    """Get current inventory level for a product."""
    with tracer.start_as_current_span("get-inventory") as span:
        span.set_attribute("product_id", product_id)
        quantity = inventory.get(product_id, 0)
        return {"productId": product_id, "quantity": quantity}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
