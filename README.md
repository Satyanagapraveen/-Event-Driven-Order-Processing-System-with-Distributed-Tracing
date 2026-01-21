# Order Processing System

An event-driven microservices system for processing order fulfillment requests with distributed tracing.

## Architecture

```
┌─────────────────┐      ┌─────────────────┐      ┌─────────────────┐
│  Order Placed   │      │ Order Processor │      │ Mock Inventory  │
│    (Queue)      │─────▶│    Service      │─────▶│    Service      │
└─────────────────┘      └────────┬────────┘      └─────────────────┘
                                  │
                                  ▼
                         ┌─────────────────┐
                         │  Order Status   │
                         │    (Queue)      │
                         └─────────────────┘
```

## Services

| Service           | Description                                        | Port                    |
| ----------------- | -------------------------------------------------- | ----------------------- |
| order-processor   | Consumes order events, validates, checks inventory | -                       |
| mock-inventory    | HTTP API for inventory reservation                 | 8000                    |
| payment-processor | Processes payment events                           | -                       |
| RabbitMQ          | Message broker                                     | 5672 (AMQP), 15672 (UI) |
| Jaeger            | Distributed tracing                                | 16686 (UI), 4317 (OTLP) |

## Quick Start

### Prerequisites

- Docker & Docker Compose

### Setup

1. Clone the repository
2. Copy environment file:

   ```bash
   cp .env.example .env
   ```

3. Start all services:

   ```bash
   docker compose up --build
   ```

4. Wait for all services to be healthy (30-60 seconds)

## Testing

### Send a Test Order

Using RabbitMQ Management UI (http://localhost:15672):

- Username: `guest` / Password: `guest`
- Go to Queues → `order-placed` → Publish message

Sample message:

```json
{
  "orderId": "order-001",
  "productId": "product-1",
  "quantity": 2,
  "userId": "user-123"
}
```

### Run Unit Tests

```bash
docker compose exec order-processor pytest tests/unit/ -v
```

### Run Integration Tests

```bash
docker compose exec order-processor pytest tests/integration/ -v
```

## Viewing Traces

1. Open Jaeger UI: http://localhost:16686
2. Select service: `order-processor` or `mock-inventory-service`
3. Click "Find Traces"
4. Click on a trace to see the full flow

### Expected Trace Flow

```
order-processor: process-order
  └── order-processor: inventory-reservation
        └── mock-inventory-service: POST /inventory/reserve
              └── mock-inventory-service: reserve-inventory
```

## Event Schemas

### Order Placed Event

```json
{
  "orderId": "string (required)",
  "productId": "string (required)",
  "quantity": "integer > 0 (required)",
  "userId": "string (required)"
}
```

### Order Fulfilled Event

```json
{
  "orderId": "string",
  "status": "FULFILLED",
  "fulfillmentTimestamp": "float (epoch)"
}
```

### Order Failed Event

```json
{
  "orderId": "string",
  "status": "FAILED",
  "reason": "string",
  "failureTimestamp": "float (epoch)"
}
```

## Features

- ✅ Event-driven architecture with RabbitMQ
- ✅ Idempotent order processing
- ✅ Retry with exponential backoff
- ✅ Dead Letter Queue for failed messages
- ✅ Distributed tracing with OpenTelemetry + Jaeger
- ✅ Trace context propagation across services
- ✅ Correlation IDs for request tracking
- ✅ Structured JSON logging with trace IDs
- ✅ Input validation
- ✅ Health checks

## Environment Variables

| Variable        | Description           | Default                                      |
| --------------- | --------------------- | -------------------------------------------- |
| RABBITMQ_HOST   | RabbitMQ hostname     | rabbitmq                                     |
| INVENTORY_URL   | Inventory service URL | http://mock-inventory:8000/inventory/reserve |
| JAEGER_ENDPOINT | Jaeger OTLP endpoint  | http://jaeger:4317                           |

## Stopping Services

```bash
docker compose down
```

To remove volumes:

```bash
docker compose down -v
```
