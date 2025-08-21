# Temporal Order Lifecycle (Python)

Parent `OrderWorkflow` → child `ShippingWorkflow` with signals, timers, retries, idempotent payment, and Postgres persistence. Ships with a FastAPI control plane and local tests.

## Quickstart

```bash
git clone <your-repo> && cd temporal-orders
docker compose up --build
# UI: FastAPI on http://localhost:8000, Temporal server on :7233
