import os, asyncio, logging
from contextlib import asynccontextmanager
from datetime import timedelta
from fastapi import FastAPI, HTTPException
from temporalio.client import Client
from temporalio.worker import Worker
from temporalio.exceptions import RetryState
from .logging_conf import configure as configure_logging
from .schemas import StartOrderRequest, StatusResponse
from .workflows import OrderWorkflow, ShippingWorkflow, OrderInput, ORDERS_TQ, SHIPPING_TQ
from . import activities
from typing import Optional


configure_logging()
log = logging.getLogger("app")

DEFAULT_TEMPORAL = "temporal:7233"
ENV_TARGET = (os.getenv("TEMPORAL_TARGET_HOST") or os.getenv("TEMPORAL_TARGET") or "").strip()
TEMPORAL_TARGET = ENV_TARGET if ENV_TARGET else DEFAULT_TEMPORAL

async def connect_temporal_with_retries():
    """Try a few sensible addresses with brief retries so startup is robust."""
    candidates = [TEMPORAL_TARGET, "temporal:7233", "localhost:7233", "127.0.0.1:7233"]
    # Keep order but unique
    seen, targets = set(), []
    for t in candidates:
        if t and t not in seen:
            targets.append(t); seen.add(t)

    last_err = None
    for attempt in range(1, 31):  # ~30s total
        for target in targets:
            try:
                log.info("Connecting to Temporal", extra={"target": target, "attempt": attempt})
                client = await Client.connect(target)
                log.info("Connected to Temporal", extra={"target": target})
                return client
            except Exception as e:
                last_err = e
        await asyncio.sleep(1)
    raise RuntimeError(f"Failed to connect to Temporal after retries: {last_err}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- startup ---
    client = await connect_temporal_with_retries()
    app.state.client = client

    async def run_workers():
        async with Worker(
            client,
            task_queue=ORDERS_TQ,
            workflows=[OrderWorkflow],
            activities=[
                activities.receive_order,
                activities.validate_order,
                activities.charge_payment,
                activities.update_address,
            ],
            max_concurrent_activities=50,
        ) as w1, Worker(
            app.state.client,
            task_queue=SHIPPING_TQ,
            workflows=[ShippingWorkflow],
            activities=[activities.prepare_package, activities.dispatch_carrier, activities.mark_shipped],
            max_concurrent_activities=50,
        ) as w2:
            log.info("Workers started", extra={"orders_tq": ORDERS_TQ, "shipping_tq": SHIPPING_TQ})
            await asyncio.gather(w1.run(), w2.run())

    app.state.worker_task = asyncio.create_task(run_workers())
    try:
        yield
    finally:
        # --- shutdown ---
        app.state.worker_task.cancel()
        try:
            await app.state.worker_task
        except asyncio.CancelledError:
            pass
app = FastAPI(title="Temporal Orders API", lifespan=lifespan)

# --------- Endpoints ---------

@app.post("/orders/{order_id}/start")
async def start_order(order_id: str, body: StartOrderRequest):
    client: Client = app.state.client
    handle = await client.start_workflow(
        OrderWorkflow.run,
        OrderInput(
            order_id=order_id,
            payment_id=body.payment_id,
            address=body.address,
            manual_review_sla_seconds=body.manual_review_sla_seconds,  # <-- pass through
        ),
        id=f"order-{order_id}",
        task_queue=ORDERS_TQ,
        execution_timeout=timedelta(seconds=15),
    )
    # Fetch authoritative run_id
    run_id: Optional[str] = getattr(handle, "run_id", None)
    try:
        desc = await handle.describe()
        run_id = (
            getattr(getattr(desc, "execution", None), "run_id", None)
            or getattr(getattr(desc, "workflow_execution", None), "run_id", None)
            or run_id
        )
    except Exception:
        pass
    log.info("Started workflow", extra={"workflow_id": handle.id, "run_id": run_id})
    return {"workflow_id": handle.id, "run_id": run_id}

@app.post("/orders/{order_id}/signals/cancel")
async def signal_cancel(order_id: str):
    client: Client = app.state.client
    wid = f"order-{order_id}"
    try:
        handle = client.get_workflow_handle(wid)
        await handle.signal(OrderWorkflow.CancelOrder)
        return {"ok": True}
    except Exception as e:
        raise HTTPException(404, f"Workflow {wid} not found: {e}")

@app.post("/orders/{order_id}/signals/approve")
async def signal_approve(order_id: str):
    client: Client = app.state.client
    handle = client.get_workflow_handle(f"order-{order_id}")
    await handle.signal(OrderWorkflow.ManualApprove)
    return {"ok": True}

@app.post("/orders/{order_id}/signals/address")
async def signal_address(order_id: str, addr: dict):
    client: Client = app.state.client
    handle = client.get_workflow_handle(f"order-{order_id}")
    await handle.signal(OrderWorkflow.UpdateAddress, addr)
    return {"ok": True}

@app.get("/orders/{order_id}/status", response_model=StatusResponse)
async def get_status(order_id: str, run_id: Optional[str] = None):
    client: Client = app.state.client
    handle = client.get_workflow_handle(f"order-{order_id}", run_id=run_id)
    try:
        return await handle.query(OrderWorkflow.status)
    except RetryState:
        # Common when the execution is already closed; show DB snapshot
        row = await db.get_order(order_id)
        if row:
            return StatusResponse(
                status=row["state"],
                approved=False,
                cancelled=(row["state"] == "CANCELLED"),
                address=row.get("address"),
                recent_error="(from DB; workflow closed)",
                dispatch_fail_reason=None,
            )
        raise HTTPException(404, f"Workflow {order_id} is closed and no DB record found")
    except Exception as e:
        raise HTTPException(404, f"Workflow not found: {e}")