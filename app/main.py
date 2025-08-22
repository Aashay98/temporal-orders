import os, asyncio, logging
from contextlib import asynccontextmanager
from datetime import timedelta
from fastapi import FastAPI, HTTPException
from temporalio.client import Client
from temporalio.worker import Worker
from .logging_conf import configure as configure_logging
from .schemas import StartOrderRequest, StatusResponse
from .workflows import OrderWorkflow, OrderInput, ORDERS_TQ
from . import activities

configure_logging()
log = logging.getLogger("app")

TEMPORAL_TARGET = os.getenv("TEMPORAL_TARGET_HOST", "localhost:7233")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- startup ---
    client = await Client.connect(TEMPORAL_TARGET)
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
        ) as w1:
            await asyncio.gather(w1.run())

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
        OrderInput(order_id=order_id, payment_id=body.payment_id, address=body.address),
        id=f"order-{order_id}",
        task_queue=ORDERS_TQ,
        execution_timeout=timedelta(seconds=15),  # hard cap per requirement
    )
    return {"workflow_id": handle.id, "run_id": handle.run_id}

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
async def get_status(order_id: str):
    client: Client = app.state.client
    handle = client.get_workflow_handle(f"order-{order_id}")
    try:
        st = await handle.query(OrderWorkflow.status)
        return st
    except Exception as e:
        raise HTTPException(404, f"Workflow not found: {e}")