from __future__ import annotations
from dataclasses import dataclass
from datetime import timedelta
from typing import Optional, Dict, Any
from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from . import activities

ORDERS_TQ = "orders-tq"
SHIPPING_TQ = "shipping-tq"


@dataclass
class OrderInput:
    order_id: str
    payment_id: str
    address: Dict[str, Any] | None = None
    manual_review_sla_seconds: int = 20

# ----------------- Shipping child workflow -----------------
@workflow.defn(name="ShippingWorkflow")
class ShippingWorkflow:
    def __init__(self) -> None:
        self._order: Optional[dict] = None
        self._parent_workflow_id: Optional[str] = None

    @workflow.run
    async def run(self, order: dict, parent_workflow_id: str) -> str:
        self._order = order
        self._parent_workflow_id = parent_workflow_id

        await workflow.execute_activity(
            activities.prepare_package,
            self._order,
            start_to_close_timeout=timedelta(seconds=20),
            retry_policy=workflow.RetryPolicy(
                maximum_attempts=3, initial_interval=timedelta(milliseconds=4000), backoff_coefficient=2.0
            ),
            task_queue=SHIPPING_TQ,
        )

        try:
            await workflow.execute_activity(
                activities.dispatch_carrier,
                self._order,
                start_to_close_timeout=timedelta(seconds=20),
                retry_policy=workflow.RetryPolicy(maximum_attempts=3, initial_interval=timedelta(milliseconds=4000)),
                task_queue=SHIPPING_TQ,
            )
        except Exception as e:
            # Notify parent via signal; then fail so parent can decide retry
            await workflow.signal_external_workflow(
                workflow_id=self._parent_workflow_id,
                signal_name="DispatchFailed",
                args=[str(e)],
            )
            raise

        await workflow.execute_activity(
            activities.mark_shipped,
            self._order,
            start_to_close_timeout=timedelta(seconds=20),
            retry_policy=workflow.RetryPolicy(maximum_attempts=3, initial_interval=timedelta(milliseconds=4000)),
            task_queue=SHIPPING_TQ,
        )
        return "OK"

  
# ----------------- Order parent workflow -----------------
@workflow.defn(name="OrderWorkflow")
class OrderWorkflow:
    def __init__(self) -> None:
        self._status = "INIT"
        self._order: Optional[dict] = None
        self._approved = False
        self._cancelled = False
        self._address: Dict[str, Any] | None = None
        self._recent_error: Optional[str] = None
        self._dispatch_fail_reason: Optional[str] = None

    # ---- Signals ----
    @workflow.signal
    def CancelOrder(self):
        self._cancelled = True
        self._status = "CANCELLED"

    @workflow.signal
    def UpdateAddress(self, address: Dict[str, Any]):
        self._address = address
        # Persist out-of-band via activity (workflows can't touch DB)
        workflow.start_activity(  # fire-and-forget
            activities.update_address,
            self._order["order_id"] if self._order else "",
            address,
            start_to_close_timeout=timedelta(seconds=20),
            task_queue=ORDERS_TQ,
        )

    @workflow.signal(name="ManualApprove")
    def ManualApprove(self):
        self._approved = True

    @workflow.signal(name="DispatchFailed")
    def DispatchFailed(self, reason: str):
        self._dispatch_fail_reason = reason

    # ---- Query ----
    @workflow.query
    def status(self) -> Dict[str, Any]:
        return {
            "status": self._status,
            "approved": self._approved,
            "cancelled": self._cancelled,
            "address": self._address,
            "recent_error": self._recent_error,
            "dispatch_fail_reason": self._dispatch_fail_reason,
        }

    # ---- Run ----
    @workflow.run
    async def run(self, inp: OrderInput) -> str:
        self._status = "RECEIVING"
        self._address = inp.address

        # ReceiveOrder
        try:
            self._order = await workflow.execute_activity(
                activities.receive_order,
                inp.order_id,
                start_to_close_timeout=timedelta(seconds=20),
                retry_policy=workflow.RetryPolicy(maximum_attempts=3, initial_interval=timedelta(milliseconds=3000)),
                task_queue=ORDERS_TQ,
            )
        except Exception as e:
            self._recent_error = f"receive_order: {e}"
            raise

        # ValidateOrder
        self._status = "VALIDATING"
        await workflow.execute_activity(
            activities.validate_order,
            self._order,
            start_to_close_timeout=timedelta(seconds=20),
            retry_policy=workflow.RetryPolicy(maximum_attempts=3, initial_interval=timedelta(milliseconds=3000)),
            task_queue=ORDERS_TQ,
        )

        # Manual review: wait for signal or SLA timer; cancel if SLA expires
        self._status = "AWAITING_MANUAL_REVIEW"
        sla_task = workflow.start_timer(timedelta(seconds=inp.manual_review_sla_seconds))
        await workflow.wait_condition(lambda: self._approved or self._cancelled or sla_task.finished)

        if self._cancelled or sla_task.finished and not self._approved:
            self._status = "CANCELLED"
            return "CANCELLED"

        # ChargePayment
        self._status = "CHARGING"
        try:
            await workflow.execute_activity(
                activities.charge_payment,
                self._order,
                inp.payment_id,
                start_to_close_timeout=timedelta(seconds=20),
                retry_policy=workflow.RetryPolicy(maximum_attempts=3, initial_interval=timedelta(milliseconds=3000)),
                task_queue=ORDERS_TQ,
            )
        except Exception as e:
            self._recent_error = f"charge_payment: {e}"
            raise

        self._status = "DONE"
        return "DONE"