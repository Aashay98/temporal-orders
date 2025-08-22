import logging
from datetime import timedelta
from temporalio import activity
from . import domain_functions as fn

log = logging.getLogger("activities")

# All activities use tight timeouts to expose flaky_call() timeouts; also retries are enabled.
DEFAULT_TIMEOUT = timedelta(seconds=2)

@activity.defn(name="ReceiveOrder")
async def receive_order(order_id: str) -> dict:
    activity.logger.info("receive_order", extra={"order_id": order_id})
    return await fn.order_received(order_id)

@activity.defn(name="ValidateOrder")
async def validate_order(order: dict) -> bool:
    return await fn.order_validated(order)

@activity.defn(name="ChargePayment")
async def charge_payment(order: dict, payment_id: str) -> dict:
    return await fn.payment_charged(order, payment_id)

@activity.defn(name="PreparePackage")
async def prepare_package(order: dict) -> str:
    return await fn.package_prepared(order)

@activity.defn(name="DispatchCarrier")
async def dispatch_carrier(order: dict) -> str:
    return await fn.carrier_dispatched(order)

@activity.defn(name="MarkShipped")
async def mark_shipped(order: dict) -> str:
    return await fn.order_shipped(order)

@activity.defn(name="UpdateAddress")
async def update_address(order_id: str, address: dict) -> None:
    await fn.update_address(order_id, address)