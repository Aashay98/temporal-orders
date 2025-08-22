import os, json, logging
from typing import Any, Dict, Optional
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy import text

log = logging.getLogger("db")

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://trellis:trellis@localhost:5432/trellis")
engine = create_async_engine(DATABASE_URL, pool_pre_ping=True)
Session = async_sessionmaker(engine, expire_on_commit=False)

# --------- Orders
async def upsert_order(order_id: str, state: str = "RECEIVED", address: Optional[Dict[str, Any]] = None):
    async with Session() as s:
        await s.execute(
            text("""
            INSERT INTO orders(id, state, address_json)
            VALUES (:id, :state, COALESCE(:addr::jsonb, '{}'::jsonb))
            ON CONFLICT (id) DO UPDATE
            SET state = EXCLUDED.state
            """),
            {"id": order_id, "state": state, "addr": json.dumps(address or {})},
        )
        await s.commit()

async def set_order_state(order_id: str, state: str):
    async with Session() as s:
        await s.execute(text("UPDATE orders SET state=:st WHERE id=:id"), {"st": state, "id": order_id})
        await s.commit()

async def update_address(order_id: str, address: Dict[str, Any]):
    async with Session() as s:
        await s.execute(text("UPDATE orders SET address_json=:a WHERE id=:id"),
                        {"a": json.dumps(address), "id": order_id})
        await s.commit()

async def get_order(order_id: str) -> Optional[Dict[str, Any]]:
    async with Session() as s:
        row = (await s.execute(text("SELECT id, state, address_json FROM orders WHERE id=:id"), {"id": order_id})).first()
        if not row: return None
        return {"order_id": row[0], "state": row[1], "address": row[2]}

# --------- Payments (idempotent by payment_id)
async def get_payment(payment_id: str) -> Optional[Dict[str, Any]]:
    async with Session() as s:
        row = (await s.execute(text("SELECT payment_id, order_id, status, amount FROM payments WHERE payment_id=:pid"),
                               {"pid": payment_id})).first()
        if not row: return None
        return {"payment_id": row[0], "order_id": row[1], "status": row[2], "amount": float(row[3])}

async def record_payment(payment_id: str, order_id: str, status: str, amount: float):
    async with Session() as s:
        await s.execute(
            text("""
            INSERT INTO payments(payment_id, order_id, status, amount)
            VALUES (:pid, :oid, :st, :amt)
            ON CONFLICT (payment_id) DO UPDATE SET status = EXCLUDED.status, amount = EXCLUDED.amount
            """),
            {"pid": payment_id, "oid": order_id, "st": status, "amt": amount},
        )
        await s.commit()

# --------- Events
async def log_event(order_id: str, typ: str, payload: Dict[str, Any]):
    async with Session() as s:
        await s.execute(text("INSERT INTO events(order_id, type, payload_json) VALUES (:oid, :t, :p::jsonb)"),
                        {"oid": order_id, "t": typ, "p": json.dumps(payload)})
        await s.commit()