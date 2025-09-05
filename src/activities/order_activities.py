import asyncio
import random
import os
from typing import Dict, Any
from temporalio import activity
import structlog
from src.shared.database import db

logger = structlog.get_logger()

async def flaky_call() -> None:
    """Simulates unreliable external service calls for testing resilience"""
    rand_num = random.random()
    if rand_num < 0.33:
        raise RuntimeError("Forced failure for testing")
    
    if rand_num < 0.67:
        await asyncio.sleep(300)

async def order_received(order_id: str) -> Dict[str, Any]:
    if os.getenv("TEMPORAL_TESTING") != "true":
        await flaky_call()
    
    items = [{"sku": "ABC", "qty": 1}]
    order = await db.create_order(order_id, items)
    logger.info(f"Order {order_id} received and stored")
    return {"order_id": order_id, "items": items}

async def order_validated(order: Dict[str, Any]) -> bool:
    if os.getenv("TEMPORAL_TESTING") != "true":
        await flaky_call()
        
    order_id = order.get("order_id")
    if not isinstance(order_id, str) or not order_id:
        raise ValueError("Invalid or missing order_id for validation")
        
    db_order = await db.get_order(order_id)
    if not db_order or not db_order.get("items"):
        raise ValueError("No items to validate")
    
    await db.update_order_state(order_id, "validated")
    logger.info(f"Order {order_id} validated")
    return True

async def payment_charged(order: Dict[str, Any], payment_id: str) -> Dict[str, Any]:
    """Process payment with idempotency protection"""
    if os.getenv("TEMPORAL_TESTING") != "true":
        await flaky_call()
    
    order_id = order.get("order_id")
    if not isinstance(order_id, str) or not order_id:
        raise ValueError("Invalid or missing order_id for payment charging")
        
    amount = sum(i.get("qty", 1) * 10.0 for i in order.get("items", []))
    
    payment = await db.charge_payment(order_id, payment_id, amount)
    await db.update_order_state(order_id, "payment_charged")
    
    logger.info(f"Payment {payment_id} charged for order {order_id}: ${amount}")
    return {"status": "charged", "amount": amount, "payment_id": payment_id}

async def order_shipped(order: Dict[str, Any]) -> str:
    if os.getenv("TEMPORAL_TESTING") != "true":
        await flaky_call()
        
    order_id = order.get("order_id")
    if not isinstance(order_id, str) or not order_id:
        raise ValueError("Invalid or missing order_id for shipping")
        
    await db.update_order_state(order_id, "shipped")
    logger.info(f"Order {order_id} marked as shipped")
    return "Shipped"

@activity.defn(name="receive_order")
async def receive_order_activity(order_id: str) -> Dict[str, Any]:
    """Create new order record"""
    activity.logger.info(f"Receiving order {order_id}")
    return await order_received(order_id)

@activity.defn(name="validate_order")
async def validate_order_activity(order: Dict[str, Any]) -> bool:
    """Validate order contents and business rules"""
    activity.logger.info(f"Validating order {order.get('order_id')}")
    return await order_validated(order)

@activity.defn(name="charge_payment")
async def charge_payment_activity(order: Dict[str, Any], payment_id: str) -> Dict[str, Any]:
    """Process payment with idempotency"""
    activity.logger.info(f"Charging payment {payment_id} for order {order.get('order_id')}")
    return await payment_charged(order, payment_id)

@activity.defn(name="mark_shipped")
async def mark_shipped_activity(order: Dict[str, Any]) -> str:
    """Update order status to shipped"""
    activity.logger.info(f"Marking order {order.get('order_id')} as shipped")
    return await order_shipped(order)