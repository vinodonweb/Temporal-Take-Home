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

async def package_prepared(order: Dict[str, Any]) -> str:
    if os.getenv("TEMPORAL_TESTING") != "true":
        await flaky_call()
        
    order_id = order.get("order_id")
    if not isinstance(order_id, str) or not order_id:
        raise ValueError("Invalid or missing order_id for package preparation")
        
    await db.update_package_status(order_id, "prepared")
    logger.info(f"Package prepared for order {order_id}")
    return "Package ready"

async def carrier_dispatched(order: Dict[str, Any]) -> str:
    if os.getenv("TEMPORAL_TESTING") != "true":
        await flaky_call()
        
    order_id = order.get("order_id")
    if not isinstance(order_id, str) or not order_id:
        raise ValueError("Invalid or missing order_id for carrier dispatch")
        
    await db.update_carrier_status(order_id, "dispatched")
    logger.info(f"Carrier dispatched for order {order_id}")
    return "Dispatched"

@activity.defn(name="prepare_package")
async def prepare_package_activity(order: Dict[str, Any]) -> str:
    """Prepare package for shipping"""
    activity.logger.info(f"Preparing package for order {order.get('order_id')}")
    return await package_prepared(order)

@activity.defn(name="dispatch_carrier")
async def dispatch_carrier_activity(order: Dict[str, Any]) -> str:
    """Dispatch carrier for delivery"""
    activity.logger.info(f"Dispatching carrier for order {order.get('order_id')}")
    return await carrier_dispatched(order)