import asyncio
import sys
import os
from temporalio import workflow
from temporalio.client import Client
from temporalio.worker import Worker
import structlog
import traceback

# Set environment variable for Docker
os.environ['DOCKER_ENV'] = '1'

from src.shared.database import db
from src.workflows.order_workflow import OrderWorkflow
from src.workflows.shipping_workflow import ShippingWorkflow
from src.activities.order_activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity,
    mark_shipped_activity
)
from src.activities.shipping_activities import (
    prepare_package_activity,
    dispatch_carrier_activity
)

# structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.dev.ConsoleRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()

async def wait_for_temporal():
    """Wait for Temporal to be ready with namespace"""
    # Using Docker service name
    temporal_host = "temporal:7233"
    max_attempts = 60  # Increased wait time for auto-setup
    
    for attempt in range(max_attempts):
        try:
            client = await Client.connect(temporal_host, namespace="default")
            # Test if we can query the default namespace
            try:
                workflows = []
                async for workflow in client.list_workflows():
                    workflows.append(workflow)
                    break
                logger.info("Temporal is ready with default namespace!")
                return client
            except Exception as namespace_error:
                logger.info(f"Attempt {attempt + 1}/{max_attempts}: Namespace not ready ({namespace_error})")
                if attempt < max_attempts - 1:
                    await asyncio.sleep(5)  # Wait longer between attempts
                    continue
                raise namespace_error
        except Exception as e:
            logger.info(f"Attempt {attempt + 1}/{max_attempts}: Temporal not ready ({e})")
            await asyncio.sleep(5)
    
    raise Exception("Temporal failed to become ready with default namespace")

async def main():
    try:
        logger.info("Starting worker...")
        
        # Connect to database first
        logger.info("Connecting to database...")
        await db.connect()
        logger.info("Database connected successfully")
        
        # Wait for and connect to Temporal
        logger.info("Waiting for Temporal...")
        client = await wait_for_temporal()
        logger.info("Temporal connected successfully")
        
        # Main worker for order workflows
        order_worker = Worker(
            client,
            task_queue="order-tq",
            workflows=[OrderWorkflow],
            activities=[receive_order_activity, validate_order_activity, charge_payment_activity, mark_shipped_activity],
        )
        
        # Separate worker for shipping workflows on dedicated task queue
        shipping_worker = Worker(
            client,
            task_queue="shipping-tq",
            workflows=[ShippingWorkflow],
            activities=[prepare_package_activity, dispatch_carrier_activity],
        )
        
        logger.info("Starting all workers...")
        # Run both workers concurrently
        await asyncio.gather(
            order_worker.run(),
            shipping_worker.run(),
        )
        
    except KeyboardInterrupt:
        logger.info("Shutting down workers...")
    except Exception as e:
        logger.error(f"Worker error: {e}")
        logger.error(traceback.format_exc())
        raise
    finally:
        logger.info("Disconnecting from database...")
        await db.disconnect()

if __name__ == "__main__":
    asyncio.run(main())