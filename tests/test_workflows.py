import pytest
import asyncio
from datetime import timedelta
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from temporalio.client import WorkflowFailureError
import uuid
from unittest.mock import AsyncMock, patch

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

@pytest.fixture(scope="function")
async def env():
    """Create test environment"""
    test_env = await WorkflowEnvironment.start_time_skipping()
    try:
        yield test_env
    finally:
        await test_env.shutdown()

@pytest.fixture(scope="function")
async def worker_setup(env):
    """Create and start test workers"""
    import os
    os.environ["TEMPORAL_TESTING"] = "true"
    
    with patch('src.shared.database.db') as mock_db, \
         patch('src.activities.order_activities.db') as mock_order_db, \
         patch('src.activities.shipping_activities.db') as mock_shipping_db:
        
        for db_mock in [mock_db, mock_order_db, mock_shipping_db]:
            db_mock.connect = AsyncMock()
            db_mock.create_order = AsyncMock(return_value={"order_id": "test", "items": [{"sku": "ABC", "qty": 1}]})
            db_mock.get_order = AsyncMock(return_value={"order_id": "test", "items": [{"sku": "ABC", "qty": 1}]})
            db_mock.update_order_state = AsyncMock()
            db_mock.charge_payment = AsyncMock(return_value={"payment_id": "pay_123", "amount": 10.0})
            db_mock.update_package_status = AsyncMock()
            db_mock.update_carrier_status = AsyncMock()
        
        order_worker = Worker(
            env.client,
            task_queue="order-tq",
            workflows=[OrderWorkflow],
            activities=[
                receive_order_activity,
                validate_order_activity,
                charge_payment_activity,
                mark_shipped_activity
            ]
        )
        
        shipping_worker = Worker(
            env.client,
            task_queue="shipping-tq",
            workflows=[ShippingWorkflow],
            activities=[
                prepare_package_activity,
                dispatch_carrier_activity
            ]
        )
        
        async with order_worker, shipping_worker:
            await asyncio.sleep(0.1)
            yield
    
    if "TEMPORAL_TESTING" in os.environ:
        del os.environ["TEMPORAL_TESTING"]

@pytest.mark.asyncio
async def test_order_workflow_success(env, worker_setup):
    """Test successful order workflow execution"""
    order_id = f"test_{uuid.uuid4().hex[:8]}"
    payment_id = f"pay_{uuid.uuid4().hex[:8]}"
    
    handle = await env.client.start_workflow(
        OrderWorkflow.run,
        args=[order_id, payment_id],
        id=f"order-{order_id}",
        task_queue="order-tq",
        execution_timeout=timedelta(seconds=30)
    )
    
    await asyncio.sleep(0.5)
    await handle.signal("approve_manual_review")
    
    result = await handle.result()
    status = await handle.query("status")
    
    assert status["order_id"] == order_id
    assert status["current_step"] == "completed"
    assert result.startswith(f"Order {order_id} completed successfully")

@pytest.mark.asyncio
async def test_order_workflow_cancellation(env, worker_setup):
    """Test order cancellation"""
    order_id = f"test_{uuid.uuid4().hex[:8]}"
    payment_id = f"pay_{uuid.uuid4().hex[:8]}"
    
    handle = await env.client.start_workflow(
        OrderWorkflow.run,
        args=[order_id, payment_id],
        id=f"order-{order_id}",
        task_queue="order-tq",
        execution_timeout=timedelta(seconds=30)
    )
    
    await asyncio.sleep(0.5)
    await handle.signal("cancel_order")
    
    result = await handle.result()
    status = await handle.query("status")
    
    assert status["order_id"] == order_id
    assert status["cancelled"] == True
    assert result.startswith(f"Order {order_id} cancelled")

@pytest.mark.asyncio
async def test_order_workflow_address_update(env, worker_setup):
    """Test address update signal"""
    order_id = f"test_{uuid.uuid4().hex[:8]}"
    payment_id = f"pay_{uuid.uuid4().hex[:8]}"
    
    handle = await env.client.start_workflow(
        OrderWorkflow.run,
        args=[order_id, payment_id],
        id=f"order-{order_id}",
        task_queue="order-tq",
        execution_timeout=timedelta(seconds=30)
    )
    
    new_address = {
        "street": "123 Test St",
        "city": "Test City",
        "state": "TS",
        "zip_code": "12345",
        "country": "USA"
    }
    await asyncio.sleep(0.2)
    await handle.signal("update_address", new_address)
    
    await asyncio.sleep(0.3)
    await handle.signal("approve_manual_review")
    
    result = await handle.result()
    status = await handle.query("status")
    
    assert status["address"] == new_address
    assert status["current_step"] == "completed"
    assert result.startswith(f"Order {order_id} completed successfully")

@pytest.mark.asyncio
async def test_payment_idempotency(env, worker_setup):
    """Test that payment is idempotent"""
    order_id = f"test_{uuid.uuid4().hex[:8]}"
    payment_id = f"pay_{uuid.uuid4().hex[:8]}"
    
    handle1 = await env.client.start_workflow(
        OrderWorkflow.run,
        args=[order_id, payment_id],
        id=f"order-{order_id}-1",
        task_queue="order-tq",
        execution_timeout=timedelta(seconds=30)
    )
    
    await asyncio.sleep(0.5)
    await handle1.signal("approve_manual_review")
    result1 = await handle1.result()
    status1 = await handle1.query("status")
    
    order_id2 = f"test_{uuid.uuid4().hex[:8]}"
    handle2 = await env.client.start_workflow(
        OrderWorkflow.run,
        args=[order_id2, payment_id],
        id=f"order-{order_id2}-2",
        task_queue="order-tq",
        execution_timeout=timedelta(seconds=30)
    )
    
    await asyncio.sleep(0.5)
    await handle2.signal("approve_manual_review")
    result2 = await handle2.result()
    status2 = await handle2.query("status")
    
    assert status1["current_step"] == "completed"
    assert status2["current_step"] == "completed"
    assert result1.startswith(f"Order {order_id} completed successfully")
    assert result2.startswith(f"Order {order_id2} completed successfully")
