import asyncio
import uuid
from typing import Dict, Any, Optional
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from temporalio.client import Client
from temporalio.service import RPCError
import structlog
from src.shared.database import db
from src.workflows.order_workflow import OrderWorkflow
from src.shared.models import ShippingAddress, OrderStatus

# Configure logging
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

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    logger.info("Starting up API...")
    try:
        await db.connect()
        logger.info("Database connected")
        
        app.state.temporal_client = await Client.connect("temporal:7233")
        logger.info("Temporal client connected")
    except Exception as e:
        logger.error(f"Startup failed: {e}")
        raise
    
    yield
    
    # Shutdown
    logger.info("Shutting down API...")
    try:
        await db.disconnect()
        logger.info("Database disconnected")
    except Exception as e:
        logger.error(f"Shutdown error: {e}")

# FastAPI app with lifespan
app = FastAPI(
    title="Temporal Order Lifecycle API",
    description="A production-ready order processing system",
    version="1.0.0",
    lifespan=lifespan
)

class OrderStartRequest(BaseModel):
    payment_id: Optional[str] = None

class AddressUpdateRequest(BaseModel):
    street: str
    city: str
    state: str
    zip_code: str
    country: str = "USA"

@app.get("/")
async def root():
    return {"message": "Order Lifecycle API", "status": "running"}

@app.post("/orders/{order_id}/start")
async def start_order(order_id: str, request: OrderStartRequest):
    """Start a new order workflow"""
    try:
        payment_id = request.payment_id or f"pay_{uuid.uuid4().hex[:8]}"
        
        # Start the workflow
        handle = await app.state.temporal_client.start_workflow(
            OrderWorkflow.run,
            args=[order_id, payment_id],
            id=f"order-{order_id}",
            task_queue="order-tq"
        )
        
        logger.info(f"Started workflow for order {order_id} with payment {payment_id}")
        
        return {
            "order_id": order_id,
            "payment_id": payment_id,
            "workflow_id": handle.id,
            "status": "started"
        }
    except Exception as e:
        logger.error(f"Failed to start workflow: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/orders/{order_id}/signals/cancel")
async def cancel_order(order_id: str):
    """Send cancel signal to order workflow"""
    try:
        handle = app.state.temporal_client.get_workflow_handle(f"order-{order_id}")
        await handle.signal("cancel_order")
        logger.info(f"Sent cancel signal to order {order_id}")
        return {"order_id": order_id, "signal": "cancel_order", "status": "sent"}
    except Exception as e:
        logger.error(f"Failed to send cancel signal: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/orders/{order_id}/signals/update-address")
async def update_address(order_id: str, address: AddressUpdateRequest):
    """Send update address signal to order workflow"""
    try:
        handle = app.state.temporal_client.get_workflow_handle(f"order-{order_id}")
        await handle.signal("update_address", address.dict())
        logger.info(f"Sent update address signal to order {order_id}")
        return {"order_id": order_id, "signal": "update_address", "status": "sent"}
    except Exception as e:
        logger.error(f"Failed to send update address signal: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/orders/{order_id}/signals/approve-review")
async def approve_manual_review(order_id: str):
    """Approve manual review for an order"""
    try:
        handle = app.state.temporal_client.get_workflow_handle(f"order-{order_id}")
        await handle.signal("approve_manual_review")
        logger.info(f"Sent manual review approval for order {order_id}")
        return {"order_id": order_id, "signal": "approve_manual_review", "status": "sent"}
    except Exception as e:
        logger.error(f"Failed to send approval signal: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/orders/{order_id}/status")
async def get_order_status(order_id: str):
    """Query workflow status and database state"""
    try:
        # Get workflow status
        workflow_status = {}
        try:
            handle = app.state.temporal_client.get_workflow_handle(f"order-{order_id}")
            workflow_status = await handle.query("status")
        except RPCError as e:
            logger.warning(f"Could not query workflow: {e}")
            workflow_status = {"error": "Workflow not found or not running"}
        
        # Get database status
        db_status = await db.get_order_status(order_id)
        
        return {
            "order_id": order_id,
            "workflow": workflow_status,
            "database": db_status
        }
    except Exception as e:
        logger.error(f"Failed to get order status: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/orders/{order_id}/events")
async def get_order_events(order_id: str):
    """Get order events from database"""
    try:
        events = await db.fetch(
            "SELECT type, payload_json, ts FROM events WHERE order_id = $1 ORDER BY ts DESC",
            order_id
        )
        
        return {
            "order_id": order_id,
            "events": [
                {
                    "type": e["type"],
                    "payload": e["payload_json"],
                    "timestamp": str(e["ts"])
                }
                for e in events
            ]
        }
    except Exception as e:
        logger.error(f"Failed to get order events: {e}")
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)