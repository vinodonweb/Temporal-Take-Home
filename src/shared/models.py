from typing import Dict, Any, Optional, List
from pydantic import BaseModel
from datetime import datetime

class OrderItem(BaseModel):
    sku: str
    qty: int

class OrderData(BaseModel):
    order_id: str
    items: List[OrderItem]
    address: Optional[Dict[str, str]] = None

class PaymentData(BaseModel):
    payment_id: str
    order_id: str
    amount: float
    status: str = "pending"

class OrderStatus(BaseModel):
    order_id: str
    state: str
    current_step: str
    retry_count: int = 0
    recent_errors: List[str] = []
    payment_status: Optional[str] = None
    shipping_status: Optional[str] = None

class ShippingAddress(BaseModel):
    street: str
    city: str
    state: str
    zip_code: str
    country: str = "USA"