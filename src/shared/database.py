import asyncio
import asyncpg
import json
import os
from typing import Dict, Any, Optional
from datetime import datetime
import structlog

logger = structlog.get_logger()

class Database:
    def __init__(self, dsn: Optional[str] = None):
        # Using docker service name when running in container
        if dsn is None:
            if os.getenv('DOCKER_ENV') == '1' or os.path.exists('/.dockerenv'):
                # Running in Docker - use service name
                dsn = "postgresql://orderapp:orderapp@app-db:5432/orders_db"
            else:
                # Running locally - use localhost
                dsn = "postgresql://orderapp:orderapp@localhost:5433/orders_db"
        
        self.dsn = dsn
        self._pool: Optional[asyncpg.Pool] = None

    async def connect(self):
        """Initialize connection pool with retry logic"""
        if not self._pool:
            max_attempts = 10
            for attempt in range(max_attempts):
                try:
                    self._pool = await asyncpg.create_pool(
                        self.dsn, 
                        min_size=5, 
                        max_size=20,
                        command_timeout=60
                    )
                    logger.info("Database pool created successfully")
                    return
                except Exception as e:
                    logger.warning(f"Database connection attempt {attempt + 1}/{max_attempts} failed: {e}")
                    if attempt < max_attempts - 1:
                        await asyncio.sleep(2)
                    else:
                        raise Exception(f"Failed to connect to database after {max_attempts} attempts")

    async def disconnect(self):
        """Close connection pool"""
        if self._pool:
            await self._pool.close()
            self._pool = None

    async def execute(self, query: str, *args):
        """Execute a query"""
        if not self._pool:
            raise RuntimeError("Database pool not initialized")
        async with self._pool.acquire() as conn:
                return await conn.execute(query, *args)

    async def fetchone(self, query: str, *args):
        """Fetch a single row"""
        if not self._pool:
            raise RuntimeError("Database pool not initialized")
        async with self._pool.acquire() as conn:
            return await conn.fetchrow(query, *args)

    async def fetch(self, query: str, *args):
        """Fetch multiple rows"""
        if not self._pool:
            raise RuntimeError("Database pool not initialized")
        async with self._pool.acquire() as conn:
            return await conn.fetch(query, *args)

    # Order operations
    async def create_order(self, order_id: str, items: list) -> Optional[Dict[str, Any]]:
        """Insert a new order record"""
        query = """
            INSERT INTO orders (id, state, items_json, created_at, updated_at)
            VALUES ($1, $2, $3, NOW(), NOW())
            ON CONFLICT (id) DO NOTHING
            RETURNING *
        """
        items_json = json.dumps(items)
        result = await self.fetchone(query, order_id, 'received', items_json)
        
        if result:
            await self.log_event(order_id, 'order_created', {'items': items})
            return dict(result)
        else:
            # Order already exists
            existing = await self.fetchone("SELECT * FROM orders WHERE id = $1", order_id)
            return dict(existing) if existing else None

    async def update_order_state(self, order_id: str, state: str):
        """Update order state"""
        query = """
            UPDATE orders SET state = $1, updated_at = NOW()
            WHERE id = $2
        """
        await self.execute(query, state, order_id)
        await self.log_event(order_id, 'state_changed', {'new_state': state})

    async def update_order_address(self, order_id: str, address: Dict[str, Any]):
        """Update order shipping address"""
        query = """
            UPDATE orders SET address_json = $1, updated_at = NOW()
            WHERE id = $2
        """
        address_json = json.dumps(address)
        await self.execute(query, address_json, order_id)
        await self.log_event(order_id, 'address_updated', address)

    async def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        """Get order by ID"""
        result = await self.fetchone("SELECT * FROM orders WHERE id = $1", order_id)
        if result:
            order_dict = dict(result)
            if order_dict.get('items_json'):
                order_dict['items'] = json.loads(order_dict['items_json'])
            if order_dict.get('address_json'):
                order_dict['address'] = json.loads(order_dict['address_json'])
            return order_dict
        return None

    # Payment operations with idempotency
    async def charge_payment(self, order_id: str, payment_id: str, amount: float) -> Dict[str, Any]:
        """Process payment with idempotency using payment_id"""
        # Check if payment already exists
        existing = await self.fetchone(
            "SELECT * FROM payments WHERE payment_id = $1", 
            payment_id
        )
        
        if existing:
            # Payment already processed, return existing record (idempotent)
            logger.info(f"Payment {payment_id} already exists, returning cached result")
            return dict(existing)
        
        # Insert new payment
        query = """
            INSERT INTO payments (payment_id, order_id, status, amount, created_at)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (payment_id) DO NOTHING
            RETURNING *
        """
        result = await self.fetchone(query, payment_id, order_id, 'charged', amount)
        
        if result:
            await self.log_event(order_id, 'payment_charged', {
                'payment_id': payment_id,
                'amount': amount
            })
            return dict(result)
        else:
            # Race condition - payment was inserted by another process
            existing = await self.fetchone(
                "SELECT * FROM payments WHERE payment_id = $1", 
                payment_id
            )
            return dict(existing)

    # Shipping operations
    async def update_package_status(self, order_id: str, status: str):
        """Update package preparation status"""
        query = """
            INSERT INTO shipping (order_id, package_status, updated_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (order_id) DO UPDATE
            SET package_status = $2, updated_at = NOW()
        """
        await self.execute(query, order_id, status)
        await self.log_event(order_id, 'package_status_updated', {'status': status})

    async def update_carrier_status(self, order_id: str, status: str):
        """Update carrier dispatch status"""
        query = """
            UPDATE shipping SET carrier_status = $1, updated_at = NOW()
            WHERE order_id = $2
        """
        await self.execute(query, status, order_id)
        await self.log_event(order_id, 'carrier_status_updated', {'status': status})

    # Event logging
    async def log_event(self, order_id: str, event_type: str, payload: Dict[str, Any]):
        """Log an event for audit trail"""
        query = """
            INSERT INTO events (order_id, type, payload_json, ts)
            VALUES ($1, $2, $3, NOW())
        """
        payload_json = json.dumps(payload)
        await self.execute(query, order_id, event_type, payload_json)

    # Status queries
    async def get_order_status(self, order_id: str) -> Dict[str, Any]:
        """Get comprehensive order status"""
        order = await self.get_order(order_id)
        if not order:
            return {'error': 'Order not found'}
        
        # Get payment info
        payment = await self.fetchone(
            "SELECT * FROM payments WHERE order_id = $1 ORDER BY created_at DESC LIMIT 1",
            order_id
        )
        
        # Get shipping info
        shipping = await self.fetchone(
            "SELECT * FROM shipping WHERE order_id = $1",
            order_id
        )
        
        # Get recent events
        events = await self.fetch(
            "SELECT type, payload_json, ts FROM events WHERE order_id = $1 ORDER BY ts DESC LIMIT 10",
            order_id
        )
        
        return {
            'order_id': order_id,
            'state': order.get('state'),
            'created_at': str(order.get('created_at')),
            'updated_at': str(order.get('updated_at')),
            'payment': dict(payment) if payment else None,
            'shipping': dict(shipping) if shipping else None,
            'recent_events': [
                {
                    'type': e['type'],
                    'payload': json.loads(e['payload_json']) if e['payload_json'] else None,
                    'timestamp': str(e['ts'])
                }
                for e in events
            ]
        }
    
# Global database instance
db = Database()