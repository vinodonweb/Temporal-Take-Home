import asyncio
import asyncpg
import sys
import os
import time

# project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

def get_dsn():
    """Get database connection string from environment variables"""
    host = os.getenv('DATABASE_HOST', 'localhost')
    port = os.getenv('DATABASE_PORT', '5433')
    database = os.getenv('DATABASE_NAME', 'orders_db')
    user = os.getenv('DATABASE_USER', 'orderapp')
    password = os.getenv('DATABASE_PASSWORD', 'orderapp')
    
    return f"postgresql://{user}:{password}@{host}:{port}/{database}"

async def wait_for_db():
    """Wait for database to be ready"""
    dsn = get_dsn()
    max_attempts = 30
    
    print(f"Waiting for database at: {dsn}")
    
    for attempt in range(max_attempts):
        try:
            conn = await asyncpg.connect(dsn)
            await conn.close()
            print("Database is ready!")
            return True
        except Exception as e:
            print(f"Attempt {attempt + 1}/{max_attempts}: Database not ready ({e})")
            await asyncio.sleep(2)
    
    print("Database failed to become ready")
    return False

async def init_database():
    """Initialize database with required tables"""
    dsn = get_dsn()
    
    try:
        conn = await asyncpg.connect(dsn)
        
        # Create tables
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                id VARCHAR PRIMARY KEY,
                state VARCHAR NOT NULL,
                items_json TEXT,
                address_json TEXT,
                created_at TIMESTAMP DEFAULT NOW(),
                updated_at TIMESTAMP DEFAULT NOW()
            )
        """)
        
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS payments (
                payment_id VARCHAR PRIMARY KEY,
                order_id VARCHAR NOT NULL,
                status VARCHAR NOT NULL,
                amount DECIMAL(10,2),
                created_at TIMESTAMP DEFAULT NOW()
            )
        """)
        
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS shipping (
                order_id VARCHAR PRIMARY KEY,
                package_status VARCHAR,
                carrier_status VARCHAR,
                updated_at TIMESTAMP DEFAULT NOW()
            )
        """)
        
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                id SERIAL PRIMARY KEY,
                order_id VARCHAR NOT NULL,
                type VARCHAR NOT NULL,
                payload_json TEXT,
                ts TIMESTAMP DEFAULT NOW()
            )
        """)
        
        await conn.close()
        print("Database initialized successfully!")
        
    except Exception as e:
        print(f"Database initialization failed: {e}")
        return False
    
    return True

async def init_database_wrapper():
    """Ensure database is initialized"""
    if not await wait_for_db():
        sys.exit(1)
    
    success = await init_database()
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    asyncio.run(init_database_wrapper())