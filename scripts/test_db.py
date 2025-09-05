import asyncio
import sys
import os

# project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.shared.database import db

async def test_connection():
    """Test database connection"""
    try:
        await db.connect()
        print("Database connection successful!")
        
        # Testing a simple query
        result = await db.fetchone("SELECT COUNT(*) as count FROM orders")
        print(f"Orders table has {result['count']} records")
        
        await db.disconnect()
        return True
        
    except Exception as e:
        print(f"Database connection failed: {e}")
        return False

if __name__ == "__main__":
    success = asyncio.run(test_connection())
    sys.exit(0 if success else 1)