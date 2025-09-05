## Overview

This system orchestrates a complete order processing workflow using Temporal's workflow engine. It handles order validation, manual review processes, payment charging, and shipping coordination across separate task queues, with comprehensive error handling and retry mechanisms.

## Architecture

- **OrderWorkflow**: Main orchestrator for the complete order lifecycle
- **ShippingWorkflow**: Child workflow handling package preparation and carrier dispatch
- **PostgreSQL**: Application data persistence with proper schema design
- **FastAPI**: REST API for workflow management and status monitoring
- **Temporal Workers**: Distributed processing across multiple task queues

## Prerequisites

- Docker and Docker Compose
- Python 3.9+
- 8GB RAM (for local development)

## Getting Started

### Starting Temporal Server and Database

1. **Start all services**:
   ```bash
   docker-compose up -d --build
   ```

   This command will:
   - Launch Temporal server on port 7233
   - Start PostgreSQL database on port 5432
   - Initialize database schemas
   - Set up application database with migrations

2. **Verify services are running**:
   ```bash
   docker-compose ps
   ```

   Expected services:
   - `temporal-postgres`: Database for Temporal server
   - `temporal-dev-server`: Temporal server and web UI
   - `app-postgres`: Application database
   - `api`: FastAPI REST API (when workers are started)

### Running Workers and Starting Workflows

1. **Start the workers and API server**:
   ```bash
   python src/worker.py
   ```

   This starts:
   - Order workflow worker on `order-tq` task queue
   - Shipping workflow worker on `shipping-tq` task queue
   - FastAPI server on http://localhost:8000

2. **Alternative: Use the run script**:
   ```bash
   chmod +x run.sh
   ./run.sh
   ```

3. **Trigger a workflow**:
   ```bash
   curl -X POST "http://localhost:8000/orders/ORDER123/start" \
     -H "Content-Type: application/json" \
     -d '{"payment_id": "PAY123"}'
   ```

### Sending Signals and Querying State

#### Manual Review Approval
```bash
curl -X POST "http://localhost:8000/orders/ORDER123/signals/approve-review"
```

#### Cancel Order
```bash
curl -X POST "http://localhost:8000/orders/ORDER123/signals/cancel"
```

#### Update Shipping Address
```bash
curl -X POST "http://localhost:8000/orders/ORDER123/signals/update-address" \
  -H "Content-Type: application/json" \
  -d '{
    "street": "123 Main St",
    "city": "New York", 
    "state": "NY",
    "zip_code": "10001",
    "country": "USA"
  }'
```

#### Query Order Status
```bash
curl -X GET "http://localhost:8000/orders/ORDER123/status"
```

#### View Order Events
```bash
curl -X GET "http://localhost:8000/orders/ORDER123/events"
```

## Database Schema and Persistence

### Schema Design

The application uses PostgreSQL with the following tables:

```sql
-- Orders table
CREATE TABLE orders (
    id VARCHAR PRIMARY KEY,
    state VARCHAR NOT NULL,
    address_json TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Payments table with idempotency
CREATE TABLE payments (
    payment_id VARCHAR PRIMARY KEY,
    order_id VARCHAR REFERENCES orders(id),
    status VARCHAR NOT NULL,
    amount DECIMAL(10,2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Shipping status tracking
CREATE TABLE shipping (
    order_id VARCHAR PRIMARY KEY REFERENCES orders(id),
    package_status VARCHAR,
    carrier_status VARCHAR,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Event log for auditing
CREATE TABLE events (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR,
    event_type VARCHAR,
    payload_json TEXT,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

### Persistence Strategy

1. **Idempotent Operations**: Payment processing uses `INSERT ... ON CONFLICT DO NOTHING` to ensure idempotency
2. **Event Sourcing**: All significant order events are logged for audit trails
3. **State Management**: Order state is tracked through explicit status updates
4. **Referential Integrity**: Foreign key constraints maintain data consistency

### Migration Scripts

Database initialization is handled automatically via:
- `scripts/init.sql`: Core schema creation
- `scripts/init_db.py`: Application-specific tables and indexes

## Tests

### Running Tests

```bash
# Run all tests
python -m pytest tests/ -v

# Run specific test file
python -m pytest tests/test_workflows.py -v

# Run with coverage
python -m pytest tests/ --cov=src --cov-report=html
```

### Test Coverage

Tests include:
- **Workflow Success**: Complete order lifecycle execution
- **Cancellation Handling**: Order cancellation at various stages
- **Signal Processing**: Address updates and manual approvals
- **Payment Idempotency**: Duplicate payment prevention
- **Error Scenarios**: Timeout and failure handling

### Test Environment

Tests use:
- Temporal's time-skipping test environment for fast execution
- Mocked database operations to avoid external dependencies
- Environment variable `TEMPORAL_TESTING=true` to disable `flaky_call()`
- Separate test fixtures for clean test isolation

## API Documentation

### Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/orders/{order_id}/start` | Start order workflow |
| GET | `/orders/{order_id}/status` | Get current workflow status |
| POST | `/orders/{order_id}/signals/approve-review` | Approve manual review |
| POST | `/orders/{order_id}/signals/cancel` | Cancel order |
| POST | `/orders/{order_id}/signals/update-address` | Update shipping address |
| GET | `/orders/{order_id}/events` | View order event history |

### Interactive Documentation

Access the auto-generated API docs at:
- Swagger UI: http://localhost:8000/docs
- ReDoc: http://localhost:8000/redoc

## Workflow Design Details

### OrderWorkflow Steps

1. **Receive Order**: Create order record in database
2. **Validate Order**: Verify order has valid items
3. **Manual Review**: Wait for approval signal (10s timeout)
4. **Charge Payment**: Process payment with idempotency
5. **Start Shipping**: Execute child shipping workflow
6. **Complete**: Mark order as completed

### ShippingWorkflow Steps

1. **Prepare Package**: Update package status to "prepared"
2. **Dispatch Carrier**: Update carrier status to "dispatched"

### Error Handling

- **Retry Policies**: Exponential backoff with max 5 attempts
- **Timeouts**: 30-second activity timeouts
- **Compensation**: Graceful handling of cancellations
- **Signal Communication**: Parent-child workflow coordination

## Configuration

### Timeouts
- Activity execution: 30 seconds
- Manual review: 10 seconds  
- Overall workflow: 15 seconds (requirement)

### Retry Policies
- Initial interval: 1 second
- Backoff coefficient: 2.0
- Maximum interval: 10 seconds
- Maximum attempts: 5

## Monitoring and Debugging

### Structured Logging
All components emit structured logs with:
- Correlation IDs for request tracing
- Workflow execution details
- Error context and stack traces
- Performance metrics

### Status Monitoring
- Real-time workflow status via API
- Database event tracking
- Temporal UI integration (when available)


## Stopping the System

```bash
# Stop all containers
docker-compose down

# Stop with volume cleanup
docker-compose down -v
```

## Troubleshooting

### Common Issues

1. **Port conflicts**: Ensure ports 7233, 5432, 8000 are available
2. **Workflow not found**: Start workflow before querying status
3. **Database connection**: Verify PostgreSQL containers are healthy
4. **Worker registration**: Check logs for task queue registration

### Debugging Commands

```bash
# View container logs
docker-compose logs temporal-dev-server
docker-compose logs app-postgres

# Check container health
docker-compose ps
docker inspect temporal-dev-server

# Database access
docker exec -it temporal_app-postgres_1 psql -U postgres -d orders
```