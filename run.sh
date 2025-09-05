# ...existing code...
#!/usr/bin/env bash

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}Starting Temporal Order Lifecycle Application${NC}"

# Function to check if a command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Check prerequisites
echo -e "${YELLOW}Checking prerequisites...${NC}"

if ! command_exists docker && ! command_exists "docker-compose"; then
    echo -e "${RED}Docker (or docker-compose) is not installed. Please install Docker first.${NC}"
    exit 1
fi

if ! command_exists python3; then
    echo -e "${RED}Python 3 is not installed. Please install Python 3 first.${NC}"
    exit 1
fi

# Create virtual environment if it doesn't exist
if [ ! -d "venv" ]; then
    echo -e "${YELLOW}Creating virtual environment...${NC}"
    python3 -m venv venv
fi

# Activate virtual environment (POSIX first, fallback to Windows scripts)
echo -e "${YELLOW}Activating virtual environment...${NC}"
if [ -f "venv/bin/activate" ]; then
    # Unix-like
    # shellcheck disable=SC1091
    source venv/bin/activate
elif [ -f "venv/Scripts/activate" ]; then
    # Windows Git Bash / MSYS
    # shellcheck disable=SC1091
    source venv/Scripts/activate
else
    echo -e "${YELLOW}No venv activation script found, continuing without venv${NC}"
fi

# Install dependencies
echo -e "${YELLOW}Installing dependencies...${NC}"
pip install -r requirements.txt

# Start Docker services
echo -e "${YELLOW}Starting Docker services...${NC}"
docker-compose up -d --build

# Wait for services to be ready
echo -e "${YELLOW}Waiting for services to be ready...${NC}"
sleep 10

# Start workers in background (use python -m so module paths resolve same as in containers)
echo -e "${GREEN}Starting Temporal workers...${NC}"
python -m src.worker &
WORKER_PID=$!

# Start API server
echo -e "${GREEN}Starting API server...${NC}"
python -m src.api &
API_PID=$!

echo -e "${GREEN}Application started successfully!${NC}"
echo -e "${GREEN}API available at: http://localhost:8000${NC}"
echo -e "${GREEN}API docs available at: http://localhost:8000/docs${NC}"
echo -e "${YELLOW}Press Ctrl+C to stop all services${NC}"

# Function to cleanup on exit
cleanup() {
    echo -e "${YELLOW}Stopping services...${NC}"
    kill $WORKER_PID 2>/dev/null || true
    kill $API_PID 2>/dev/null || true
    docker-compose down
    echo -e "${GREEN}Services stopped${NC}"
    exit 0
}

# Set trap to cleanup on Ctrl+C
trap cleanup INT

# Wait for processes
wait