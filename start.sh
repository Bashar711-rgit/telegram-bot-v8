#!/bin/bash
# Start script for Telegram Bot v8.0
# Usage: ./start.sh [local|render]

set -e

MODE="${1:-local}"

echo "=========================================="
echo "  Telegram Bot v8.0 - Starting ($MODE)"
echo "=========================================="

# Check Python version
python_version=$(python3 --version 2>&1 | awk '{print $2}')
echo "Python version: $python_version"

# Install dependencies if needed
if [ ! -d ".venv" ] && [ "$MODE" = "local" ]; then
    echo "Creating virtual environment..."
    python3 -m venv .venv
    source .venv/bin/activate
    pip install -r requirements.txt
else
    if [ "$MODE" = "local" ]; then
        source .venv/bin/activate
    fi
fi

# Environment check
echo "Checking environment..."
if [ "$MODE" = "local" ]; then
    if [ ! -f "accounts.env" ]; then
        echo "WARNING: accounts.env not found!"
    fi
fi

# Database check
if [ "$DB_TYPE" = "postgresql" ] || [ "$MODE" = "render" ]; then
    echo "Database: PostgreSQL"
    if [ -z "$DATABASE_URL" ]; then
        echo "WARNING: DATABASE_URL not set!"
    fi
else
    echo "Database: SQLite"
fi

echo "Starting bot..."
python3 main.py
