#!/bin/bash
# Deployment script: pull latest code and restart bridge process

set -e

DEPLOY_DIR="/opt/AcrelGatewayThingsboardBridge"
LOG_FILE="$DEPLOY_DIR/app.log"
PID_FILE="$DEPLOY_DIR/bridge.pid"
PYTHON="$DEPLOY_DIR/.venv/bin/python"

echo "[deploy] Pulling latest code..."
cd "$DEPLOY_DIR"
git pull origin master

# Install/update dependencies if requirements.txt exists
if [ -f requirements.txt ]; then
    "$PYTHON" -m pip install -r requirements.txt --quiet
fi

# Kill old process if running
if [ -f "$PID_FILE" ]; then
    OLD_PID=$(cat "$PID_FILE")
    if kill -0 "$OLD_PID" 2>/dev/null; then
        echo "[deploy] Stopping old process (PID $OLD_PID)..."
        kill "$OLD_PID"
        sleep 2
    fi
    rm -f "$PID_FILE"
fi

# Start new process with nohup
echo "[deploy] Starting bridge..."
nohup "$PYTHON" main.py --log "$LOG_FILE" > /dev/null 2>&1 &
echo $! > "$PID_FILE"

echo "[deploy] Bridge started (PID $(cat $PID_FILE))"
echo "[deploy] Log: $LOG_FILE"
