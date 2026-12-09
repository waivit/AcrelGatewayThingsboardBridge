#!/bin/bash
# Deployment script: pull latest code and rebuild/restart the bridge container.
# The container uses restart: unless-stopped, so it also comes back by itself
# after a crash or a server reboot.

set -euo pipefail

DEPLOY_DIR="/opt/AcrelGatewayThingsboardBridge"
PID_FILE="$DEPLOY_DIR/bridge.pid"

echo "[deploy] Pulling latest code..."
cd "$DEPLOY_DIR"
git pull --ff-only origin master

# One-time migration: stop the old nohup process if one is still running,
# otherwise it keeps port 1888 and the container cannot bind it.
if [ -f "$PID_FILE" ]; then
    OLD_PID=$(cat "$PID_FILE")
    if kill -0 "$OLD_PID" 2>/dev/null; then
        echo "[deploy] Stopping legacy nohup process (PID $OLD_PID)..."
        kill "$OLD_PID"
        sleep 2
    fi
    rm -f "$PID_FILE"
fi

echo "[deploy] Building and starting container..."
GIT_REV=$(git rev-parse --short=7 HEAD)
export GIT_REV
docker compose up -d --build --remove-orphans

# Remove the previous image left dangling by the rebuild (this app only).
docker image prune -f --filter label=app=acrel-bridge > /dev/null

echo "[deploy] Bridge running at revision $GIT_REV"
echo "[deploy] Logs: docker logs -f acrel-bridge"
