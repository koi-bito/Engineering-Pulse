#!/usr/bin/env bash
set -euo pipefail

# Gracefully drain WebSocket connections before container shutdown
echo "Sending WebSocket drain signal..."
DRAIN_TOKEN="${DRAIN_SECRET:-local-drain-secret}"
curl -fs -X POST -H "X-Drain-Token: $DRAIN_TOKEN" http://localhost:8000/admin/drain-ws || echo "Drain endpoint unreachable or skipped."
sleep 2
echo "Drain complete."

