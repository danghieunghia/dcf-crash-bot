#!/usr/bin/env bash
# Pull the latest code and restart the service. Keeps .env and config.json.
set -e
cd "$(dirname "$0")"
SERVICE="$(cat .service_name 2>/dev/null || echo dcfbot)"
git pull --ff-only
.venv/bin/pip install -r requirements.txt -q
sudo systemctl restart "$SERVICE"
echo "Updated $(pwd) and restarted $SERVICE."
