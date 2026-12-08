#!/usr/bin/env bash
# Install the bot as a systemd service on Ubuntu/Debian.
#   First bot:   bash install.sh
#   Second bot:  SERVICE=dcfbot2 bash install.sh   (separate folder with its own .env)
set -e
cd "$(dirname "$0")"
DIR="$(pwd)"
SERVICE="${SERVICE:-dcfbot}"
echo "$SERVICE" > .service_name

echo "== Installing Python =="
sudo apt-get update -y
sudo apt-get install -y python3-venv python3-pip

echo "== Adding 1 GB swap (if none) =="
if ! swapon --show | grep -q .; then
  sudo fallocate -l 1G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi
# Prefer IPv4 (some cloud VMs have broken IPv6 routes)
grep -q '^precedence ::ffff:0:0/96' /etc/gai.conf 2>/dev/null || \
  echo 'precedence ::ffff:0:0/96  100' | sudo tee -a /etc/gai.conf >/dev/null

echo "== Installing dependencies =="
python3 -m venv .venv
.venv/bin/pip install --upgrade pip -q
.venv/bin/pip install -r requirements.txt -q
[ -f .env ] || cp .env.example .env
chmod 600 .env

echo "== Creating service $SERVICE =="
sudo tee /etc/systemd/system/$SERVICE.service >/dev/null <<UNIT
[Unit]
Description=DCF Crash Telegram bot ($SERVICE)
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
User=$USER
WorkingDirectory=$DIR
ExecStart=$DIR/.venv/bin/python bot.py
Restart=always
RestartSec=10
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable "$SERVICE" >/dev/null
echo
echo "Done ($SERVICE in $DIR). Next:"
echo "  1) Fill in your settings:  nano $DIR/.env"
echo "  2) Start the bot:          sudo systemctl restart $SERVICE"
echo "  3) Follow the logs:        journalctl -u $SERVICE -f"
