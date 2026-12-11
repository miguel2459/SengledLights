#!/data/data/com.termux/files/usr/bin/bash
# Start (or restart) the lights server in the background and keep the phone awake.
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
termux-wake-lock 2>/dev/null || true
pkill -f "server/sengled_server.py" 2>/dev/null && sleep 1
mkdir -p "$REPO/logs"
cd "$REPO"
nohup python -u server/sengled_server.py >> logs/server-console.log 2>&1 &
sleep 2
if pgrep -f "server/sengled_server.py" >/dev/null; then
  IP=$(python -c "import socket;s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);s.connect(('192.168.1.1',80));print(s.getsockname()[0])" 2>/dev/null)
  echo "Lights server running:  http://${IP:-<phone-ip>}:8080"
  echo "Console log:            $REPO/logs/server-console.log"
else
  echo "Server failed to start. Last lines of the log:"
  tail -20 "$REPO/logs/server-console.log"
fi
