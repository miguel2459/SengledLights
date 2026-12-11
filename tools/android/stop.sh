#!/data/data/com.termux/files/usr/bin/bash
pkill -f "server/sengled_server.py" && echo "Lights server stopped." || echo "Server wasn't running."
termux-wake-unlock 2>/dev/null || true
