#!/data/data/com.termux/files/usr/bin/bash
# Pull the latest code from GitHub and restart the server.
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO" && git pull && bash tools/android/start.sh
