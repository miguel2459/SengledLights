#!/data/data/com.termux/files/usr/bin/bash
# One-time setup of the Sengled Lights server on an Android phone (Termux).
# Run from inside the cloned repo:   bash tools/android/setup.sh
set -e
REPO="$(cd "$(dirname "$0")/../.." && pwd)"
echo "== Updating Termux packages (press Enter if asked about config files)"
yes "" | pkg upgrade -y || true
pkg install -y python git
pkg install -y openssl-tool 2>/dev/null || pkg install -y openssl || true
echo "== Setting up auto-start (needs the Termux:Boot app opened once)"
mkdir -p "$HOME/.termux/boot"
cat > "$HOME/.termux/boot/start-lights.sh" <<BOOT
#!/data/data/com.termux/files/usr/bin/sh
termux-wake-lock
sleep 20
bash "$REPO/tools/android/start.sh"
BOOT
chmod +x "$HOME/.termux/boot/start-lights.sh"
chmod +x "$REPO/tools/android/"*.sh
mkdir -p "$REPO/logs"
echo
echo "Done. Start the server now with:   bash $REPO/tools/android/start.sh"
