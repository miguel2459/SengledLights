"""
Sengled Lights - local control server.

Serves the phone web app (../web) and a small JSON API that sends UDP
commands straight to the bulbs on port 9080. No cloud, no MQTT broker.

Run:  python server/sengled_server.py      (then open http://<PC-IP>:8080)
Only uses the Python standard library.
"""

import json
import os
import socket
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
WEB_DIR = os.path.join(ROOT, "web")
CONFIG_PATH = os.path.join(HERE, "bulbs.json")

BULB_PORT = 9080
UDP_TIMEOUT = 1.5   # seconds per attempt
UDP_RETRIES = 2     # bulbs sometimes miss the first packet

MIME = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".webmanifest": "application/manifest+json",
    ".png": "image/png",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
}


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------
def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    cfg.setdefault("port", 8080)
    cfg.setdefault("groups", [])
    return cfg


CONFIG = load_config()
BULBS = {b["id"]: b for b in CONFIG["bulbs"]}
# one lock per bulb so two phones tapping at once don't interleave packets
LOCKS = {bid: threading.Lock() for bid in BULBS}


# --------------------------------------------------------------------------
# UDP protocol
# --------------------------------------------------------------------------
def udp_command(ip, func, param=None):
    """Send {"func":..., "param":...} to the bulb. Returns the 'result' dict or None."""
    payload = json.dumps({"func": func, "param": param or {}}).encode("utf-8")
    for _ in range(UDP_RETRIES):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(UDP_TIMEOUT)
            try:
                s.sendto(payload, (ip, BULB_PORT))
                data, _ = s.recvfrom(4096)
                resp = json.loads(data.decode("utf-8", "replace"))
                result = resp.get("result") if isinstance(resp, dict) else None
                if isinstance(result, dict) and result.get("ret") == 0:
                    return result
            except (socket.timeout, OSError, ValueError):
                pass
    return None


def kelvin_to_device(kelvin):
    kelvin = max(2000, min(6500, int(kelvin)))
    return max(1, min(100, int(1 + (kelvin - 2000) / 4500 * 99)))


def device_to_kelvin(value):
    return int(2000 + (max(1, min(100, value)) - 1) / 99 * 4500)


def read_state(bulb):
    """Ask the bulb for its current state."""
    ip = bulb["ip"]
    status = udp_command(ip, "search_devices")
    if status is None:
        return {"online": False}

    def ch(name):
        c = status.get(name) or status.get(name.lower()) or {}
        return c.get("value", 0) or 0, c.get("freq", 1)

    r, rf = ch("R")
    g, gf = ch("G")
    b, bf = ch("B")
    w, wf = ch("W")
    on = any(f == 0 for f in (rf, gf, bf, wf))

    bri = None
    binfo = udp_command(ip, "get_device_brightness")
    if binfo and "brightness" in binfo:
        try:
            bri = int(binfo["brightness"])
        except (TypeError, ValueError):
            bri = None
    if bri is None:
        bri = min(100, max(r, g, b, w)) if on else 0

    state = {"online": True, "on": on, "brightness": bri}
    if w > 0:
        state["mode"] = "white"
    elif max(r, g, b) > 0:
        m = max(r, g, b, 1)
        state["mode"] = "color"
        state["rgb"] = [int(r / m * 255), int(g / m * 255), int(b / m * 255)]
    return state


def apply(bulb, cmd):
    """cmd keys (all optional): on (bool), brightness (1-100), rgb [r,g,b], kelvin."""
    ip = bulb["ip"]
    ok = True
    with LOCKS[bulb["id"]]:
        if cmd.get("on") is False:
            return udp_command(ip, "set_device_switch", {"switch": 0}) is not None

        if "rgb" in cmd:
            r, g, b = [max(0, min(255, int(v))) for v in cmd["rgb"]]
            ok &= udp_command(ip, "set_device_color", {"red": r, "green": g, "blue": b}) is not None
        elif "kelvin" in cmd:
            ok &= udp_command(ip, "set_device_colortemp",
                              {"colorTemperature": kelvin_to_device(cmd["kelvin"])}) is not None

        if "brightness" in cmd:
            bri = max(1, min(100, int(cmd["brightness"])))
            ok &= udp_command(ip, "set_device_brightness", {"brightness": bri}) is not None

        if cmd.get("on") is True or not any(k in cmd for k in ("rgb", "kelvin", "brightness")):
            ok &= udp_command(ip, "set_device_switch", {"switch": 1}) is not None
    return ok


POOL = ThreadPoolExecutor(max_workers=8)


def public_bulb(b, state):
    return {"id": b["id"], "name": b["name"], "model": b.get("model", ""),
            "room": b.get("room", ""), **state}


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "SengledLocal/1.0"

    def log_message(self, fmt, *args):
        sys.stderr.write("%s  %s\n" % (self.address_string(), fmt % args))

    # -- helpers
    def send_json(self, obj, code=200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n <= 0:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except ValueError:
            return None

    # -- routes
    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/bulbs":
            states = list(POOL.map(read_state, BULBS.values()))
            bulbs = [public_bulb(b, s) for b, s in zip(BULBS.values(), states)]
            return self.send_json({"bulbs": bulbs, "groups": CONFIG["groups"]})
        if path.startswith("/api/bulbs/"):
            bid = path.rsplit("/", 1)[-1]
            if bid not in BULBS:
                return self.send_json({"error": "unknown bulb"}, 404)
            return self.send_json(public_bulb(BULBS[bid], read_state(BULBS[bid])))
        return self.serve_static(path)

    def do_POST(self):
        path = urlparse(self.path).path
        cmd = self.read_json()
        if cmd is None:
            return self.send_json({"error": "bad json"}, 400)

        if path.startswith("/api/bulbs/"):
            bid = path.rsplit("/", 1)[-1]
            if bid not in BULBS:
                return self.send_json({"error": "unknown bulb"}, 404)
            return self.send_json({"ok": apply(BULBS[bid], cmd)})

        if path.startswith("/api/groups/"):
            gid = path.rsplit("/", 1)[-1]
            if gid == "all":
                ids = list(BULBS)
            else:
                grp = next((g for g in CONFIG["groups"] if g["id"] == gid), None)
                if not grp:
                    return self.send_json({"error": "unknown group"}, 404)
                ids = [i for i in grp["bulbs"] if i in BULBS]
            results = list(POOL.map(lambda i: apply(BULBS[i], cmd), ids))
            return self.send_json({"ok": all(results), "results": dict(zip(ids, results))})

        self.send_json({"error": "not found"}, 404)

    def serve_static(self, path):
        if path in ("", "/"):
            path = "/index.html"
        full = os.path.normpath(os.path.join(WEB_DIR, path.lstrip("/")))
        if not full.startswith(os.path.normpath(WEB_DIR)) or not os.path.isfile(full):
            self.send_response(404)
            self.end_headers()
            return
        with open(full, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", MIME.get(os.path.splitext(full)[1], "application/octet-stream"))
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)


def local_ip():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("192.168.1.1", 80))
            return s.getsockname()[0]
    except OSError:
        return "localhost"


def main():
    port = int(CONFIG["port"])
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print(f"Sengled Lights running - open http://{local_ip()}:{port} on your phone")
    for b in BULBS.values():
        print(f"  {b['name']:<12} {b['ip']}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")


if __name__ == "__main__":
    main()
