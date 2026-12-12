"""
Sengled Lights - local control server (v2: background poller + diagnostics).

Serves the phone web app (../web) and a JSON API that sends UDP commands
straight to the bulbs on port 9080. No cloud.

  python server/sengled_server.py     then open http://<PC-IP>:8080
  Diagnostics page:                   http://<PC-IP>:8080/diag.html

Logs (in ../logs):
  events-YYYY-MM-DD.log   human-readable: offline/online, unexpected changes, MQTT state
  udp-YYYY-MM-DD.jsonl    every UDP packet: bulb, func, latency, raw reply

Standard library only.
"""

import json
import os
import socket
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bulb_cloud import BulbCloud  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
WEB_DIR = os.path.join(ROOT, "web")
LOG_DIR = os.path.join(ROOT, "logs")
CONFIG_PATH = os.path.join(HERE, "bulbs.json")
os.makedirs(LOG_DIR, exist_ok=True)

BULB_PORT = 9080
UDP_TIMEOUT = 1.2        # seconds per attempt
UDP_RETRIES = 2          # bulbs sometimes miss a packet
POLL_INTERVAL = 5        # seconds between background status checks
OFFLINE_AFTER = 3        # consecutive missed polls before we call a bulb offline
COMMAND_QUIET = 5        # seconds after a command during which state changes are "expected"

MIME = {
    ".html": "text/html; charset=utf-8", ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8", ".json": "application/json; charset=utf-8",
    ".webmanifest": "application/manifest+json", ".png": "image/png",
    ".svg": "image/svg+xml", ".ico": "image/x-icon",
}


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------
with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    CONFIG = json.load(f)
CONFIG.setdefault("port", 8080)
CONFIG.setdefault("groups", [])
BULBS = {b["id"]: b for b in CONFIG["bulbs"]}
LOCKS = {bid: threading.Lock() for bid in BULBS}
STARTED = time.time()


# --------------------------------------------------------------------------
# Logging / observation
# --------------------------------------------------------------------------
LOG_LOCK = threading.Lock()
EVENTS = deque(maxlen=500)


def _today():
    return datetime.now().strftime("%Y-%m-%d")


def log_udp(entry):
    with LOG_LOCK:
        with open(os.path.join(LOG_DIR, f"udp-{_today()}.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")


def event(bid, kind, detail=""):
    ts = time.time()
    name = BULBS[bid]["name"] if bid in BULBS else bid
    EVENTS.append({"t": ts, "bulb": bid, "name": name, "kind": kind, "detail": detail})
    line = f"{datetime.fromtimestamp(ts).strftime('%H:%M:%S')}  {name:<12} {kind:<18} {detail}"
    print(line)
    with LOG_LOCK:
        with open(os.path.join(LOG_DIR, f"events-{_today()}.log"), "a", encoding="utf-8") as f:
            f.write(line + "\n")


LOG_KEEP_DAYS = 7


def prune_logs():
    """Delete log files older than LOG_KEEP_DAYS so the phone's storage doesn't fill up."""
    cutoff = time.time() - LOG_KEEP_DAYS * 86400
    for name in os.listdir(LOG_DIR):
        path = os.path.join(LOG_DIR, name)
        if name.endswith((".log", ".jsonl")) and name != "server-console.log":
            try:
                if os.path.getmtime(path) < cutoff:
                    os.remove(path)
            except OSError:
                pass
    # the console log just grows - trim it if it passes 5 MB
    con = os.path.join(LOG_DIR, "server-console.log")
    try:
        if os.path.getsize(con) > 5_000_000:
            with open(con, "rb") as f:
                f.seek(-1_000_000, 2)
                tail = f.read()
            with open(con, "wb") as f:
                f.write(tail)
    except OSError:
        pass


def new_stats():
    return {"sent": 0, "ok": 0, "timeouts": 0, "errors": 0, "lat_sum": 0.0, "lat_max": 0.0,
            "last_raw": {}, "last_ok": None}


STATS = {bid: new_stats() for bid in BULBS}
UNSUPPORTED = {bid: set() for bid in BULBS}   # funcs a bulb's firmware doesn't know


# --------------------------------------------------------------------------
# UDP protocol
# --------------------------------------------------------------------------
def udp_command(bid, func, param=None, source="poll"):
    """Send {"func","param"} to a bulb. Returns its 'result' dict, or None."""
    ip = BULBS[bid]["ip"]
    st = STATS[bid]
    payload = json.dumps({"func": func, "param": param or {}}).encode("utf-8")
    for attempt in range(1, UDP_RETRIES + 1):
        t0 = time.time()
        raw, outcome, result = None, "timeout", None
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(UDP_TIMEOUT)
            try:
                s.sendto(payload, (ip, BULB_PORT))
                data, _ = s.recvfrom(4096)
                raw = data.decode("utf-8", "replace")
                resp = json.loads(raw)
                r = resp.get("result") if isinstance(resp, dict) else None
                # some firmware omits "ret" on success - treat missing ret as ok
                if isinstance(r, dict) and r.get("ret", 0) == 0:
                    outcome, result = "ok", r
                else:
                    outcome = "rejected"
            except socket.timeout:
                outcome = "timeout"
            except ValueError:
                outcome = "bad_json"
            except OSError as e:
                outcome = f"oserror:{e.errno}"
        lat = round(time.time() - t0, 3)
        st["sent"] += 1
        if outcome == "ok":
            st["ok"] += 1
            st["lat_sum"] += lat
            st["lat_max"] = max(st["lat_max"], lat)
            st["last_ok"] = time.time()
        elif outcome == "timeout":
            st["timeouts"] += 1
        else:
            st["errors"] += 1
        if raw is not None:
            st["last_raw"][func] = raw[:600]
        if not (source == "poll" and outcome in ("ok", "rejected")):
          log_udp({"t": round(t0, 3), "bulb": bid, "func": func, "param": param or {},
                   "src": source, "try": attempt, "outcome": outcome, "lat": lat,
                   "raw": raw[:600] if raw else None})
        if result is not None:
            return result
        if raw is not None:
            # bulb answered but refused (e.g. "function not find") - retrying won't help
            if "function not find" in raw:
                UNSUPPORTED[bid].add(func)
            return None
    return None


def kelvin_to_device(kelvin):
    kelvin = max(2000, min(6500, int(kelvin)))
    return max(1, min(100, int(1 + (kelvin - 2000) / 4500 * 99)))


def read_state(bid):
    """Ask the bulb for its state. Returns dict or None if it didn't answer at all."""
    status = None if "search_devices" in UNSUPPORTED[bid] else udp_command(bid, "search_devices")
    bri = None
    binfo = udp_command(bid, "get_device_brightness")
    if binfo and "brightness" in binfo:
        try:
            bri = int(binfo["brightness"])
        except (TypeError, ValueError):
            pass
    if status is None and binfo is None:
        return None

    state = {"online": True}
    if status:
        def ch(name):
            c = status.get(name) or status.get(name.lower()) or {}
            return (c.get("value", 0) or 0), c.get("freq", 1)
        r, rf = ch("R"); g, gf = ch("G"); b, bf = ch("B"); w, wf = ch("W")
        has_channels = any(k in status for k in ("R", "G", "B", "W", "w"))
        if has_channels:
            state["on"] = any(f == 0 for f in (rf, gf, bf, wf))
            if w > 0:
                state["mode"] = "white"
            elif max(r, g, b) > 0:
                m = max(r, g, b, 1)
                state["mode"] = "color"
                state["rgb"] = [int(r / m * 255), int(g / m * 255), int(b / m * 255)]
        for k in ("mqtt_state", "config_state", "bind_state", "version"):
            if k in status:
                state[k] = status[k]
    if bri is not None:
        state["brightness"] = bri
        # NOTE: W31 firmware keeps reporting its brightness while switched off, so
        # brightness can't tell us on/off. Those bulbs keep the last commanded on/off.
    return state


# --------------------------------------------------------------------------
# Background poller: one place that talks to bulbs, phones just read the cache
# --------------------------------------------------------------------------
CACHE = {bid: {"online": False, "misses": 0, "last_seen": None, "last_cmd": 0,
               "polls": 0, "offline_spells": 0, "unexpected": 0} for bid in BULBS}
CACHE_LOCK = threading.Lock()
STATE_PATH = os.path.join(HERE, "state.json")
REMEMBER = ("on", "rgb", "kelvin", "mode")   # what we remember for bulbs that can't report it


def load_remembered():
    try:
        with open(STATE_PATH, "r", encoding="utf-8") as f:
            saved = json.load(f)
        for bid, vals in saved.items():
            if bid in CACHE:
                CACHE[bid].update({k: v for k, v in vals.items() if k in REMEMBER})
    except (OSError, ValueError):
        pass


def save_remembered():
    data = {bid: {k: c[k] for k in REMEMBER if k in c} for bid, c in CACHE.items()}
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    os.replace(tmp, STATE_PATH)
POOL = ThreadPoolExecutor(max_workers=8)


def poll_one(bid):
    with LOCKS[bid]:
        s = read_state(bid)
    now = time.time()
    with CACHE_LOCK:
        c = CACHE[bid]
        c["polls"] += 1
        if s is None and mqtt_connected(bid):
            # UDP silent, but the bulb holds a live MQTT session -> it's online
            if not c["online"]:
                event(bid, "ONLINE", "via MQTT (UDP not answering)")
                if "on" not in c:
                    c["on"] = True
            elif c.get("udp_ok", True):
                c["udp_silent_since"] = now
                event(bid, "udp silent", "direct UDP not answering (MQTT is fine)")
            c.update({"online": True, "misses": 0, "last_seen": now, "udp_ok": False})
            return
        if s is None:
            c["misses"] += 1
            if c["online"] and c["misses"] >= OFFLINE_AFTER:
                c["online"] = False
                c["offline_spells"] += 1
                event(bid, "OFFLINE", f"no reply to {c['misses']} polls in a row")
            elif c["misses"] == 1 and c["online"]:
                event(bid, "missed poll", "")
            return
        was_seen = c["last_seen"]
        gap = now - was_seen if was_seen else 0
        if not c["online"]:
            event(bid, "ONLINE", f"after {int(gap)}s silent" if was_seen else "first contact")
            if was_seen and "on" not in s:
                # bulbs that can't report power: coming back after being unreachable
                # almost always means the wall switch was turned back on, and
                # Sengled bulbs power up ON with their last color
                c["on"] = True
        elif c["misses"] > 0:
            event(bid, "recovered", f"after {c['misses']} missed poll(s)")
        quiet = (now - c["last_cmd"]) < COMMAND_QUIET
        if c["online"] and not quiet and c.get("polls", 0) > 1:
            changes = []
            if "on" in s and "on" in c and s["on"] != c["on"]:
                changes.append(f"power {'ON' if s['on'] else 'OFF'}")
            if "brightness" in s and "brightness" in c and abs(s["brightness"] - c["brightness"]) > 2:
                changes.append(f"brightness {c['brightness']}->{s['brightness']}")
            if changes:
                c["unexpected"] += 1
                event(bid, "UNEXPECTED CHANGE", ", ".join(changes) + " (nobody sent a command)")
        for k in ("mqtt_state", "config_state", "version"):
            if k in s and c.get(k) != s[k]:
                if k in c:
                    event(bid, f"{k} changed", f"{c[k]} -> {s[k]}")
                else:
                    event(bid, k, str(s[k]))
        if c.get("udp_ok") is False and c.get("udp_silent_since"):
            event(bid, "udp back", f"direct UDP answering again after {int(now - c['udp_silent_since'])}s")
            c.pop("udp_silent_since", None)
        c.update(s)
        c["online"] = True
        c["udp_ok"] = True
        c["misses"] = 0
        c["last_seen"] = now


# --------------------------------------------------------------------------
# Discovery / reconnect: find bulbs by MAC if they turn up at a new IP
# --------------------------------------------------------------------------
LAST_DISCOVERY = {"t": 0, "found": []}
DISCOVERY_EVERY = 60   # seconds between automatic scans while a bulb is offline


def norm_mac(m):
    m = (m or "").upper().replace("-", ":")
    return m if m and m != "00:00:00:00:00:00" else None


def discover(wait=2.5):
    """Broadcast to the whole LAN and collect every bulb that answers, with its MAC."""
    found = {}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        s.settimeout(0.3)
        targets = ["255.255.255.255"]
        ip = local_ip()
        if ip.count(".") == 3:
            targets.append(ip.rsplit(".", 1)[0] + ".255")
        for func in ("get_device_mac", "search_devices"):
            msg = json.dumps({"func": func, "param": {}}).encode()
            for t in targets:
                try:
                    s.sendto(msg, (t, BULB_PORT))
                except OSError:
                    pass
        end = time.time() + wait
        while time.time() < end:
            try:
                data, addr = s.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                r = json.loads(data.decode("utf-8", "replace")).get("result") or {}
            except ValueError:
                r = {}
            entry = found.setdefault(addr[0], {"ip": addr[0], "mac": None})
            mac = norm_mac(r.get("mac"))
            if mac:
                entry["mac"] = mac
    by_mac = {norm_mac(b.get("mac")): bid for bid, b in BULBS.items() if b.get("mac")}
    by_ip = {b["ip"]: bid for bid, b in BULBS.items()}
    out = []
    for e in found.values():
        e["bulb"] = by_mac.get(e["mac"]) or by_ip.get(e["ip"])
        e["name"] = BULBS[e["bulb"]]["name"] if e["bulb"] else None
        out.append(e)
    LAST_DISCOVERY.update({"t": time.time(), "found": sorted(out, key=lambda x: x["ip"])})
    # a known bulb answering from a new address -> follow it
    for e in out:
        bid = by_mac.get(e["mac"])
        if bid and BULBS[bid]["ip"] != e["ip"]:
            old = BULBS[bid]["ip"]
            BULBS[bid]["ip"] = e["ip"]
            event(bid, "IP CHANGED", f"{old} -> {e['ip']} (found by MAC, saved)")
            save_bulb_ips()
    return LAST_DISCOVERY["found"]


def save_bulb_ips():
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            text = f.read()
        data = json.loads(text)
        for b in data["bulbs"]:
            if b["id"] in BULBS:
                b["ip"] = BULBS[b["id"]]["ip"]
        out = ('{\n  "port": %d,\n  "bulbs": [\n' % data.get("port", 8080)
               + ",\n".join("    " + json.dumps(b) for b in data["bulbs"])
               + '\n  ],\n  "groups": [\n'
               + ",\n".join("    " + json.dumps(g) for g in data.get("groups", []))
               + "\n  ]\n}\n")
        tmp = CONFIG_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(out)
        os.replace(tmp, CONFIG_PATH)
    except (OSError, ValueError, KeyError) as e:
        event("server", "save failed", str(e))


def reconnect(bid):
    """Try hard to reach one bulb: a direct ping, then a network scan by MAC."""
    event(bid, "RECONNECT", "requested from the app")

    def ping():
        if udp_command(bid, "get_device_brightness", source="reconnect") is not None:
            poll_one(bid)
            return True
        return False

    if ping():
        return {"ok": True, "online": True, "ip": BULBS[bid]["ip"],
                "message": f"{BULBS[bid]['name']} is responding"}
    if mqtt_connected(bid):
        poll_one(bid)
        return {"ok": True, "online": True, "ip": BULBS[bid]["ip"],
                "message": f"{BULBS[bid]['name']} is connected over MQTT - controlling it that way"}
    found = discover()
    online = ping()
    if online:
        msg = f"{BULBS[bid]['name']} is back"
    elif not any(e["bulb"] == bid for e in found):
        msg = (f"{BULBS[bid]['name']} isn't on the network. If the wall switch is on, "
               f"give it a minute to rejoin Wi-Fi. If it's flashing, it reset and needs pairing again.")
    else:
        msg = f"Found {BULBS[bid]['name']} but it isn't answering commands yet - try again shortly"
    return {"ok": online, "online": online, "ip": BULBS[bid]["ip"], "message": msg}


def poller():
    last_prune = time.time()
    while True:
        if time.time() - last_prune > 86400:
            prune_logs()
            last_prune = time.time()
        if SHOW.running:
            time.sleep(1)
            continue
        t0 = time.time()
        list(POOL.map(poll_one, BULBS))
        offline = [b for b in BULBS if not CACHE[b]["online"] and CACHE[b]["last_seen"]]
        if offline and time.time() - LAST_DISCOVERY["t"] > DISCOVERY_EVERY:
            try:
                discover()
            except OSError:
                pass
        time.sleep(max(0.5, POLL_INTERVAL - (time.time() - t0)))


def mqtt_connected(bid):
    return bool(CLOUD and BULBS[bid]["ip"] in CLOUD.connected_ips())


def mqtt_items(bid, cmd):
    """Build a Sengled-cloud style command list for a bulb."""
    mac = CLOUD.client_mac(BULBS[bid]["ip"]) or BULBS[bid].get("mac", "").upper()
    ts = int(time.time() * 1000)
    items = []

    def add(t, v):
        items.append({"dn": mac, "type": t, "value": str(v), "time": ts})

    if cmd.get("on") is False:
        add("switch", 0)
    else:
        if "rgb" in cmd:
            r, g, b = [max(0, min(255, int(v))) for v in cmd["rgb"]]
            add("color", f"{r}:{g}:{b}")
        elif "kelvin" in cmd:
            add("colorTemperature", max(0, min(100, round((int(cmd["kelvin"]) - 2000) / 45))))
        if "brightness" in cmd:
            add("brightness", max(1, min(100, int(cmd["brightness"]))))
        if cmd.get("on") is True or not items:
            add("switch", 1)
    return mac, items


def mqtt_apply(bid, cmd):
    """Send a command over the bulb's MQTT session (Sengled cloud format)."""
    mac, items = mqtt_items(bid, cmd)
    ts = int(time.time() * 1000)
    n = CLOUD.publish(f"wifielement/{mac}/update", items)
    log_udp({"t": round(ts / 1000, 3), "bulb": bid, "func": "mqtt_update", "param": items,
             "src": "cmd", "try": 1, "outcome": "ok" if n else "no_subscriber", "lat": 0, "raw": None})
    return n > 0


def apply(bid, cmd):
    """cmd keys (all optional): on (bool), brightness (1-100), rgb [r,g,b], kelvin."""
    ok = True
    with CACHE_LOCK:
        CACHE[bid]["last_cmd"] = time.time()
    # MQTT is the bulbs' native control channel - use it whenever the bulb is connected,
    # and fall back to direct UDP only if it isn't (or the publish found no listener)
    if mqtt_connected(bid) and mqtt_apply(bid, cmd):
        return _after_apply(bid, cmd, True)
    with LOCKS[bid]:
        if cmd.get("on") is False:
            ok = udp_command(bid, "set_device_switch", {"switch": 0}, "cmd") is not None
        else:
            if "rgb" in cmd:
                r, g, b = [max(0, min(255, int(v))) for v in cmd["rgb"]]
                ok &= udp_command(bid, "set_device_color", {"red": r, "green": g, "blue": b}, "cmd") is not None
            elif "kelvin" in cmd:
                ok &= udp_command(bid, "set_device_colortemp",
                                  {"colorTemperature": kelvin_to_device(cmd["kelvin"])}, "cmd") is not None
            if "brightness" in cmd:
                bri = max(1, min(100, int(cmd["brightness"])))
                ok &= udp_command(bid, "set_device_brightness", {"brightness": bri}, "cmd") is not None
            if cmd.get("on") is True or not any(k in cmd for k in ("rgb", "kelvin", "brightness")):
                ok &= udp_command(bid, "set_device_switch", {"switch": 1}, "cmd") is not None
    return _after_apply(bid, cmd, ok)


def _after_apply(bid, cmd, ok):
    with CACHE_LOCK:
        c = CACHE[bid]
        c["last_cmd"] = time.time()
        if ok:
            c["online"], c["misses"], c["last_seen"] = True, 0, time.time()
            c["on"] = cmd.get("on") is not False
            if "brightness" in cmd: c["brightness"] = int(cmd["brightness"])
            if "rgb" in cmd: c["rgb"], c["mode"] = list(cmd["rgb"]), "color"
            if "kelvin" in cmd: c["kelvin"], c["mode"] = int(cmd["kelvin"]), "white"
        if ok:
            try:
                save_remembered()
            except OSError:
                pass
    return ok


def public_bulb(bid):
    b = BULBS[bid]
    with CACHE_LOCK:
        c = dict(CACHE[bid])
    out = {"id": bid, "name": b["name"], "model": b.get("model", ""), "room": b.get("room", "")}
    for k in ("online", "on", "brightness", "rgb", "mode", "kelvin"):
        if k in c:
            out[k] = c[k]

    return out


def diag():
    now = time.time()
    bulbs = []
    for bid, b in BULBS.items():
        with CACHE_LOCK:
            c = dict(CACHE[bid])
        st = STATS[bid]
        bulbs.append({
            "id": bid, "name": b["name"], "ip": b["ip"], "model": b.get("model"),
            "online": c["online"], "misses": c["misses"], "polls": c["polls"],
            "udp_ok": c.get("udp_ok"),
            "show_mode": SHOW.modes.get(bid),
            "rssi": c.get("rssi"),
            "last_seen_ago": round(now - c["last_seen"], 1) if c["last_seen"] else None,
            "offline_spells": c["offline_spells"], "unexpected_changes": c["unexpected"],
            "mqtt_state": c.get("mqtt_state"), "config_state": c.get("config_state"),
            "version": c.get("version"),
            "unsupported": sorted(UNSUPPORTED[bid]),
            "cloud_connected": bool(CLOUD and b["ip"] in CLOUD.connected_ips()),
            "cloud_checkin_ago": (int(now - CLOUD.checkins[b["ip"]]) if CLOUD and b["ip"] in CLOUD.checkins else None),
            "color_source": ("reported over MQTT" if c.get("mqtt_report") else
                             "remembered (bulb can't report color)" if "search_devices" in UNSUPPORTED[bid] else "reported by bulb"),
            "udp": {"sent": st["sent"], "ok": st["ok"], "timeouts": st["timeouts"], "errors": st["errors"],
                    "success_pct": round(100 * st["ok"] / st["sent"], 1) if st["sent"] else None,
                    "avg_ms": round(1000 * st["lat_sum"] / st["ok"]) if st["ok"] else None,
                    "max_ms": round(1000 * st["lat_max"])},
            "last_raw": st["last_raw"],
        })
    return {"uptime_s": int(now - STARTED), "poll_interval": POLL_INTERVAL,
            "cloud": CLOUD.status() if CLOUD else None,
            "discovery": {"ago": round(now - LAST_DISCOVERY["t"]) if LAST_DISCOVERY["t"] else None,
                          "found": LAST_DISCOVERY["found"]},
            "bulbs": bulbs, "events": list(EVENTS)[-200:][::-1]}


# --------------------------------------------------------------------------
# Scenes (static looks, saved to the bulbs) - defined in scenes.json
# --------------------------------------------------------------------------
SCENES_PATH = os.path.join(HERE, "scenes.json")
ACTIVE_SCENE = {"id": None}   # cleared by any other light change


def load_scenes():
    try:
        with open(SCENES_PATH, "r", encoding="utf-8") as f:
            return json.load(f).get("scenes", [])
    except (OSError, ValueError):
        return []


def apply_scene(scene_id):
    scene = next((s for s in load_scenes() if s["id"] == scene_id), None)
    if not scene:
        return None
    jobs = []
    for bid, cmd in scene.get("bulbs", {}).items():
        if bid in BULBS:
            c = dict(cmd)
            if c.get("on") is not False:
                c["on"] = True
            jobs.append((bid, c))
    results = list(POOL.map(lambda j: apply(*j), jobs))
    ACTIVE_SCENE["id"] = scene["id"]
    event("scene", "SCENE", scene["name"])
    return all(results)


# --------------------------------------------------------------------------
# Light shows - run on the server so the phone can sleep.
# Uses the bulbs' temporary "PWM" mode where supported (not saved to the bulb),
# so stopping a show snaps every light back to how it was.
# --------------------------------------------------------------------------
import colorsys
import math
import random

SHOWS = [
    {"id": "wave",    "name": "Color Wave", "desc": "All lights drift through the rainbow together"},
    {"id": "chase",   "name": "Chase",      "desc": "A color travels light to light, then the next color"},
    {"id": "breathe", "name": "Breathe",    "desc": "Slow pulse up and down in one color"},
    {"id": "party",   "name": "Party",      "desc": "Every light a different random color on each beat"},
]
# order the chase travels through the apartment
CHASE_ORDER = ["kitchen", "hallway-1", "desk-lamp", "lower-bunk", "top-bunk"]


def hsv(h, s=1.0, v=1.0):
    r, g, b = colorsys.hsv_to_rgb(h % 1.0, s, v)
    return [int(r * 255), int(g * 255), int(b * 255)]


class ShowRunner:
    def __init__(self):
        self.thread = None
        self.stop_evt = threading.Event()
        self.info = None          # {"id","speed","bulbs","color","started"}
        self.modes = {}           # bulb -> "pwm" (UDP) | "color" (UDP) | "mqtt"
        self.snapshot = {}        # pre-show state, for restoring
        self.mqtt_last = {}       # bulb -> (time, last values) for MQTT rate limiting
        self.sock = None
        self.lock = threading.Lock()
        self.packets = 0
        self.last_sent = {}

    @property
    def running(self):
        return self.thread is not None and self.thread.is_alive()

    # -- sending ------------------------------------------------------------
    def _blast(self, bid, func, param):
        """Fire-and-forget UDP (don't wait for replies - keeps timing tight)."""
        try:
            self.sock.sendto(json.dumps({"func": func, "param": param}).encode(), (BULBS[bid]["ip"], BULB_PORT))
            self.packets += 1
        except OSError:
            pass

    def _drain(self):
        try:
            while True:
                self.sock.recvfrom(4096)
        except (BlockingIOError, OSError):
            pass

    MQTT_MIN_GAP = 0.4    # seconds between MQTT updates to one bulb

    def _mqtt(self, bid, cmd):
        """Rate-limited, change-only MQTT update for shows."""
        now = time.time()
        t, last = self.mqtt_last.get(bid, (0, {}))
        changed = {k: v for k, v in cmd.items() if last.get(k) != v}
        if not changed or now - t < self.MQTT_MIN_GAP:
            return
        mac, items = mqtt_items(bid, changed)
        items = [i for i in items if i["type"] != "switch"]   # stay on, don't toggle
        if items and CLOUD:
            CLOUD.publish(f"wifielement/{mac}/update", items)
            self.packets += 1
            last = dict(last)
            last.update(changed)
            self.mqtt_last[bid] = (now, last)

    def _set(self, bid, rgb, level=1.0):
        """Show a color on one bulb. level 0..1 dims it."""
        if self.modes.get(bid) == "mqtt":
            cmd = {"rgb": list(rgb)}
            if level < 0.999:
                cmd["brightness"] = max(5, int(round(level * 100 / 5)) * 5)
            self._mqtt(bid, cmd)
        elif self.modes.get(bid) == "pwm":
            p = {k: int(round(v / 255 * 100 * level)) for k, v in zip("rgb", rgb)}
            p["w"] = 0
            key = (p["r"], p["g"], p["b"])
            if self.last_sent.get(bid) == key:
                return            # nothing changed - don't spam the bulb
            self.last_sent[bid] = key
            self._blast(bid, "set_device_pwm", p)
        else:
            self._blast(bid, "set_device_color", {"red": rgb[0], "green": rgb[1], "blue": rgb[2]})

    def _set_level_colormode(self, bid, level):
        if self.modes.get(bid) == "mqtt":
            self._mqtt(bid, {"brightness": max(5, int(round(level * 100 / 5)) * 5)})
        elif self.modes.get(bid) == "color":
            self._blast(bid, "set_device_brightness", {"brightness": max(1, int(level * 100))})

    # -- lifecycle ----------------------------------------------------------
    def start(self, show_id, speed=1.0, bulbs=None, color=None):
        if show_id not in {s["id"] for s in SHOWS}:
            return False
        self.stop(restore=False)
        ids = [b for b in (bulbs or list(BULBS)) if b in BULBS]
        if not ids:
            return False
        # Pick each bulb's show channel: fast temporary UDP colors when the bulb answers
        # them, otherwise its MQTT session (a little slower, but it joins in).
        def detect(bid):
            with CACHE_LOCK:
                udp_silent = CACHE[bid].get("udp_ok") is False
            if not udp_silent and "set_device_pwm" not in UNSUPPORTED[bid]:
                with LOCKS[bid]:
                    r = udp_command(bid, "set_device_pwm", {"r": 0, "g": 0, "b": 0, "w": 0}, "show")
                if r is not None:
                    self.modes[bid] = "pwm"
                    return
            if mqtt_connected(bid):
                self.modes[bid] = "mqtt"
            elif "set_device_pwm" in UNSUPPORTED[bid]:
                self.modes[bid] = "color"
            else:
                self.modes[bid] = "pwm"
        with CACHE_LOCK:
            self.snapshot = {b: dict(CACHE[b]) for b in ids}
        list(POOL.map(detect, ids))
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setblocking(False)
        self.stop_evt.clear()
        self.packets = 0
        self.last_sent = {}
        self.mqtt_last = {}
        self.info = {"id": show_id, "speed": max(0.25, min(3.0, float(speed))), "bulbs": ids,
                     "color": color or [255, 140, 20], "started": time.time()}
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        modes = ", ".join(f"{BULBS[b]['name']}={self.modes[b]}" for b in ids)
        event("show", "SHOW START", f"{show_id} x{self.info['speed']} ({modes})")
        return True

    def stop(self, restore=True):
        if not self.running:
            self.info = None
            return False
        self.stop_evt.set()
        self.thread.join(timeout=3)
        ids = self.info["bulbs"] if self.info else []
        sid = self.info["id"] if self.info else "?"
        self.thread, self.info = None, None
        try:
            self.sock.close()
        except OSError:
            pass
        if restore:
            list(POOL.map(self._restore, ids))
        event("show", "SHOW STOP", f"{sid} - {self.packets} packets sent")
        return True

    def _restore(self, bid):
        with CACHE_LOCK:
            c = dict(self.snapshot.get(bid) or CACHE[bid])
            CACHE[bid].update({k: c[k] for k in ("on", "rgb", "kelvin", "mode", "brightness") if k in c})
        if c.get("on") is False:
            apply(bid, {"on": False})
            return
        cmd = {"on": True}
        if c.get("mode") == "color" and c.get("rgb"):
            cmd["rgb"] = c["rgb"]
        elif c.get("kelvin"):
            cmd["kelvin"] = c["kelvin"]
        if c.get("brightness"):
            cmd["brightness"] = c["brightness"]
        apply(bid, cmd)

    def status(self):
        if not self.running:
            return None
        i = dict(self.info)
        i["elapsed"] = int(time.time() - i.pop("started"))
        return i

    # -- the shows ------------------------------------------------------------
    def _run(self):
        info = self.info
        sid, speed, ids = info["id"], info["speed"], info["bulbs"]
        t0 = time.time()
        step = 0
        chase_ids = [b for b in CHASE_ORDER if b in ids] + [b for b in ids if b not in CHASE_ORDER]
        palette = [hsv(h) for h in (0.0, 0.08, 0.15, 0.33, 0.5, 0.62, 0.75, 0.88)]
        party_last = {}
        breathe_colored = False
        while not self.stop_evt.is_set():
            t = time.time() - t0
            if sid == "wave":
                # full rainbow every 20s at 1x
                rgb = hsv(t * speed / 20.0)
                for bid in ids:
                    self._set(bid, rgb)
                tick = 0.1
            elif sid == "chase":
                n = len(chase_ids)
                color = palette[(step // n) % len(palette)]
                self._set(chase_ids[step % n], color)
                step += 1
                tick = 0.6 / speed
            elif sid == "breathe":
                # one in-out breath every 8s at 1x. Eyes see brightness on a curve, so we
                # ease through a perceptual range and convert to PWM duty with gamma 2.2.
                # The floor stays above ~12% duty because the bulbs only take whole
                # percent steps - lower than that the steps become visible jumps.
                wave = 0.5 - 0.5 * math.cos(2 * math.pi * t * speed / 8.0)
                perceived = 0.38 + 0.62 * wave
                level = perceived ** 2.2
                for bid in ids:
                    if self.modes.get(bid) == "pwm":
                        self._set(bid, info["color"], level)
                    elif self.modes.get(bid) == "mqtt":
                        if not breathe_colored:
                            self._mqtt(bid, {"rgb": list(info["color"])})
                            self.mqtt_last[bid] = (0, self.mqtt_last.get(bid, (0, {}))[1])  # allow next send
                        self._set_level_colormode(bid, level)
                    else:
                        if not breathe_colored:
                            self._set(bid, info["color"])
                        self._set_level_colormode(bid, level)
                breathe_colored = True
                tick = 0.07
            elif sid == "party":
                hues = random.sample(range(12), len(ids)) if len(ids) <= 12 else [random.randrange(12) for _ in ids]
                for bid, h in zip(ids, hues):
                    if party_last.get(bid) == h:
                        h = (h + 3) % 12
                    party_last[bid] = h
                    self._set(bid, hsv(h / 12.0))
                tick = 0.55 / speed
            else:
                break
            self._drain()
            self.stop_evt.wait(tick)


SHOW = ShowRunner()

# --------------------------------------------------------------------------
# Sengled-cloud stand-in (HTTP check-in + MQTT broker) - see bulb_cloud.py
# --------------------------------------------------------------------------
CLOUD = None


def ip_to_bulb(ip):
    for bid, b in BULBS.items():
        if b["ip"] == ip:
            return bid
    return None


def device_to_kelvin(v):
    return int(2000 + (max(0, min(100, float(v)))) / 100 * 4500)


def mqtt_status(bid, attrs):
    """Bulbs report their real state over MQTT - use it (this is how W31s can report color)."""
    changes = {}
    for a in attrs:
        t, v = a.get("type"), a.get("value")
        try:
            if t == "switch":
                changes["on"] = str(v) == "1"
            elif t == "brightness":
                changes["brightness"] = int(float(v))
            elif t == "color" and isinstance(v, str) and v.count(":") == 2:
                changes["rgb"] = [int(x) for x in v.split(":")]
            elif t == "colorTemperature":
                changes["kelvin"] = device_to_kelvin(v)
            elif t == "colorMode":
                changes["mode"] = "color" if str(v) == "1" else "white"
            elif t == "deviceRssi":
                r = int(float(v))
                if r < -20:      # the bulb also sends a second, meaningless value (~-12)
                    with CACHE_LOCK:
                        CACHE[bid]["rssi"] = r
        except (TypeError, ValueError):
            pass
    if not changes:
        return
    if SHOW.running and SHOW.info and bid in SHOW.info["bulbs"]:
        return      # show colors aren't the bulb's "real" look - keep the pre-show state
    with CACHE_LOCK:
        c = CACHE[bid]
        diff = {k: v for k, v in changes.items() if c.get(k) != v}
        c.update(changes)
        c["mqtt_report"] = time.time()
    if diff and not SHOW.running:
        event(bid, "MQTT STATE", ", ".join(f"{k}={v}" for k, v in diff.items()))


def start_cloud():
    global CLOUD
    if not CONFIG.get("cloud", True):
        return
    CLOUD = BulbCloud(
        server_ip=local_ip(),
        cert_dir=os.path.join(HERE, "certs"),
        on_event=lambda who, kind, detail: event(who, kind, detail),
        ip_to_bulb=ip_to_bulb,
        log_path_fn=lambda: os.path.join(LOG_DIR, f"mqtt-{_today()}.jsonl"),
        on_status=mqtt_status,
    )
    CLOUD.start()

# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    server_version = "SengledLocal/2.0"

    def log_message(self, fmt, *args):
        pass  # keep the console for bulb events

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

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/bulbs":
            return self.send_json({"bulbs": [public_bulb(b) for b in BULBS], "groups": CONFIG["groups"]})
        if path == "/api/diag":
            return self.send_json(diag())
        if path == "/api/shows":
            return self.send_json({"shows": SHOWS, "running": SHOW.status(), "active_scene": ACTIVE_SCENE["id"],
                                   "scenes": [{"id": x["id"], "name": x["name"], "preview": x.get("preview", [])}
                                              for x in load_scenes()]})
        if path.startswith("/api/bulbs/"):
            bid = path.rsplit("/", 1)[-1]
            if bid not in BULBS:
                return self.send_json({"error": "unknown bulb"}, 404)
            return self.send_json(public_bulb(bid))
        return self.serve_static(path)

    def do_POST(self):
        path = urlparse(self.path).path
        cmd = self.read_json()
        if cmd is None:
            return self.send_json({"error": "bad json"}, 400)
        if path == "/api/shows/start":
            ACTIVE_SCENE["id"] = None
            ok = SHOW.start(cmd.get("show"), cmd.get("speed", 1.0), cmd.get("bulbs"), cmd.get("color"))
            return self.send_json({"ok": ok, "running": SHOW.status()})
        if path == "/api/shows/stop":
            SHOW.stop()
            return self.send_json({"ok": True, "running": None})
        if path.startswith("/api/scenes/"):
            SHOW.stop(restore=False)
            res = apply_scene(path.rsplit("/", 1)[-1])
            if res is None:
                return self.send_json({"error": "unknown scene"}, 404)
            return self.send_json({"ok": res})
        if path.startswith("/api/bulbs/") and path.endswith("/reconnect"):
            bid = path.split("/")[3]
            if bid not in BULBS:
                return self.send_json({"error": "unknown bulb"}, 404)
            return self.send_json(reconnect(bid))
        if path == "/api/discover":
            return self.send_json({"found": discover()})
        if path.startswith("/api/bulbs/") or path.startswith("/api/groups/"):
            ACTIVE_SCENE["id"] = None
            SHOW.stop()   # touching a light ends the show (and restores everything first)
        if path.startswith("/api/bulbs/"):
            bid = path.rsplit("/", 1)[-1]
            if bid not in BULBS:
                return self.send_json({"error": "unknown bulb"}, 404)
            return self.send_json({"ok": apply(bid, cmd)})
        if path.startswith("/api/groups/"):
            gid = path.rsplit("/", 1)[-1]
            if gid == "all":
                ids = list(BULBS)
            else:
                grp = next((g for g in CONFIG["groups"] if g["id"] == gid), None)
                if not grp:
                    return self.send_json({"error": "unknown group"}, 404)
                ids = [i for i in grp["bulbs"] if i in BULBS]
            results = list(POOL.map(lambda i: apply(i, cmd), ids))
            return self.send_json({"ok": all(results), "results": dict(zip(ids, results))})
        if path == "/api/mark":
            note = (cmd or {}).get("note", "user saw something")
            event("you", "NOTE", note)
            return self.send_json({"ok": True})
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
    ip = local_ip()
    print(f"Sengled Lights running")
    print(f"  App:         http://{ip}:{port}")
    print(f"  Diagnostics: http://{ip}:{port}/diag.html")
    print(f"  Logs:        {LOG_DIR}")
    print("-" * 60)
    load_remembered()
    prune_logs()
    start_cloud()
    if CLOUD:
        st = CLOUD.status()
        print(f"  Bulb cloud:  HTTP :57542 {'ok' if st['http'] else 'FAILED'} | "
              f"MQTT :8883 {'ok' if st['mqtt'] else 'OFF - ' + str(st['mqtt_error'])}")
        print(f"  Pair bulbs with: run_wizard.bat --http-server-ip {ip} --broker-ip {ip}")
    threading.Thread(target=poller, daemon=True).start()
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopped.")


if __name__ == "__main__":
    main()
