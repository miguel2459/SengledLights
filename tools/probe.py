"""
Ask bulbs which "get" commands their firmware supports.
Run from the project folder:   python tools\\probe.py
Saves results to logs\\probe.json (and prints a summary).
Only sends read-only "get" style commands - it won't change the lights.
"""
import json, os, socket, time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
cfg = json.load(open(os.path.join(ROOT, "server", "bulbs.json"), encoding="utf-8"))

FUNCS = [
    "search_devices", "get_device_brightness", "get_led_color", "get_device_mode",
    "get_color_mode", "get_device_color", "get_device_rgb", "get_device_colortemp",
    "get_device_switch", "get_device_state", "get_device_status", "get_device_info",
    "get_software_version", "get_device_mac", "get_dimmer_info", "get_device_adc",
    "get_factory_mode", "get_device_attr", "get_device_attributes",
]

def ask(ip, func):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(1.5)
        try:
            s.sendto(json.dumps({"func": func, "param": {}}).encode(), (ip, 9080))
            data, _ = s.recvfrom(4096)
            return data.decode("utf-8", "replace")
        except socket.timeout:
            return None

out = {}
for b in cfg["bulbs"]:
    print(f"\n== {b['name']} ({b['ip']}, {b.get('model')})")
    out[b["id"]] = {}
    for f in FUNCS:
        raw = ask(b["ip"], f)
        out[b["id"]][f] = raw
        tag = "timeout" if raw is None else ("NOT SUPPORTED" if "function not find" in raw else "ok")
        print(f"  {f:<24} {tag}")
        time.sleep(0.15)

os.makedirs(os.path.join(ROOT, "logs"), exist_ok=True)
path = os.path.join(ROOT, "logs", "probe.json")
json.dump(out, open(path, "w", encoding="utf-8"), indent=1)
print(f"\nSaved {path}")
