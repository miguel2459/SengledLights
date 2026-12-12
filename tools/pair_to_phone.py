"""
Pair (or re-pair) a Sengled bulb so it checks in with the lights server on the
Android phone instead of this PC.

  Double-click tools\\pair_to_phone.bat   (or: python tools\\pair_to_phone.py)

It runs the normal SengledTools wizard with --http-server-ip / --broker-ip set to
the phone, and relays the wizard's "did the bulb check in?" question to the phone,
so the wizard can confirm the pairing like before.
"""
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
from urllib.request import Request, urlopen

PHONE_IP = "192.168.1.200"
PORT = 57542
HERE = os.path.dirname(os.path.abspath(__file__))
TOOLS = os.path.join(HERE, "SengledTools")


class Relay(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _forward(self):
        u = urlparse(self.path)          # W12 bulbs send absolute URLs
        path = u.path or "/"
        rel = path + (("?" + u.query) if u.query else "")
        n = int(self.headers.get("Content-Length") or 0)
        data = self.rfile.read(n) if n > 0 else None
        if path not in ("/status", "/reset"):
            # A bulb called the PC instead of the phone - pass it through to the phone
            print(f"\n  [relay] bulb {self.client_address[0]} called THIS PC: {self.command} {path} -> forwarding to phone\n")
        try:
            req = Request(f"http://{PHONE_IP}:{PORT}{rel}", data=data, method=self.command,
                          headers={"Content-Type": self.headers.get("Content-Type", "application/json")})
            with urlopen(req, timeout=3) as r:
                body = r.read()
        except OSError:
            if path not in ("/status", "/reset"):
                self.send_error(502)
                return
            # PC is probably still on the bulb's Wi-Fi - report "not yet"
            body = json.dumps({"last_client_ip": None, "hit_both_points": False}).encode()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except OSError:
            pass   # the wizard gave up waiting and closed the connection - harmless

    do_GET = do_POST = do_PUT = _forward


def main():
    # 1) make sure the phone's bulb-cloud is up
    try:
        with urlopen(f"http://{PHONE_IP}:{PORT}/reset", timeout=3) as r:
            r.read()
        print(f"Phone server found at {PHONE_IP} - ready to pair.\n")
    except OSError:
        print(f"Can't reach the phone server at http://{PHONE_IP}:{PORT}")
        print("Make sure the phone is on, on Wi-Fi, and running the latest server")
        print("(in Termux: bash SengledLights/tools/android/update.sh).")
        input("\nPress Enter to close...")
        return 1

    # 2) local relay so the wizard can check pairing progress on the phone
    try:
        srv = ThreadingHTTPServer(("0.0.0.0", PORT), Relay)
    except OSError:
        print(f"Port {PORT} is busy on this PC - close any other SengledTools window and try again.")
        input("\nPress Enter to close...")
        return 1
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    # 3) run the wizard pointed at the phone
    print("Starting the SengledTools wizard. Same steps as before:")
    print("  - check it says Local IP address: 192.168.1.58 (home Wi-Fi)")
    print("  - reset the bulb (5+ flicks), join its Sengled_Wi-Fi Bulb network, press Enter")
    print("  - answer N to flashing\n")
    code = subprocess.call(
        ["cmd", "/c", "run_wizard.bat", "--http-server-ip", PHONE_IP, "--broker-ip", PHONE_IP],
        cwd=TOOLS,
    )
    srv.shutdown()
    input("\nDone. Press Enter to close...")
    return code


if __name__ == "__main__":
    sys.exit(main())
