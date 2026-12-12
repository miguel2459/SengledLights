"""
Stand-in for the Sengled cloud, so bulbs that look for it at startup find it.

Sengled bulbs, when they boot, call two HTTP endpoints (accessCloud and
jbalancer) and then connect to an MQTT broker over TLS. When those are missing
the bulbs keep retrying, and some freeze, blink or stay unreachable after a
power cut. This module provides both, using only the Python standard library:

  HTTP  :57542   /life2/device/accessCloud.json  and  /jbalancer/new/bimqtt
  MQTT  :8883    minimal MQTT 3.1.1 broker over TLS 1.2

Bulbs are pointed here by pairing them with
  run_wizard.bat --http-server-ip <server-ip> --broker-ip <server-ip>

Based on the protocol work in SengledTools (github.com/HamzaETTH/SengledTools).
"""

import json
import os
import socket
import ssl
import struct
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

HTTP_PORT = 57542
MQTT_PORT = 8883


class BulbCloud:
    def __init__(self, server_ip, cert_dir, on_event, ip_to_bulb, log_path_fn, on_status=None):
        self.server_ip = server_ip
        self.cert_dir = cert_dir
        self.on_event = on_event            # on_event(bulb_id_or_label, kind, detail)
        self.ip_to_bulb = ip_to_bulb        # fn(ip) -> bulb id or None
        self.log_path_fn = log_path_fn      # fn() -> path of today's mqtt log
        self.on_status = on_status          # fn(bulb_id, list_of_attr_dicts)
        self.clients = {}                   # ip -> {"client_id","since","last","msgs"}
        self.subs = {}                      # sock -> set(topic filters)
        self.retained = {}
        self.lock = threading.Lock()
        self.http_ok = False
        self.mqtt_ok = False
        self.mqtt_error = None
        self.checkins = {}                  # ip -> last http check-in time
        self.pair_hits = {}                 # for the pairing wizard's /status check

    # ------------------------------------------------------------------ helpers
    def _who(self, ip):
        return self.ip_to_bulb(ip) or ip

    def _log(self, entry):
        try:
            with open(self.log_path_fn(), "a", encoding="utf-8") as f:
                f.write(json.dumps(entry) + "\n")
        except OSError:
            pass

    def status(self):
        now = time.time()
        with self.lock:
            clients = {ip: {"bulb": self.ip_to_bulb(ip), "client_id": c["client_id"],
                            "connected_s": int(now - c["since"]), "msgs": c["msgs"],
                            "last_msg_ago": int(now - c["last"]) if c["last"] else None}
                       for ip, c in self.clients.items()}
        return {"http": self.http_ok, "mqtt": self.mqtt_ok, "mqtt_error": self.mqtt_error,
                "server_ip": self.server_ip, "clients": clients,
                "checkins": {ip: int(now - t) for ip, t in self.checkins.items()}}

    def client_mac(self, ip):
        """The MAC a bulb uses in its MQTT client id ("E8:DB:..@wifielement")."""
        with self.lock:
            cid = (self.clients.get(ip) or {}).get("client_id", "")
        return cid.split("@")[0] if "@" in cid else None

    def connected_ips(self):
        with self.lock:
            return set(self.clients)

    # ------------------------------------------------------------------ start
    def start(self):
        self._start_http()
        self._start_mqtt()

    # ------------------------------------------------------------------ HTTP
    def _start_http(self):
        outer = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _json(self, obj):
                body = json.dumps(obj).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _handle(self):
                ip = self.client_address[0]
                # W12 bulbs send the full URL ("GET http://host:port/path"), W31s just "/path"
                path = urlparse(self.path).path or "/"
                n = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(n).decode("utf-8", "replace") if n > 0 else ""
                outer._log({"t": round(time.time(), 3), "type": "http", "ip": ip,
                            "method": self.command, "path": path, "body": body[:500]})
                if path == "/status":     # lets SengledTools' wizard confirm a pairing
                    h = outer.pair_hits
                    both = h.get("access") is not None and h.get("access") == h.get("bimqtt")
                    return self._json({"last_client_ip": h.get("access") if both else h.get("last"),
                                       "hit_both_points": both})
                if path == "/reset":
                    outer.pair_hits = {}
                    return self._json({"reset": "success"})
                if path == "/life2/device/accessCloud.json":
                    if self.command in ("POST", "PUT"):
                        outer.pair_hits.update({"access": ip, "last": ip})
                    outer.checkins[ip] = time.time()
                    outer.on_event(outer._who(ip), "CLOUD CHECK-IN", "accessCloud")
                    return self._json({"messageCode": "200", "info": "OK", "description": "OK", "success": True})
                if path == "/jbalancer/new/bimqtt":
                    if self.command in ("GET", "POST"):
                        outer.pair_hits.update({"bimqtt": ip, "last": ip})
                    outer.checkins[ip] = time.time()
                    outer.on_event(outer._who(ip), "CLOUD CHECK-IN", f"asked for broker -> {outer.server_ip}:{MQTT_PORT}")
                    return self._json({"protocal": "mqtt", "host": outer.server_ip, "port": MQTT_PORT})
                outer.on_event(outer._who(ip), "CLOUD UNKNOWN", f"{self.command} {self.path[:80]}")
                self.send_response(404)
                self.end_headers()

            do_GET = do_POST = do_PUT = _handle

        try:
            srv = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), H)
        except OSError as e:
            self.on_event("cloud", "HTTP FAILED", f"port {HTTP_PORT}: {e}")
            return
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.http_ok = True

    # ------------------------------------------------------------------ TLS
    def _ensure_cert(self):
        os.makedirs(self.cert_dir, exist_ok=True)
        crt = os.path.join(self.cert_dir, "server.crt")
        key = os.path.join(self.cert_dir, "server.key")
        if os.path.exists(crt) and os.path.exists(key):
            return crt, key
        # 1) openssl command line (Termux: pkg install openssl-tool)
        try:
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                            "-keyout", key, "-out", crt, "-days", "3650",
                            "-subj", "/CN=sengled-local"],
                           check=True, capture_output=True, timeout=120)
            return crt, key
        except (OSError, subprocess.SubprocessError):
            pass
        # 2) python cryptography package
        try:
            from datetime import datetime, timedelta
            from cryptography import x509
            from cryptography.x509.oid import NameOID
            from cryptography.hazmat.primitives import hashes, serialization
            from cryptography.hazmat.primitives.asymmetric import rsa
            k = rsa.generate_private_key(public_exponent=65537, key_size=2048)
            name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "sengled-local")])
            cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
                    .public_key(k.public_key()).serial_number(x509.random_serial_number())
                    .not_valid_before(datetime.utcnow() - timedelta(days=1))
                    .not_valid_after(datetime.utcnow() + timedelta(days=3650))
                    .sign(k, hashes.SHA256()))
            with open(key, "wb") as f:
                f.write(k.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL,
                                        serialization.NoEncryption()))
            with open(crt, "wb") as f:
                f.write(cert.public_bytes(serialization.Encoding.PEM))
            return crt, key
        except Exception:
            return None, None

    def _ssl_context(self, crt, key):
        # Matches what the bulbs' AWS IoT / mbedTLS stack accepts (see SengledTools)
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(crt, key)
        ctx.verify_mode = ssl.CERT_NONE
        try:
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.maximum_version = ssl.TLSVersion.TLSv1_2
        except (AttributeError, ValueError):
            pass
        try:
            ctx.set_ciphers("DEFAULT:@SECLEVEL=0:ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384:"
                            "ECDHE-RSA-AES128-SHA256:ECDHE-RSA-AES256-SHA384:AES128-GCM-SHA256:"
                            "AES256-GCM-SHA384:AES128-SHA256:AES256-SHA256:AES128-SHA:AES256-SHA")
        except ssl.SSLError:
            try:
                ctx.set_ciphers("DEFAULT@SECLEVEL=0")
            except ssl.SSLError:
                pass
        try:
            ctx.set_ecdh_curve("prime256v1")
        except (AttributeError, ValueError, ssl.SSLError):
            pass
        try:
            ctx.set_alpn_protocols(["x-amzn-mqtt-ca", "mqtt"])
        except (NotImplementedError, AttributeError):
            pass
        return ctx

    # ------------------------------------------------------------------ MQTT
    def _start_mqtt(self):
        crt, key = self._ensure_cert()
        if not crt:
            self.mqtt_error = "no TLS certificate (install openssl: pkg install openssl-tool)"
            self.on_event("cloud", "MQTT DISABLED", self.mqtt_error)
            return
        try:
            self.ctx = self._ssl_context(crt, key)
            ls = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            ls.bind(("0.0.0.0", MQTT_PORT))
            ls.listen(16)
        except (OSError, ssl.SSLError) as e:
            self.mqtt_error = str(e)
            self.on_event("cloud", "MQTT FAILED", str(e))
            return
        self.mqtt_ok = True
        threading.Thread(target=self._accept_loop, args=(ls,), daemon=True).start()

    def _accept_loop(self, ls):
        while True:
            try:
                raw, addr = ls.accept()
            except OSError:
                time.sleep(1)
                continue
            threading.Thread(target=self._client, args=(raw, addr[0]), daemon=True).start()

    @staticmethod
    def _recv_exact(s, n):
        buf = b""
        while len(buf) < n:
            chunk = s.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("closed")
            buf += chunk
        return buf

    def _read_packet(self, s):
        b1 = self._recv_exact(s, 1)[0]
        mult, length = 1, 0
        for _ in range(4):
            d = self._recv_exact(s, 1)[0]
            length += (d & 0x7F) * mult
            if not d & 0x80:
                break
            mult *= 128
        body = self._recv_exact(s, length) if length else b""
        return b1 >> 4, b1 & 0x0F, body

    @staticmethod
    def _enc_len(n):
        out = bytearray()
        while True:
            d = n % 128
            n //= 128
            if n:
                d |= 0x80
            out.append(d)
            if not n:
                return bytes(out)

    @staticmethod
    def _str(body, i):
        n = struct.unpack("!H", body[i:i + 2])[0]
        return body[i + 2:i + 2 + n].decode("utf-8", "replace"), i + 2 + n

    @staticmethod
    def _match(filt, topic):
        f, t = filt.split("/"), topic.split("/")
        for i, part in enumerate(f):
            if part == "#":
                return True
            if i >= len(t) or (part != "+" and part != t[i]):
                return False
        return len(f) == len(t)

    def _send_publish(self, s, topic, payload):
        tb = topic.encode()
        var = struct.pack("!H", len(tb)) + tb + payload
        s.sendall(bytes([0x30]) + self._enc_len(len(var)) + var)

    def publish(self, topic, payload):
        """Publish to every subscriber of a matching filter (QoS 0)."""
        if isinstance(payload, (dict, list)):
            payload = json.dumps(payload)
        if isinstance(payload, str):
            payload = payload.encode()
        with self.lock:
            targets = [s for s, filts in self.subs.items() if any(self._match(f, topic) for f in filts)]
        for s in targets:
            try:
                self._send_publish(s, topic, payload)
            except OSError:
                pass
        return len(targets)

    def _client(self, raw, ip):
        who = self._who(ip)
        try:
            raw.settimeout(30)
            s = self.ctx.wrap_socket(raw, server_side=True)
        except (ssl.SSLError, OSError) as e:
            self.on_event(who, "MQTT TLS FAILED", str(e)[:120])
            try:
                raw.close()
            except OSError:
                pass
            return
        client_id = "?"
        try:
            ptype, flags, body = self._read_packet(s)
            if ptype != 1:
                raise ConnectionError("first packet was not CONNECT")
            proto, i = self._str(body, 0)
            level, cflags = body[i], body[i + 1]
            keepalive = struct.unpack("!H", body[i + 2:i + 4])[0]
            client_id, _ = self._str(body, i + 4)
            s.sendall(b"\x20\x02\x00\x00")           # CONNACK accepted
            s.settimeout(max(30, keepalive * 1.5) if keepalive else None)
            with self.lock:
                old = self.clients.get(ip)
                self.clients[ip] = {"client_id": client_id, "since": time.time(), "last": None,
                                    "msgs": 0, "sock": s}
                self.subs[s] = set()
            self.on_event(who, "MQTT CONNECTED", f"client {client_id}, keepalive {keepalive}s"
                          + (" (replaced old session)" if old else ""))
            self._log({"t": round(time.time(), 3), "type": "connect", "ip": ip, "client_id": client_id,
                       "keepalive": keepalive})
            while True:
                ptype, flags, body = self._read_packet(s)
                if ptype == 3:                       # PUBLISH
                    qos = (flags >> 1) & 3
                    topic, i = self._str(body, 0)
                    pid = None
                    if qos:
                        pid = body[i:i + 2]
                        i += 2
                    payload = body[i:]
                    if qos == 1:
                        s.sendall(b"\x40\x02" + pid)
                    elif qos == 2:
                        s.sendall(b"\x50\x02" + pid)
                    if flags & 1:
                        self.retained[topic] = payload
                    with self.lock:
                        c = self.clients.get(ip)
                        if c:
                            c["msgs"] += 1
                            c["last"] = time.time()
                    text = payload.decode("utf-8", "replace")
                    if '"deviceRssi"' not in text:   # signal reports arrive every few seconds - don't log them
                      self._log({"t": round(time.time(), 3), "type": "publish", "ip": ip, "topic": topic,
                                 "qos": qos, "payload": text[:2000]})
                    self._maybe_status(ip, text)
                    self.publish(topic, payload)
                elif ptype == 6:                     # PUBREL -> PUBCOMP
                    s.sendall(b"\x70\x02" + body[:2])
                elif ptype == 8:                     # SUBSCRIBE
                    pid, i, granted = body[:2], 2, []
                    while i < len(body):
                        filt, i = self._str(body, i)
                        q = body[i]
                        i += 1
                        with self.lock:
                            self.subs.setdefault(s, set()).add(filt)
                        granted.append(min(q, 1))
                        self._log({"t": round(time.time(), 3), "type": "subscribe", "ip": ip, "filter": filt})
                    s.sendall(bytes([0x90]) + self._enc_len(2 + len(granted)) + pid + bytes(granted))
                    for t, p in list(self.retained.items()):
                        if any(self._match(f, t) for f in self.subs.get(s, ())):
                            self._send_publish(s, t, p)
                elif ptype == 10:                    # UNSUBSCRIBE
                    s.sendall(b"\xb0\x02" + body[:2])
                elif ptype == 12:                    # PINGREQ
                    s.sendall(b"\xd0\x00")
                elif ptype == 14:                    # DISCONNECT
                    break
        except (ConnectionError, OSError, ssl.SSLError, IndexError, struct.error) as e:
            reason = str(e)[:80] or type(e).__name__
        else:
            reason = "client disconnected"
        finally:
            replaced = False
            with self.lock:
                cur = self.clients.get(ip)
                if cur and cur.get("sock") is s:
                    del self.clients[ip]
                elif cur:
                    replaced = True
                self.subs.pop(s, None)
            try:
                s.close()
            except (OSError, UnboundLocalError):
                pass
        if not replaced:
            self.on_event(who, "MQTT DISCONNECTED", reason)

    def _maybe_status(self, ip, text):
        """Sengled bulbs report attributes as a JSON list of {"type":..,"value":..}."""
        if not self.on_status:
            return
        try:
            data = json.loads(text)
        except ValueError:
            return
        if isinstance(data, dict):
            data = [data]
        if isinstance(data, list) and data and all(isinstance(x, dict) and "type" in x for x in data):
            bid = self.ip_to_bulb(ip)
            if bid:
                try:
                    self.on_status(bid, data)
                except Exception:
                    pass
