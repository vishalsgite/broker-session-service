"""Separate, market-data-only process for the future Sentinel consumer contract."""
import base64
import datetime
import hashlib
import http.server
import json
import os
import select
import signal
import socket
import struct
import threading
import time
import urllib.parse
import uuid

from fixture_protocol import frame, read_frame, request

BSS = os.environ["BSS_URL"]
BROKER = urllib.parse.urlsplit(os.environ["BROKER_URL"])
AUTH = os.environ["CONSUMER_TOKEN"]
INSTANCE = {"instanceId": str(uuid.uuid4())}
EXPECTED_SCOPE = {"owner": "fixture-owner", "provider": "KITE", "account": "FIX123", "application": "fixture-app"}
DESIRED = {220161}
stop = threading.Event()
mutex = threading.Lock()
state = {}


def bss(path, method="GET", data=None):
    return request(BSS, "/internal/v1/kite" + path, method=method, token=AUTH, data=data, timeout=1.2)


class Socket:
    def __init__(self, credential):
        self.socket = socket.create_connection((BROKER.hostname, BROKER.port), timeout=2)
        query = urllib.parse.urlencode({"api_key": credential["apiKey"], "access_token": credential["accessToken"]})
        key = base64.b64encode(os.urandom(16)).decode()
        try:
            self.socket.sendall((f"GET /?{query} HTTP/1.1\r\nHost: {BROKER.netloc}\r\nUpgrade: websocket\r\n"
                                 f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
                                 "Sec-WebSocket-Protocol: binary\r\n\r\n").encode())
            headers = bytearray()
            while not headers.endswith(b"\r\n\r\n"):
                byte = self.socket.recv(1)
                if not byte or len(headers) > 4096:
                    raise OSError("Fixture broker handshake outcome unknown")
                headers.extend(byte)
            response = bytes(headers).split(b"\r\n")
            status_line = response[0].split(b" ", 2)
            if len(status_line) < 2 or status_line[0] != b"HTTP/1.1" or not status_line[1].isdigit():
                raise OSError("Fixture broker handshake outcome unknown")
            if status_line[1] != b"101":
                raise ValueError("Fixture broker refused handshake")
            accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
            fields = dict((name.lower(), value.strip()) for name, _, value in
                          (line.partition(b":") for line in response[1:] if b":" in line))
            if fields.get(b"sec-websocket-accept") != accept:
                raise OSError("Fixture broker handshake outcome unknown")
        except (OSError, ValueError):
            self.socket.close()
            raise
        self.subscriptions = set()

    def change(self, desired):
        for action, tokens in (("subscribe", desired - self.subscriptions), ("unsubscribe", self.subscriptions - desired)):
            if tokens:
                self.socket.sendall(frame(1, json.dumps({"a": action, "v": sorted(tokens)}).encode(), masked=True))
        self.subscriptions = desired

    def receive(self, timeout):
        if not select.select([self.socket], [], [], timeout)[0]:
            return None
        opcode, payload = read_frame(self.socket.recv)
        if opcode == 9:
            self.socket.sendall(frame(10, payload, masked=True))
        return opcode, payload

    def close(self):
        try:
            self.socket.sendall(frame(8, struct.pack("!H", 1000), masked=True))
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                received = self.receive(0.15)
                if received and received[0] == 8:
                    return True
        except (OSError, EOFError):
            pass
        finally:
            self.socket.close()
        return False


def eligible(version, contacted_at):
    if not version or not version["usable"] or version["state"] not in {"ACTIVE", "DEGRADED"}:
        return False
    now = datetime.datetime.now(datetime.timezone.utc)
    expires = datetime.datetime.fromisoformat(version["expiresAt"])
    validated = datetime.datetime.fromisoformat(version["validatedAt"])
    usable_until = datetime.datetime.fromisoformat(version["usableUntil"])
    return (now < min(expires, usable_until, validated + datetime.timedelta(seconds=15))
            and time.monotonic() < contacted_at + 6)


def valid(body):
    return (body["consumerId"] == "sentinel" and body["socketSlots"] == 1
            and body["session"]["scope"] == EXPECTED_SCOPE)


def main():
    remote = None
    version = None
    credential = None
    contacted_at = -100.0
    last_poll = -100.0
    allocation = False
    fenced = False
    connected_generation = None
    binary_quotes = 0
    while not stop.is_set():
        if time.monotonic() - last_poll >= 0.45:
            last_poll = time.monotonic()
            try:
                code, body, _ = bss("/status")
                if code in {401, 403} or code == 200 and not valid(body):
                    credential = None
                elif code == 200:
                    latest = body["session"]
                    if version is None or (latest["generation"] >= version["generation"]
                                           and latest["revision"] >= version["revision"]):
                        if version is None or latest["generation"] != version["generation"] or not latest["usable"]:
                            credential = None
                        version = latest
                        contacted_at = time.monotonic()
                        if credential is None and eligible(version, contacted_at):
                            code, received, _ = bss("/credentials?generation=" + str(version["generation"]))
                            if (code == 200 and valid(received["status"]) and received["apiKey"] == "fixture-api-key"
                                    and received["status"]["session"]["generation"] == version["generation"]):
                                credential = received
            except (OSError, ValueError):
                pass

        usable = credential is not None and eligible(version, contacted_at)
        if remote is not None and (not usable or connected_generation != version["generation"]):
            fenced = not remote.close()
            remote = None
        if usable and remote is None and not fenced:
            try:
                if not allocation:
                    code, grant, _ = bss("/socket-owner", "POST", INSTANCE)
                    allocation = (code == 200 and grant["slots"] == 1 and grant["consumerId"] == "sentinel"
                                  and grant["instanceId"] == INSTANCE["instanceId"])
                if allocation:
                    remote = Socket(credential)
                    connected_generation = version["generation"]
            except ValueError:
                # A complete non-101 response confirms the fixture peer declined the upgrade.
                remote = None
            except OSError:
                fenced = allocation
                remote = None

        with mutex:
            desired = set(DESIRED)
            state.update({"generation": version["generation"] if version else 0, "usable": usable,
                          "connected": remote is not None, "socketFenced": fenced,
                          "binaryQuotes": binary_quotes, "desired": sorted(desired)})

        if remote is None:
            stop.wait(0.10)
        else:
            try:
                remote.change(desired)
                received = remote.receive(0.10)
                if received and received[0] == 2 and len(received[1]) > 1:
                    binary_quotes += 1
                if received and received[0] == 8:
                    remote.socket.sendall(frame(8, struct.pack("!H", 1000), masked=True))
                    remote.socket.close()
                    remote = None
            except (EOFError, OSError):
                remote.socket.close()
                remote = None
                fenced = True

    if remote is not None:
        fenced = not remote.close()
    if allocation and not fenced:
        try:
            bss("/socket-owner/release", "POST", INSTANCE)
        except OSError:
            pass


class Control(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, value):
        data = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path != "/status":
            self.send_error(404)
            return
        with mutex:
            self.reply(dict(state))

    def do_POST(self):
        if self.path not in {"/subscribe", "/unsubscribe"}:
            self.send_error(404)
            return
        values = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with mutex:
            if self.path == "/subscribe":
                DESIRED.update(values)
            else:
                DESIRED.difference_update(values)
        self.reply({"ok": True})


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    server = http.server.ThreadingHTTPServer(("0.0.0.0", 8098), Control)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    main()
