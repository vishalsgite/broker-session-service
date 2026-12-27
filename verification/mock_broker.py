"""Isolated, stateful Kite wire fixture. Requests and errors are counted without recording credentials."""
import base64
import collections
import datetime
import hashlib
import hmac
import http.server
import json
import os
import re
import select
import socket
import struct
import threading
import time
import urllib.parse
import uuid

from fixture_protocol import frame, read_frame

API_KEY = "fixture-api-key"
API_SECRET = "fixture-api-secret"
ACCOUNT = "FIX123"
lock = threading.RLock()
counts = collections.Counter()
tokens = {}
spent = set()
connections = {}
events = []
faults = {}
high_water = 0
recovery = os.environ.get("BSS_RECOVERY_FIXTURE") == "1"
gates = {}
next_upgrade = None


def event(kind, **details):
    with lock:
        events.append({"event": kind, **details})
        counts[kind] += 1


class Peer:
    def __init__(self, connection_id, socket_, broker_generation):
        self.id = connection_id
        self.socket = socket_
        self.generation = broker_generation
        self.tokens = set()
        self.send_lock = threading.Lock()
        self.silent = False
        self.reset = False
        self.close_gate = None

    def send(self, opcode, payload=b""):
        with self.send_lock:
            self.socket.sendall(frame(opcode, payload))


class Broker(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    rbufsize = 0

    def log_message(self, *args):
        pass

    def reply(self, code, data=None, *, kind=None):
        if kind:
            payload = {"status": "error", "error_type": kind, "message": "fixture broker diagnostic suppress-me"}
        elif code == 200:
            payload = data
        else:
            payload = {"status": "error"}
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def ok(self, data):
        self.reply(200, {"status": "success", "data": data})

    def read_body(self):
        return self.rfile.read(int(self.headers.get("Content-Length", "0")))

    def authorized_token(self):
        header = self.headers.get("Authorization", "")
        prefix = "token " + API_KEY + ":"
        return header[len(prefix):] if header.startswith(prefix) else ""

    def active_sequence(self, token):
        with lock:
            return tokens.get(token)

    def fault(self, key):
        with lock:
            return faults.get(key, "ok")

    def do_POST(self):
        if self.path == "/session/token":
            self.exchange()
        elif self.path == "/control":
            self.control(json.loads(self.read_body()))
        else:
            self.prohibited()

    def do_DELETE(self):
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path != "/session/token":
            self.prohibited()
            return
        query = urllib.parse.parse_qs(parsed.query)
        token = query.get("access_token", [""])[0]
        event("revoke")
        if query.get("api_key") != [API_KEY] or not token:
            self.reply(400, kind="InputException")
            return
        mode = self.fault("revoke")
        if mode == "rejected":
            self.reply(400, kind="InputException")
            return
        with lock:
            sequence = tokens.pop(token, None)
        if mode == "drop":
            self.drop()
        elif sequence is None:
            self.reply(403, kind="TokenException")
        else:
            self.ok(True)

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        match parsed.path:
            case "/":
                self.websocket(urllib.parse.parse_qs(parsed.query))
            case "/connect/login":
                self.login(urllib.parse.parse_qs(parsed.query))
            case "/user/profile":
                self.profile()
            case "/control/state":
                with lock:
                    snapshot = {"counts": dict(counts), "maxOpenSockets": high_water, "events": list(events),
                                "sockets": [{"id": p.id, "brokerGeneration": p.generation,
                                             "subscriptions": sorted(p.tokens)} for p in connections.values()]}
                self.reply(200, snapshot)
            case "/instruments":
                event("instruments")
                csv = ("instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,"
                       "lot_size,instrument_type,segment,exchange\n"
                       "421633,1647,TESTEQ,Fixture Equity,0,,0,0.05,1,EQ,NSE,NSE\n"
                       "256265,1001,NIFTY 50,Fixture Nifty,0,,0,0.05,1,EQ,INDICES,NSE\n"
                       "260105,1016,NIFTY BANK,Fixture Bank Nifty,0,,0,0.05,1,EQ,INDICES,NSE\n"
                       + "".join(f"{(60000 + i) * 256 + 1},{60000 + i},FIX{i},Fixture {i},0,,0,0.05,1,EQ,NSE,NSE\n"
                                 for i in range(29_997))).encode()
                if recovery:
                    csv += ("264969,1035,INDIA VIX,Fixture Vix,0,,0,0.05,1,EQ,INDICES,NSE\n"
                            "910002,3554,NIFTY30DEC125CE,NIFTY,0,2030-12-26,125,0.05,65,CE,NFO-OPT,NFO\n"
                            "910082,3555,NIFTY30DECFUT,NIFTY,0,2030-12-26,,0.05,65,FUT,NFO-FUT,NFO\n").encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/csv")
                self.send_header("Content-Length", str(len(csv)))
                self.end_headers()
                self.wfile.write(csv)
            case _:
                if parsed.path.startswith("/instruments/historical/"):
                    self.history(parsed)
                else:
                    self.prohibited()

    def login(self, query):
        assert query.get("v") == ["3"] and query.get("api_key") == [API_KEY]
        redirect = urllib.parse.parse_qs(query["redirect_params"][0])
        callback = {"bss_intent": redirect["bss_intent"][0], "status": "success", "action": "login",
                    "request_token": "fixture-request-" + uuid.uuid4().hex}
        event("manual_login_simulated")
        # Model the documented redirect_params echo without loading a real login page.
        self.reply(200, {"callbackQuery": urllib.parse.urlencode(callback)})

    def exchange(self):
        query = urllib.parse.parse_qs(self.read_body().decode())
        request = query.get("request_token", [""])[0]
        checksum = hashlib.sha256((API_KEY + request + API_SECRET).encode()).hexdigest()
        mode = self.fault("exchange")
        with lock:
            event("exchange", scenario=mode)
            sequence = counts["exchange"]
            if query.get("api_key") != [API_KEY] or not re.fullmatch("(?:fixture-request-)?[a-f0-9]{32}", request) or not hmac.compare_digest(
                    query.get("checksum", [""])[0], checksum):
                self.reply(400, kind="InputException")
                return
            if request in spent:
                event("broker_replay")
                self.reply(403, kind="TokenException")
                return
            spent.add(request)
            if mode == "rejected":
                self.reply(403, kind="TokenException")
                return
            token = "fixture-access-" + uuid.uuid4().hex
            tokens.clear()
            tokens[token] = sequence
        if mode == "drop":
            self.drop()
            return
        if mode == "slow":
            time.sleep(0.4)
        self.ok({"api_key": "wrong-fixture-key" if mode == "wrong-app" else API_KEY,
                 "user_id": "BAD123" if mode == "wrong-account" else ACCOUNT,
                 "broker": "ZERODHA", "access_token": token})

    def profile(self):
        mode = self.fault("profile")
        sequence = self.active_sequence(self.authorized_token())
        event("profile", scenario=mode, brokerGeneration=sequence)
        if mode == "network":
            self.drop()
        elif mode == "timeout":
            time.sleep(1.25)
            self.ok({"user_id": ACCOUNT, "broker": "ZERODHA"})
        elif mode == "rate":
            self.reply(429, kind="GeneralException")
        elif mode == "server":
            self.reply(503, kind="TokenException")
        elif mode == "plain-403":
            self.reply(403, kind="UserException")
        elif mode == "slow-invalid":
            time.sleep(0.65)
            self.reply(403, kind="TokenException")
        elif mode == "invalid" or sequence is None:
            self.reply(403, kind="TokenException")
        else:
            self.ok({"user_id": ACCOUNT, "broker": "ZERODHA"})

    def history(self, parsed):
        parts = parsed.path.split("/")
        if len(parts) != 5 or not parts[-2].isdigit():
            self.prohibited()
            return
        sequence = self.active_sequence(self.authorized_token())
        event("historical", brokerGeneration=sequence, instrument=int(parts[-2]), interval=parts[-1])
        if sequence is None or self.fault("historical") == "invalid":
            self.reply(403, kind="TokenException")
            return
        params = urllib.parse.parse_qs(parsed.query)
        date = datetime.datetime.fromisoformat(params["from"][0])
        stamp = date.strftime("%Y-%m-%dT%H:%M:%S+0530")
        self.ok({"candles": [[stamp, 123.40, 123.60, 123.30, 123.50, 420]]})

    def websocket(self, query):
        global high_water, next_upgrade
        seq = self.active_sequence(query.get("access_token", [""])[0])
        if query.get("api_key") != [API_KEY] or seq is None or self.headers.get("Upgrade", "").lower() != "websocket":
            self.reply(403, kind="TokenException")
            return
        with lock:
            if len(connections) >= 3:
                event("over_budget")
                self.reply(429)
                return
            peer = Peer(str(uuid.uuid4()), self.connection, seq)
            connections[peer.id] = peer
            high_water = max(high_water, len(connections))
            gate, next_upgrade = next_upgrade, None
        if gate is not None and not self.gate_wait(gate, "upgrade_wait", peer):
            with lock:
                connections.pop(peer.id, None)
            self.reply(503)
            return
        event("socket_open", socket=peer.id, brokerGeneration=seq)
        key = self.headers["Sec-WebSocket-Key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        accept = base64.b64encode(hashlib.sha1(key.encode()).digest()).decode()
        self.send_response(101)
        self.send_header("Upgrade", "websocket")
        self.send_header("Connection", "Upgrade")
        self.send_header("Sec-WebSocket-Accept", accept)
        if self.headers.get("Sec-WebSocket-Protocol") == "binary":
            self.send_header("Sec-WebSocket-Protocol", "binary")
        self.end_headers()
        self.close_connection = True
        try:
            while True:
                if peer.reset:
                    event("socket_reset", socket=peer.id, brokerGeneration=seq)
                    self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    self.rfile.close()
                    self.connection.close()
                    break
                ready, _, _ = select.select([self.connection], [], [], 0.5)
                if not ready:
                    if not peer.silent:
                        peer.send(2, b"\x00")
                    continue
                opcode, payload = read_frame(self.rfile.read)
                if opcode == 8:
                    if self.fault("close") == "no-ack":
                        time.sleep(5)
                    elif peer.close_gate is None or self.gate_wait(peer.close_gate, "close_wait", peer):
                        with lock:
                            connections.pop(peer.id, None)
                        peer.send(8, payload)
                        if recovery:
                            event("close_ack", socket=peer.id, brokerGeneration=seq)
                    break
                if opcode == 9:
                    peer.send(10, payload)
                if opcode == 1:
                    self.subscription(peer, json.loads(payload))
        except (ConnectionError, EOFError, OSError):
            pass
        finally:
            with lock:
                connections.pop(peer.id, None)
                event("socket_close", socket=peer.id, brokerGeneration=seq)

    def subscription(self, peer, message):
        action = message.get("a")
        values = message.get("v")
        with lock:
            if action == "subscribe":
                peer.tokens.update(values)
            elif action == "unsubscribe":
                peer.tokens.difference_update(values)
            elif action != "mode":
                event("prohibited")
                return
            event(action, socket=peer.id, instruments=values)

    def gate_wait(self, gate, kind, peer):
        event(kind, gate=gate, socket=peer.id, brokerGeneration=peer.generation)
        if gates[gate].wait(45):
            return True
        event("gate_expired", gate=gate, socket=peer.id)
        return False

    def recovery_control(self, data):
        global next_upgrade
        if not recovery:
            return
        with lock:
            if "holdUpgrade" in data:
                gate = data["holdUpgrade"]
                gates[gate] = threading.Event()
                next_upgrade = gate
            if "peer" in data:
                command = data["peer"]
                peer = connections[command["id"]]
                if command.get("silence"):
                    peer.silent = True
                if "closeGate" in command:
                    peer.close_gate = command["closeGate"]
                    gates[peer.close_gate] = threading.Event()
                if command.get("reset"):
                    peer.reset = True
            if "releaseGate" in data:
                gates[data["releaseGate"]].set()

    def control(self, data):
        self.recovery_control(data)
        with lock:
            faults.update(data.get("faults", {}))
            peers = tuple(connections.values())
        if data.get("echoCredential"):
            with lock:
                token = next(iter(tokens), "")
            for peer in peers:
                try:
                    peer.send(1, json.dumps({"type": "error", "data": "fixture echo access_token=" + token}).encode())
                    event("credential_echo_fixture", socket=peer.id)
                except OSError:
                    pass
        for token in data.get("emit", []):
            # One documented eight-byte LTP packet with a synthetic instrument and price.
            packet = struct.pack("!HHII", 1, 8, token, 12345)
            for peer in peers:
                if token in peer.tokens:
                    try:
                        peer.send(2, packet)
                        event("binary_fixture", socket=peer.id, instrument=token)
                    except OSError:
                        pass
        if recovery:
            for quote in data.get("quotes", []):
                token, price, label = quote["instrument"], quote["price"], quote["label"]
                now_ns = time.time_ns()
                if quote.get("indexClock"):
                    # Synthetic index FULL, one signed change and one whole-second exchange time.
                    second = now_ns // 1_000_000_000
                    packet = struct.pack("!HHIIIIIIiI", 1, 32, token, price, 12600, 11800,
                                         12200, 12450, price - 12450, second)
                    event("quote_offered", quote=label, instrument=token, price=price,
                          exchangeSeconds=second, offeredNs=now_ns)
                else:
                    event("quote_offered", quote=label, instrument=token, price=price)
                    packet = struct.pack("!HHII", 1, 8, token, price)
                for peer in peers:
                    if token in peer.tokens:
                        try:
                            peer.send(2, packet)
                            event("quote_written", quote=label, socket=peer.id, instrument=token)
                        except OSError:
                            event("quote_transport_gap", quote=label, socket=peer.id)
        self.reply(200, {"ok": True})

    def drop(self):
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def prohibited(self):
        event("prohibited")
        self.reply(404)


if __name__ == "__main__":
    http.server.ThreadingHTTPServer(("0.0.0.0", 8099), Broker).serve_forever()
