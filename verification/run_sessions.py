"""VYT-E2E-10A. Real packaged BSS processes and one disposable PostgreSQL server.

Run after clean verify from the BSS project root. Supply a new empty evidence path.
Uses broker-free mock mode with loopback TLS on the consumer side. The optional
test launcher supplies a controllable Clock without changing the production jar.
"""
import base64
import collections
import concurrent.futures as futures
import datetime as dt
import hashlib
import http.client
import http.server
import json
import os
import secrets
import socket
import ssl
import subprocess as sp
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "target/broker-session-service-1.0.0.jar"
UTC = dt.timezone.utc
START = dt.datetime(2026, 1, 5, 3, 30, tzinfo=UTC)
EVIDENCE = Path(sys.argv[1]).resolve()
EVIDENCE.mkdir(parents=True)
MOCK = "127.0.0.1"
PROCESSES = []
SECRET_VALUES = []
SCOPES = {}
ROUTES = collections.Counter()
SCRIPTS = {}
RUN_ID = "bss10-" + uuid.uuid4().hex[:12]
PG = None
TEMP = None


def moment(sec=0):
    return (START + dt.timedelta(seconds=sec)).isoformat().replace("+00:00", "Z")


def key():
    value = secrets.token_urlsafe(28)
    SECRET_VALUES.append(value)
    return value


def denied(value):
    text = json.dumps(value)
    assert not any(marker in text for marker in SECRET_VALUES), "secret exposure"


def record(**data):
    denied(data)
    with (EVIDENCE / "timeline.jsonl").open("a", encoding="utf8") as out:
        out.write(json.dumps(data, sort_keys=True) + "\n")
        out.flush()
        os.fsync(out.fileno())


def passed(ids, evidence):
    record(ids=ids.split(), observed=evidence, calls=dict(ROUTES))
    print(ids, flush=True)


def wait_for(f, timeout=15):
    end = time.monotonic() + timeout
    while True:
        if f():
            return
        if time.monotonic() >= end:
            raise TimeoutError("condition not reached")
        time.sleep(.1)


def command(*args, sql=None):
    return sp.run(args, input=sql, capture_output=True, check=True, text=True, timeout=40).stdout.strip()


def db(query):
    return command("docker", "exec", "-i", PG, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
                   "-U", "postgres", sql=query)


def ready():
    try:
        # postgres:16-alpine also launches a temporary socket-only bootstrap
        # server. Require the final server before creating disposable roles.
        return db("select current_setting('listen_addresses') <> ''") == "t"
    except sp.CalledProcessError:
        return False


def free_port():
    with socket.socket() as sock:
        sock.bind((MOCK, 0))
        return sock.getsockname()[1]


class Mock(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def answer(self):
        path = urlsplit(self.path).path
        route = self.command + " " + path
        self.rfile.read(int(self.headers.get("content-length", "0")))
        ROUTES[route] += 1
        if route in SCRIPTS:
            record(observedRoute=route, count=ROUTES[route])
        if route not in SCRIPTS:
            ROUTES["unexpected"] += 1
            self.send_response(404)
            self.end_headers()
            return
        answer = SCRIPTS[route]
        if callable(answer):
            answer = answer()
        if not answer:
            self.close_connection = True
            return
        code, body = answer
        raw = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        try:
            self.send_response(code)
            self.send_header("Connection", "close")
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            if code == 503:
                self.send_header("Retry-After", "0")
            self.end_headers()
            self.wfile.write(raw)
        except OSError:
            pass

    do_GET = do_DELETE = do_POST = answer


KEX = "POST /session/token"
KOUT = "DELETE /session/token"
KCHECK = "GET /user/profile"
DOPEN = "POST /app/generate-consent"
DCHECK = "GET /v2/profile"
DEX = "GET /app/consumeApp-consent"


def kite(**changes):
    data = dict(api_key="fixtureApp", user_id="FIX123", broker="ZERODHA", access_token=key())
    return 200, dict(status="success", data={**data, **changes})


def dhan(**changes):
    return 200, {"dhanClientId":"9876", **changes}


def grant(**changes):
    return dhan(**{**dict(accessToken=key(), expiryTime=moment(3600)), **changes})


def defaults():
    SCRIPTS.update({KEX: kite(), KCHECK: kite(), KOUT: (200, dict(status="success", data=True)),
                    DOPEN: (200, dict(status="success", consentAppId=key())), DCHECK: dhan(), DEX: grant()})


class Pause:
    def __init__(self, value):
        self.seen = threading.Event()
        self.proceed = threading.Event()
        self.value = value

    def __call__(self):
        self.seen.set()
        if self.proceed.wait(10):
            return self.value


def timeline(sec):
    tmp = TEMP / "writing"
    tmp.write_text(moment(sec))
    # Windows can briefly hold a read handle while the scheduler samples time.
    for attempt in range(100):
        try:
            tmp.replace(TEMP / "now")
            return
        except PermissionError:
            time.sleep(.01)
    raise TimeoutError("clock not writable")


class App:
    def __init__(self, schema, kind="kite", *, clock=True, zone="UTC"):
        self.port = free_port()
        self.provider = "kite" if kind == "kite" else "dhan"
        self.schema = schema
        self.clock = clock
        self.zone = zone
        if schema not in SCOPES:
            pw=key()
            db(f"CREATE ROLE {schema} LOGIN PASSWORD '{pw}'; CREATE SCHEMA {schema} AUTHORIZATION {schema};")
            SCOPES[schema] = {role: key() for role in ("owner", "mbdc", "mbdc-history", "sentinel", "secret")}
            SCOPES[schema]["database"] = pw
            SCOPES[schema]["cipher"] = base64.b64encode(os.urandom(32)).decode()
            SECRET_VALUES.append(SCOPES[schema]["cipher"])
        self.keys = SCOPES[schema]
        self.profile = ",".join(x for x in ("dhan" if self.provider == "dhan" else "", "fixture",
                                           "fixture-clock" if clock else "") if x)
        self.env = dict(
            SPRING_PROFILES_ACTIVE=self.profile, SERVER_ADDRESS=MOCK, SERVER_SSL_ENABLED="true",
            BSS_TLS_KEYSTORE=(TEMP / "app.p12").as_uri(), BSS_TLS_PASSWORD=PASS,
            BSS_PLATFORM_OWNER="fixture", BSS_APPLICATION="market", BSS_ISSUER_ENABLED="true",
            BSS_MOCK_MODE="true", BSS_API_BASE=API, BSS_BROKER_LOGIN=API + "/connect/login",
            BSS_PORT=str(self.port), BSS_JDBC_URL=JDBC, BSS_DB_SCHEMA=schema, BSS_DB_USER=schema,
            BSS_DB_PASSWORD=self.keys["database"], BSS_OWNER_TOKEN=self.keys["owner"], BSS_MBDC_TOKEN=self.keys["mbdc"],
            BSS_MBDC_HISTORY_TOKEN=self.keys["mbdc-history"], BSS_ENCRYPTION_KEY=self.keys["cipher"],
            BSS_REQUEST_TIMEOUT="4s", BSS_RECONCILE_INTERVAL="500ms", BSS_OPERATION_TIMEOUT="10s",
            BSS_VALIDATION_INTERVAL="30s", BSS_VALIDATION_MAX_AGE="180s", BSS_VALIDATION_RETRY="10s",
            BSS_INTENT_LIFETIME="5m", BSS_EXPIRY_MARGIN="15s", TEST_TIMELINE=str(TEMP / "now"))
        if kind == "kite":
            self.env.update(BSS_KITE_ACCOUNT="FIX123", BSS_KITE_API_KEY="fixtureApp",
                            BSS_KITE_API_SECRET=self.keys["secret"], BSS_SENTINEL_TOKEN=self.keys["sentinel"],
                            BSS_MBDC_SLOTS="2")
        else:
            self.env["BSS_DHAN_CLIENT_ID"] = "9876"
            if kind == "consent":
                self.env.update(BSS_DHAN_APP_ID="fixtureApp", BSS_DHAN_APP_SECRET=self.keys["secret"],
                                BSS_DHAN_EXPIRY_ZONE="Asia/Kolkata")
        self.process = None
        PROCESSES.append(self)

    def boot(self, reject=False, **changes):
        assert self.process is None
        env = {k: val for k, val in os.environ.items() if k.upper() in
               {"PATH", "SYSTEMROOT", "TEMP", "TMP", "WINDIR", "JAVA_HOME", "HOME", "USERPROFILE"}}
        env.update(self.env)
        env.update(changes)
        cmd = [str(Path(os.environ["JAVA_HOME"]) / "bin" / "java"), "-XX:ActiveProcessorCount=2", "-Xmx192m", "-Duser.timezone=" + self.zone]
        if self.clock:
            cmd += ["-Dloader.path=" + str(ROOT / "target/test-classes"),
                    "-Dloader.main=com.marketdata.bss.QualificationClock",
                    "-cp", str(JAR), "org.springframework.boot.loader.launch.PropertiesLauncher"]
        else:
            cmd += ["-jar", str(JAR)]
        self.log = TEMP / (str(uuid.uuid4()) + ".log")
        with self.log.open("wb") as output:
            self.process = sp.Popen(cmd, env=env, cwd=TEMP, stdout=output, stderr=sp.STDOUT)

        def started():
            if self.process.poll() is not None:
                if reject:
                    return True
                raise RuntimeError("unexpected startup exit")
            try:
                response = self.request("/actuator/health/readiness", None, expected=None)
                if response == {"status": "UP"}:
                    assert not reject, "invalid startup accepted"
                    return True
            except OSError:
                pass
            return False

        wait_for(started, 150)
        record(stage="boot", pid=self.process.pid, schema=self.schema,
               exit=self.process.poll(), rejected=reject, controlled_clock=self.clock)
        if reject:
            log = self.log.read_text("utf-8", errors="ignore")
            assert any(word in log for word in ("BSS", "Invalid Dhan", "configured", "application binding",
                     "Configured", "provider websocket", "operation deadline", "HTTPS Kite"))
            assert self.process.returncode != 0
            self.stop()

    def stop(self, crash=False):
        if self.process is None:
            return
        if self.process.poll() is None:
            if crash:
                self.process.kill()
            else:
                self.process.terminate()
            self.process.wait(15)
        log = self.log.read_text("utf8", errors="replace")
        denied(log)
        record(stage="stop", schema=self.schema, pid=self.process.pid, exit=self.process.returncode,
               explicit_kill=crash, leaked_values=0)
        self.process = None

    def request(self, path, role="owner", body=None, expected=200, *, drop=False):
        if not path.startswith("/"):
            prefix = "owner" if role == "owner" else "internal"
            path = f"/{prefix}/v1/{self.provider}/" + path
        client = http.client.HTTPSConnection(MOCK, self.port, timeout=12, context=TLS)
        headers = {"Content-Type": "application/json"}
        if role:
            headers["Authorization"] = "Bearer " + self.keys[role]
        try:
            client.request("GET" if body is None else "POST", path,
                           None if body is None else json.dumps(body), headers)
            reply = client.getresponse()
            if expected is not None:
                assert reply.status == expected, (path.split("?")[0], reply.status, expected)
            if drop:
                return
            data = json.loads(reply.read() or b"{}")
            if not (reply.status == 200 and path.split("?")[0].endswith(("/login", "/credentials"))):
                denied(data)
            if not path.startswith("/actuator") or reply.status == 200:
                assert "no-store" in reply.getheader("Cache-Control", "")
            if not path.startswith("/actuator"):
                record(outcome=data.get("outcome") if isinstance(data, dict) else None, path=path.split("?")[0], principal=role, status=reply.status,
                       fields=list(data) if isinstance(data, dict) else [], cache="no-store", schema=self.schema)
            return data
        finally:
            client.close()

    def status(self, state=None):
        data = self.request("status")
        if state:
            assert data["state"] == state, (data["state"], state)
        record(**data)
        return data

    def credentials(self, generation, expected=200, role="mbdc"):
        return self.request(f"credentials?generation={generation}", role, expected=expected)

    def login(self, expected=200):
        return self.request("login", body={}, expected=expected)

    def issue(self, body, expected=200):
        return self.request("exchange", body=body, expected=expected)

    def manual(self, expires=3600, outcome="COMMITTED"):
        command = dict(attemptId=self.login()["attemptId"], accessToken=key(), expiresAt=moment(expires))
        result = self.issue(command)
        assert result["outcome"] == outcome, result["outcome"]
        return result

    def withdraw(self, generation, mode="LOCAL", expected=200):
        return self.request("revoke", body=dict(generation=generation, mode=mode), expected=expected)

    def claim(self, uid, expected=200, role="mbdc", release=False):
        return self.request("socket-owner" + ("/release" if release else ""), role,
                            dict(instanceId=uid), expected)


def callback(intent, **changes):
    query = parse_qs(urlsplit(intent["loginUrl"]).query)
    return "/callback/v1/kite?" + urlencode({**dict(
        bss_intent=parse_qs(query["redirect_params"][0])["bss_intent"][0],
        request_token=key(), action="login", status="success"), **changes})


def uid():
    return str(uuid.uuid4())


def sql(app, statement):
    return db(f"set search_path to {app.schema}; " + statement)


def recover(app):
    operation = app.status()["operationId"]
    assert operation
    app.request("recover", body=dict(operationId=operation), expected=204)
    return operation

def prepare():
    global PG, PASS, TLS, JDBC, API, SERVER
    timeline(0)
    defaults()
    PASS = key()
    p12 = TEMP / "app.p12"
    pem = TEMP / "cert.pem"
    os.environ["FIXTURE_STORE"] = PASS
    common = ["-keystore", str(p12), "-storepass:env", "FIXTURE_STORE", "-alias", "loopback"]
    command("keytool", "-genkeypair", *common, "-keyalg", "RSA", "-dname", "CN=localhost",
            "-ext", "SAN=ip:127.0.0.1,dns:localhost", "-validity", "2")
    command("keytool", "-exportcert", *common, "-rfc", "-file", str(pem))
    TLS = ssl.create_default_context(cafile=str(pem))
    SERVER = http.server.ThreadingHTTPServer((MOCK, 0), Mock)
    threading.Thread(target=SERVER.serve_forever, daemon=True).start()
    API = "http://127.0.0.1:" + str(SERVER.server_port)
    os.environ["POSTGRES_PASSWORD"] = key()
    PG = command("docker", "run", "--pull", "never", "--name", RUN_ID, "--detach",
                 "-p", f"127.0.0.1:{free_port()}:5432", "-e", "POSTGRES_PASSWORD", "postgres:16-alpine")
    port = command("docker", "port", PG, "5432").split(":")[-1]
    JDBC = f"jdbc:postgresql://127.0.0.1:{port}/postgres"
    wait_for(ready)
    record(stage="setup", jar=hashlib.sha256(JAR.read_bytes()).hexdigest(), fixture=RUN_ID, postgres=PG)


def setup_tests():
    k = App("kite", clock=False)
    d = App("dhan", "manual", clock=False)
    k.boot()
    d.boot()
    time.sleep(1.3)
    for app in (k, d):
        state = app.status("WAITING_FOR_AUTH")
        assert state["scope"]["provider"] == app.provider.upper()
        assert state["generation"] == 0 and not state["sessionId"] and not state["usable"]
        assert sql(app, "select string_agg(version,',' order by installed_rank) from flyway_schema_history") == "1,2"
        assert sql(app, "select count(*) from broker_session") == "0"
        app.request("/actuator/health/liveness", None)
        app.request("/actuator/health/readiness", None)
        app.request("/actuator/health/session", expected=503)
        for route in ("owner", "internal"):
            app.request(f"/{route}/v1/{app.provider}/status", None, expected=401)
        for route in ("login", "revoke", "recover", "socket-owner/fence"):
            app.request(f"/owner/v1/{app.provider}/{route}", "mbdc", {}, 403)
        app.request(f"/internal/v1/{app.provider}/credentials?generation=1", "owner", expected=403)
        other = "kite" if app is d else "dhan"
        app.request(f"/owner/v1/{other}/login", "owner", {}, 403)
        app.request(f"/internal/v1/{other}/status", "mbdc", expected=403)
        assert app.status() == state
    assert not ROUTES
    passed("ENV-01 ENV-02 API-01 API-02 API-03 API-04 DB-01", "Two HTTPS origins, dedicated roles, V1/V2, no calls or revisions")
    try:
        http.client.HTTPSConnection(MOCK, k.port, context=ssl.create_default_context()).connect()
        raise AssertionError("unexpected trust")
    except ssl.SSLCertVerificationError:
        passed("ENV-12", "Local test certificate trusted only via explicit CA")
    reply = k.request(callback(k.login()), None)
    assert reply["outcome"] == "COMMITTED"
    manual = dict(attemptId=d.login()["attemptId"], expiresAt=(dt.datetime.now(UTC)
                  + dt.timedelta(hours=1)).isoformat(), accessToken=key())
    assert d.issue(manual)["outcome"] == "COMMITTED"
    assert ROUTES == {KEX: 1, DCHECK: 1}
    for app in (k, d):
        state = app.status("ACTIVE")
        app.request("/actuator/health/session")
        app.request("/actuator/health/liveness", None)
        app.request("/actuator/health/readiness", None)
        app.request("socket-owners")
        for role, slots in (("mbdc", 2 if app is k else 1), ("mbdc-history", 0), ("sentinel", 1)):
            if role == "sentinel" and app is d:
                app.request("status", role, expected=401)
                continue
            consumer = app.request("status", role)
            assert consumer == dict(consumerId=role, session=state, socketSlots=slots)
            got = app.credentials(1, role=role)
            assert set(got) == {"status", "apiKey", "accessToken"} and got["status"] == consumer
            assert got["apiKey"] == ("fixtureApp" if app is k else "MANUAL")
            assert got["accessToken"] == (SCRIPTS[KEX][1]["data"]["access_token"] if app is k else manual["accessToken"])
        app.claim(uid(), 409, "mbdc-history")
        for g in (0, 2):
            app.credentials(g, 409)
        app.request("credentials", "mbdc", expected=400)
        app.credentials("invalid", 400)
        assert app.status() == state
    assert k.status()["sessionId"] != d.status()["sessionId"]
    passed("ENV-03 API-05 API-06 API-07 API-08 API-09 API-10 API-11 DHAN-01 SLOT-07 DUAL-01",
           "Distinct generation-one UUIDs. No-store enforced on successful and 400/401/403/409 replies")
    d.withdraw(1, "BROKER", 400)
    d.status("ACTIVE")
    d.withdraw(1)
    d.credentials(1, 409)
    d.status("LOCAL_WITHDRAWN")
    k.credentials(1)
    assert ROUTES[KOUT] == 0
    passed("REV-02 REV-03", "Dhan LOCAL withheld access, Kite exact grant intact, Dhan BROKER rejected")
    k.stop()
    d.stop()
    return k, d


def startup_tests():
    k,d = setup_tests()
    for app, edits in [
            (k, [{"BSS_APPLICATION": ""}, {"BSS_ENCRYPTION_KEY": ""}]),
            (k, [{"BSS_MBDC_TOKEN": k.keys["owner"]}]),
            (d, [{"BSS_DHAN_APP_SECRET":key()}, {"BSS_DHAN_APP_ID":"fixtureApp"}]),
            (d, [{"BSS_OPERATION_TIMEOUT":"3s"}]),
            (k, [{"BSS_MOCK_MODE":"false","BSS_API_BASE":"https://api.kite.trade",
                  "BSS_BROKER_LOGIN":"https://kite.zerodha.com/connect/login",
                  "BSS_PUBLIC_BASE":"http://127.0.0.1"}]),
            (k, [{"BSS_KITE_ACCOUNT":"another"},{"BSS_APPLICATION":"changed"},{"BSS_KITE_API_KEY":"other"}]),
            (k, [{"BSS_CONNECTION_CEILING":"2","BSS_MBDC_SLOTS":"1"}, {"BSS_MBDC_SLOTS":"1"}]),
            (k, [{"BSS_CONNECTION_CEILING":"4"}, {"BSS_MBDC_SLOTS":"3"}]),
            (d, [{"BSS_CONNECTION_CEILING":"6"}, {"BSS_MBDC_SLOTS":"2"}])]:
        for change in edits:
            app.boot(True, **change)
            record(rejected=list(change), schema=app.schema)
    passed("ENV-07 ENV-08 ENV-09 ENV-10 ENV-11 DB-04 DB-05 SLOT-02 SLOT-04",
           "All incompatible launches exited before serving. No broker exchange or bearer disclosure")
    count = ROUTES.copy()
    k.env.pop("BSS_ISSUER_ENABLED")
    for i in range(2):
        k.boot()
        assert k.status("ACTIVE")["generation"] == 1
        k.credentials(1)
        assert sql(k, "select count(*) from socket_allocation") == "3"
        assert sql(k, "select count(*) from login_intent") == "1"
        k.login(503)
        k.withdraw(1, expected=503)
        k.stop()
    assert ROUTES[KEX] == count[KEX] and ROUTES[KOUT] == 0
    passed("ENV-05 ENV-06 DB-03 DB-07","Two restarts, generation one exact reads, issuer fenced and zero exchanges")
    return k,d


def run():
    global TEMP
    with tempfile.TemporaryDirectory() as folder:
        TEMP = Path(folder)
        try:
            prepare()
            if len(sys.argv) == 2:
                raise ValueError("Specify one or more test groups")
            for name in sys.argv[2:]:
                ROUTES.clear()
                globals()[name + "_tests"]()
                assert ROUTES["unexpected"] == 0
        finally:
            leaked = False
            for app in PROCESSES:
                try:
                    app.stop()
                except AssertionError:
                    leaked = True
            if PG:
                command("docker", "rm", "-fv", PG)
            SERVER.shutdown()
            SERVER.server_close()
            assert not leaked, "redaction failure"


def kite_tests():
    defaults()
    timeline(0)
    first, second = App("timed"), App("timed")
    first.boot()
    second.boot()
    with futures.ThreadPoolExecutor(4) as pool:
        def open_one(app):
            data = app.request("login", body={}, expected=None)
            return data
        attempts = list(pool.map(open_one, (first, second)))
        assert len([x for x in attempts if x.get("code") == "LOGIN_ALREADY_OPEN"]) == 1
        login = next(x for x in attempts if "attemptId" in x)
        assert login["expiresAt"] == moment(300)
        assert sql(first, "select count(*) from login_intent where outcome='OPEN'") == "1"
        assert first.status()["generation"] == 0
        assert ROUTES[KEX] == 0
        passed("KITE-01 KITE-02", "09:00 IST. Two replica race, one OPEN to 09:05, other conflict")
        for bad in (callback(login, action="unrelated"), callback(login, status="failure"),
                    callback(login, bss_intent="A"*43), callback(login).replace("bss_intent=", "unrelated=")):
            first.request(bad, None, expected=400)
        assert sql(first, "select outcome from login_intent") == "OPEN"
        assert not ROUTES[KEX]
        passed("KITE-06 KITE-07","400 on absent and unknown correlation, unrelated action and refusal. Original OPEN")
        timeline(300)
        path = callback(login)
        assert first.request(path, None)["outcome"] == "EXPIRED"
        timeline(300.000001)
        assert second.request(path, None)["outcome"] == "EXPIRED"
        assert not ROUTES[KEX]
        passed("KITE-08","Expired at exact deadline and one microsecond later, no exchange")
        login = first.login()
        path = callback(login)
        request_ref = parse_qs(urlsplit(path).query)["request_token"][0]
        pause = Pause(kite())
        SCRIPTS[KEX] = pause
        pending = pool.submit(first.request, path, None)
        assert pause.seen.wait(4)
        assert second.request(path, None)["outcome"] == "EXCHANGING"
        second.credentials(1, 409)
        pause.proceed.set()
        result = pending.result()
        assert result["outcome"] == "COMMITTED" and result["generation"] == 1
        assert second.credentials(1)["accessToken"] == pause.value[1]["data"]["access_token"]
        assert second.request(path, None) == first.request(path, None) == result
        state = first.status("ACTIVE")
        assert second.status() == state
        first.stop()
        first.boot()
        assert first.request(path, None) == result and ROUTES[KEX] == 1
        assert first.status() == state
        passed("KITE-03 KITE-04 KITE-05 DB-06 DB-07","One G1 exchange after duplicate callbacks before and after process restart. Both replicas agree")
        first.request(callback(login), None, expected=400)
        new = first.login()
        first.request(callback(new, request_token=request_ref), None, expected=400)
        assert ROUTES[KEX] == 1
        passed("KITE-09","400 on changed reference and cross-attempt replay")
        roster(first,second,pool)
        old = state
        pause = Pause(kite())
        SCRIPTS[KEX] = pause
        pending = pool.submit(first.request, callback(new), None)
        assert pause.seen.wait(3)
        second.status("EXCHANGING")
        second.credentials(1,409)
        second.credentials(2,409)
        pause.proceed.set()
        assert pending.result()["generation"] == 2
        second.withdraw(1,expected=409)
        current = second.status("ACTIVE")
        assert current["sessionId"] != old["sessionId"] and current["revision"] > old["revision"]
        assert sql(first, "select status from broker_session where generation=1") == "SUPERSEDED"
        second.credentials(1,409)
        second.credentials(2)
        passed("REV-09 REV-10 OPS-05","G1 superseded. Neither generation served during exchange. G1 revoke refused")
        for changes in (dict(user_id="other"), dict(api_key="other"), dict(broker="other")):
            SCRIPTS[KEX] = kite(**changes)
            outcome = first.request(callback(first.login()),None)["outcome"]
            assert outcome == "IDENTITY_MISMATCH",outcome
            second.credentials(2,409)
        passed("KITE-10 KITE-11","Account, app and broker mismatch each withheld, G2 unusable")
        # Conflicting account fields originally bypassed the identity comparison.
        SCRIPTS[KEX] = 200, json.dumps(kite()[1]).replace('"user_id":', '"user_id":"OTHER","user_id":')
        assert first.request(callback(first.login()),None)["outcome"] == "EXCHANGE_UNKNOWN"
        first.credentials(3,409)
        recover(first)
        passed("OPS-02","Duplicate identity withheld, no G3")
        defaults()
        timeline(53940)  # 23:59 IST
        midnight = first.login()
        timeline(54060)
        assert second.request(callback(midnight),None)["generation"] == 3
        assert first.status()["expiresAt"] == moment(75600)
        first.stop()
        second.stop()
        other = App("midnight",zone="Asia/Kolkata")
        timeline(53940)
        other.boot()
        midnight = other.login()
        timeline(54060)
        other.request(callback(midnight),None)
        assert other.status()["expiresAt"] == moment(75600)
        other.stop()
        passed("KITE-12","UTC and Asia/Kolkata JVMs. 23:59 intent, 00:01 grant expires 06:00 same morning")


def roster(first, second, pool):
    actors = [uid(),uid()]
    def claim(i):
        return [first, second][i].request("socket-owner", "mbdc", {"instanceId":actors[i]}, expected=None)
    grants = list(pool.map(claim, (0,1)))
    ok = [g for g in grants if "instanceId" in g]
    assert len(ok)==1 and [g["code"] for g in grants if "code" in g] == ["SOCKET_OWNER_ALREADY_CLAIMED"]
    owner = ok[0]["instanceId"]
    repeated = first.claim(owner)
    assert repeated["slots"] == 2 and repeated["instanceId"] == owner
    claimed = sql(first,"select claimed_at from socket_allocation where consumer_id='mbdc'")
    second.claim(owner)
    assert claimed == sql(first,"select claimed_at from socket_allocation where consumer_id='mbdc'")
    second.claim(uid(), 409, release=True)
    old = next(r for r in first.request("socket-owners") if r["consumerId"]=="mbdc")
    assert old["instanceId"] == owner
    first.request("socket-owner/release", "mbdc", {"instanceId":owner}, 204, drop=True)
    assert not any(r["instanceId"] for r in second.request("socket-owners"))
    second.claim(owner,204,release=True)
    successor = uid()
    first.claim(successor)
    first.claim(owner,409,release=True)
    first.request("socket-owner/fence",body=dict(instanceId=owner, consumerId="mbdc"),expected=409)
    first.claim(successor,204,release=True)
    passed("SLOT-05 SLOT-06 SLOT-08 SLOT-09 SLOT-12","Two contenders, single unchanged claim. 409 wrong release/fence, lost release response reconciled")


def dhan_tests():
    defaults()
    timeline(0)
    manual = App("manual", "manual")
    consent = App("consent", "consent")
    manual.boot()
    consent.boot()
    m = manual.login()["attemptId"]
    c = consent.login()["attemptId"]
    before = consent.status()
    for _ in range(2):
        consent.request("/callback/v1/dhan", None)
    assert consent.status()==before and ROUTES[DEX]==0
    for app,attempt in ((manual,m), (consent,c)):
        app.issue(dict(attemptId=attempt,accessToken=key(),expiresAt=moment(3600),tokenId=key()), 400)
    manual.issue(dict(attemptId=m,tokenId=key()),400)
    manual.issue(dict(attemptId=m,accessToken=key()),400)
    consent.issue(dict(attemptId=c,accessToken=key(),expiresAt=moment(3600)),400)
    assert not ROUTES[DCHECK] and not ROUTES[DEX] and ROUTES[DOPEN] == 1
    passed("DHAN-03 DHAN-04 DHAN-05","Browser visits inert, mixed/missing/wrong-mode rejected before profile or consumption")
    assert manual.issue(dict(attemptId=m,accessToken=key(),expiresAt=moment(15)))["outcome"]=="EXPIRED"
    manual.manual(-1,"EXPIRED")
    assert not ROUTES[DCHECK]
    passed("DHAN-06","Exact expiry margin and already expired grant did not trigger profile")
    body = dict(attemptId=c,tokenId=key())
    first = consent.issue(body)
    assert first["outcome"]=="COMMITTED",first["outcome"]
    assert consent.issue(body)==first
    state = consent.status("ACTIVE")
    consent.stop()
    consent.boot()
    assert consent.issue(body)==first and consent.status()==state
    assert ROUTES[DOPEN]==ROUTES[DEX]==ROUTES[DCHECK]==1
    assert consent.credentials(1)["apiKey"]=="fixtureApp"
    passed("DHAN-02 DHAN-14","G1 committed once, 1 generate, 1 consume, 1 profile across replay and restart")
    def exchange(expected):
        result=consent.issue(dict(attemptId=consent.login()["attemptId"],tokenId=key()))
        assert result["outcome"]==expected,result["outcome"]
        return result

    SCRIPTS[DEX] = grant(dhanClientId="100")
    exchange("IDENTITY_MISMATCH")
    assert ROUTES[DCHECK]==1
    defaults()
    for bad in [dhan(dhanClientId="100"),dhan(appId="other"),dhan(app_id="other")]:
        SCRIPTS[DCHECK] = bad
        exchange("IDENTITY_MISMATCH")
    assert ROUTES[DCHECK]==4
    passed("DHAN-07 DHAN-08","Client mismatch prevented activation before or at profile. Both app aliases rejected")
    defaults()
    SCRIPTS[DCHECK]=dhan(tokenValidity="2026-01-05T14:00:00Z",expiryTime="2026-01-05T14:30:00Z")
    row=manual.manual(41400)
    assert manual.status()["expiresAt"]=="2026-01-05T14:00:00Z"
    passed("DHAN-09","14:00 UTC selected from profile limits 14:00, 14:30 and owner 15:00")
    defaults()
    for dt_text in (moment(3600), "2026-01-05T10:00:00+05:30","05/01/2026 10:00:00"):
        SCRIPTS[DEX]=grant(expiryTime=dt_text)
        exchange("COMMITTED")
        assert consent.status()["expiresAt"]==moment(3600)
    passed("DHAN-10","UTC, offset and confirmed IST converted to same deadline")
    for bad in ("2026-01-05T10:00:00","not-a-date"):
        SCRIPTS[DCHECK]=dhan(tokenValidity=bad)
        manual.manual(outcome="EXCHANGE_UNKNOWN")
        recover(manual)
    passed("DHAN-11","Unzoned without confirmed zone and malformed expiry unknown")
    defaults()
    SCRIPTS[DOPEN]=(401,{})
    consent.login(409)
    assert not consent.status()["usable"]
    defaults()
    exchange("COMMITTED")
    passed("DHAN-12","Failed consent never activated. Fresh attempt committed")
    for failure in ((401,{}),(429,{}),(503,{}),Pause((200,{}))):
        SCRIPTS[DCHECK]=failure
        manual.manual(outcome="BROKER_REJECTED" if isinstance(failure,tuple) and failure[0]==401 else "EXCHANGE_UNKNOWN")
        assert not manual.status()["usable"]
        if manual.status()["operationId"]:
            recover(manual)
    passed("DHAN-13 OPS-04","Initial 401 rejected, 429/503/timeout unknown, neither served a credential")
    defaults()
    for failure in ((503,{}), (200, '{}'), (200,'{"dhanClientId":"9876","dhanClientId":"other"}'),None):
        SCRIPTS[DEX]=failure
        count=ROUTES[DEX]
        exchange("EXCHANGE_UNKNOWN")
        assert ROUTES[DEX]==count+1
        consent.login(409)
        op=consent.status()["operationId"]
        consent.request("recover", body=dict(operationId=uid()), expected=409)
        assert recover(consent)==op
        consent.request("recover", body=dict(operationId=op), expected=409)
        assert not consent.status()["usable"]
    passed("OPS-01 OPS-03 OPS-10 OPS-11","503 Retry-After 0, missing, duplicate or dropped reply consumed once. Exact manual resolution")
    defaults()
    pause=Pause(grant())
    SCRIPTS[DEX]=pause
    attempt=consent.login()
    with futures.ThreadPoolExecutor(2) as pool:
        pending=pool.submit(consent.issue,dict(attemptId=attempt["attemptId"],tokenId=key()))
        assert pause.seen.wait(4)
        timeline(11)
        wait_for(lambda:consent.status()["state"]=="EXCHANGE_UNKNOWN")
        recover(consent)
        defaults()
        new=exchange("COMMITTED")
        state=consent.status()
        pause.proceed.set()
        assert pending.result()["outcome"]=="EXCHANGE_UNKNOWN"
        assert consent.status()==state
        consent.credentials(new["generation"])
    passed("DHAN-15 OPS-12","Late result released after operation timeout, recovery and replacement. New state unchanged")
    calls=ROUTES.copy()
    timeline(86400)
    wait_for(lambda:sql(consent, "select status from broker_session order by generation desc limit 1")=="EXPIRED")
    consent.status("EXPIRED")
    assert dict(calls)==dict(ROUTES)
    passed("DHAN-16","Past expiry, no renewal or unplanned traffic")
    manual.stop()
    consent.stop()


def burst_tests():
    defaults()
    timeline(0)
    first=App("rechecks","manual")
    first.boot()
    assert first.manual()["generation"]==1
    prior=first.status("ACTIVE")
    # Hold just the first check-claim update to make other consumers queue on
    # the real database lock. A second attempt bypasses the sleep so that
    # concurrent broker calls are observable during the first response.
    sql(first,"""create sequence fixture_sequence; grant usage on sequence fixture_sequence to rechecks;
        create function delay_first_claim() returns trigger language plpgsql as $$
        begin
          if nextval('fixture_sequence') = 1 then perform pg_sleep(1); end if;
          return new;
        end $$;
        create trigger delay_claim before update of check_id on broker_session
         for each row when (new.check_id is not null) execute function delay_first_claim();""")
    pause=Pause(dhan())
    SCRIPTS[DCHECK]=pause
    timeline(10)
    count=ROUTES[DCHECK]
    with futures.ThreadPoolExecutor(20) as pool:
        hints=[pool.submit(first.request,"recheck","mbdc",dict(generation=1),204)
               for _ in range(20)]
        try:
            assert pause.seen.wait(8)
            completed,_=futures.wait(hints, timeout=1)
            record(overlapping_calls=ROUTES[DCHECK]-count, completed_while_paused=len(completed))
        finally:
            pause.proceed.set()
        for hint in hints:
            hint.result()
    state=first.status("ACTIVE")
    assert ROUTES[DCHECK]-count==1, (ROUTES[DCHECK]-count,"calls")
    assert state["revision"]==prior["revision"]+1
    assert state["sessionId"]==prior["sessionId"] and state["checkedAt"]==moment(10)
    passed("TIME-11", "20 concurrent consumer hints, one broker validation and one committed new revision")
    first.stop()


def time_tests():
    defaults()
    timeline(0)
    one = App("clockone","manual")
    two = App("clockone","manual")
    one.boot()
    two.boot()

    def status_after(sec):
        timeline(sec)
        wait_for(lambda:one.status()["checkedAt"]==moment(sec), 20)
        return one.status()

    def equal(seq,expected):
        assert seq==expected, (seq,expected)

    def check(g):
        return one.request("recheck","mbdc",dict(generation=g),204)

    assert one.manual()["generation"]==1
    state=one.status("ACTIVE")
    assert state["usableUntil"]==moment(180)
    for sec,code in [(30,429),(40,503),(50,None)]:
        SCRIPTS[DCHECK]=(code,{}) if code else Pause(dhan())
        count=ROUTES[DCHECK]
        current=status_after(sec)
        equal(current["state"],"DEGRADED")
        assert current["validatedAt"]==state["validatedAt"] and current["usableUntil"]==state["usableUntil"]
        check(1)
        assert ROUTES[DCHECK]==count+1
    passed("TIME-05 TIME-06","429/503/timeout, one profile check per due, last proof unchanged")
    timeline(179)
    wait_for(lambda:one.status()["checkedAt"]==moment(179))
    one.credentials(1)
    timeline(180)
    one.credentials(1,409)
    assert not one.status()["usable"]
    passed("TIME-01","Status and exact generation withheld at 180s, served at 179s")
    defaults()
    state=status_after(210)
    equal(state["state"],"ACTIVE")
    assert state["sessionId"]==one.status()["sessionId"]
    assert state["validatedAt"]==moment(210) and state["usableUntil"]==moment(390)
    count=ROUTES[DCHECK]
    before=state
    state=status_after(240)
    assert count+1==ROUTES[DCHECK] and state["revision"]==before["revision"]+1
    assert state["sessionId"]==before["sessionId"] and state["generation"]==1
    assert state["usableUntil"]==moment(420)
    passed("TIME-04","Scheduled +30s validation. G1 UUID and monotonic revision")
    SCRIPTS[DCHECK]=(503,{})
    timeline(250)
    check(1)
    assert one.status("DEGRADED")["usableUntil"]==moment(420)
    defaults()
    restored=status_after(260)
    assert restored["state"]=="ACTIVE" and restored["sessionId"]==state["sessionId"]
    assert restored["usableUntil"]==moment(440)
    passed("TIME-07","G1 restored before degraded deadline. Successful proof extends until +440s")
    SCRIPTS[DCHECK]=dhan(expiryTime=moment(7200))
    timeline(270)
    check(1)
    assert one.status("ACTIVE")["expiresAt"]==moment(3600)
    SCRIPTS[DCHECK]=dhan(expiryTime=moment(3500))
    status_after(300)
    one.status("INVALID")
    one.credentials(1,409)
    passed("TIME-09 TIME-10","Deadline 7200 cannot extend 3600, 3500 invalidates the grant")
    defaults()
    assert one.manual(360)["generation"]==2
    status_after(344)
    one.credentials(2)
    timeline(345)
    one.credentials(2,409)
    assert not one.status()["usable"]
    passed("TIME-02","60s hard expiry, 15s safety margin, G2 usable +44s withheld +45s")
    timeline(360)
    wait_for(lambda:sql(one,"select status from broker_session where generation=2")=="EXPIRED")
    assert one.manual(420)["generation"]==3
    pause=Pause(dhan())
    SCRIPTS[DCHECK]=pause
    timeline(390)
    assert pause.seen.wait(15)
    timeline(420)
    pause.proceed.set()
    wait_for(lambda:sql(one,"select status from broker_session where generation=3")=="EXPIRED")
    one.credentials(3,409)
    passed("TIME-03","Late successful profile response cannot revive expired G3")
    defaults()
    assert one.manual()["generation"]==4
    SCRIPTS[DCHECK]=(401,{})
    status_after(450)
    one.status("INVALID")
    defaults()
    timeline(500)
    check(4)
    one.status("INVALID")
    one.credentials(4,409)
    passed("TIME-08","401 terminal, no resurrection")
    assert one.manual()["generation"]==5
    count=ROUTES[DCHECK]
    timeline(510)
    with futures.ThreadPoolExecutor(20) as pool:
        list(pool.map(check,[5]*20))
    assert ROUTES[DCHECK]==count+1
    passed("TIME-11","Twenty G5 rechecks, one profile call")
    pause=Pause((401,{}))
    SCRIPTS[DCHECK]=pause
    timeline(520)
    with futures.ThreadPoolExecutor(2) as pool:
        pending=pool.submit(check,5)
        assert pause.seen.wait(5)
        defaults()
        timeline(531)
        two.request("recheck","mbdc",dict(generation=5),204)
        wait_for(lambda:two.status()["validatedAt"]==moment(531))
        expected=two.status("ACTIVE")
        pause.proceed.set()
        pending.result()
        assert one.status()==expected
        one.credentials(5)
        passed("TIME-12","Expired claim followed by replacement profile, delayed 401 cannot alter G5")
        SCRIPTS[DCHECK]=pause=Pause(dhan())
        timeline(542)
        pending=pool.submit(check,5)
        assert pause.seen.wait(5)
        two.withdraw(5)
        pause.proceed.set()
        pending.result()
        one.status("LOCAL_WITHDRAWN")
        one.credentials(5,409)
        passed("REV-11","Late profile after withdrawal could not restore G5")
    one.stop()
    two.stop()


def ops_tests():
    defaults()
    timeline(0)
    service = App("dbcontrols")
    service.boot()
    def issue(drop=False):
        defaults()
        path = callback(service.login())
        count=ROUTES[KEX]
        service.request(path,None,drop=drop)
        result=service.request(path,None)
        assert ROUTES[KEX]==count+1
        return result

    first=issue(True)
    assert first["generation"]==1
    grant=service.credentials(1)["accessToken"]
    assert sql(service,"select count(*) from broker_session where encrypted_token is not null")=="1"
    for table in ("broker_session", "login_intent", "session_scope", "socket_allocation"):
        assert grant not in sql(service,f"select row_to_json(t) from {table} t")
    passed("DB-09 OPS-08","No plaintext fixture value in application rows. Abandoned response after commit, replayed once")
    sql(service,"""CREATE FUNCTION fail_insert() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'fixture rollback'; END $$;
        CREATE TRIGGER fail_fixture BEFORE INSERT ON broker_session FOR EACH ROW EXECUTE FUNCTION fail_insert();""")
    try:
        assert issue()["outcome"]=="EXCHANGE_UNKNOWN"
        service.credentials(1,409)
        assert sql(service, "select count(*) from broker_session")=="1"
        recover(service)
    finally:
        sql(service,"drop trigger fail_fixture on broker_session")
    passed("OPS-07","Rollback after exchange left only original row, unknown gate")
    pause=Pause(kite())
    SCRIPTS[KEX]=pause
    path=callback(service.login())
    count=ROUTES[KEX]
    with futures.ThreadPoolExecutor(1) as pool:
        pending=pool.submit(service.request,path,None)
        assert pause.seen.wait(4)
        op=service.status("EXCHANGING")["operationId"]
        service.stop(crash=True)
        pause.proceed.set()
        assert isinstance(pending.exception(),OSError)
    service.boot()
    assert service.status("EXCHANGING")["operationId"]==op
    timeline(11)
    wait_for(lambda:service.status()["state"]=="EXCHANGE_UNKNOWN")
    service.login(409)
    service.stop()
    service.boot()
    service.login(409)
    assert service.request(path,None)["outcome"]=="EXCHANGE_UNKNOWN"
    assert ROUTES[KEX]==count+1
    assert recover(service)==op
    passed("OPS-06 OPS-09","Killed after claim with in-flight broker reply. Same operation after two process restarts. Zero reissues")
    assert issue()["generation"]==2
    active=service.status("ACTIVE")
    instance=uid()
    service.claim(instance)
    sql(service,"""CREATE FUNCTION pause_fixture() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_sleep(30); RETURN NEW; END $$;
        CREATE TRIGGER hold_claim BEFORE UPDATE ON socket_allocation FOR EACH ROW EXECUTE FUNCTION pause_fixture();""")
    with futures.ThreadPoolExecutor(1) as pool:
        pending=pool.submit(service.claim,uid(),503,"sentinel")
        wait_for(lambda: db("select count(*) from pg_stat_activity where wait_event='PgSleep' and usename='dbcontrols'")=="1")
        command("docker","stop","-t","1",PG)
        pending.result()
        service.request("/actuator/health/readiness",None,expected=503)
        service.request("/actuator/health/liveness",None)
        service.credentials(2,503)
        service.login(503)
        command("docker","start",PG)
        wait_for(ready)
        wait_for(lambda:service.request("/actuator/health/readiness",None,expected=None)=={"status":"UP"},40)
    assert service.status()==active
    owners={r["consumerId"]:r["instanceId"] for r in service.request("socket-owners")}
    assert owners["mbdc"]==instance and owners["sentinel"] is None
    sql(service,"drop trigger hold_claim on socket_allocation")
    sentinel=uid()
    service.claim(sentinel,role="sentinel")
    service.claim(uid(),409,role="sentinel")
    service.credentials(2)
    passed("ENV-04 DB-10 DB-11","Server restart interrupted a pending sentinel claim. Existing MBDC allocation, G2 and UUID survived. New claim after reconciliation")
    count=ROUTES[KCHECK]
    sql(service,"update broker_session set encrypted_token=decode('00','hex') where generation=2")
    service.credentials(2,409)
    service.status("CORRUPT")
    assert ROUTES[KCHECK]==count
    passed("DB-08","Damaged synthetic row withheld, marked CORRUPT without a provider request")
    service.stop()


def rev_tests():
    defaults()
    timeline(0)
    first=App("terminal")
    second=App("terminal")
    first.boot()
    second.boot()
    for g,answer,outcome,state in [
        (1,None,"LOCAL_WITHDRAWN","LOCAL_WITHDRAWN"),
        (2,(200, dict(status="success",data=True)),"BROKER_REVOKED","REVOKED"),
        (3,(403, dict(status="error",error_type="TokenException")),"ALREADY_INVALID","INVALID"),
        (4,(400, dict(status="error",error_type="InputException")),"BROKER_REJECTED","LOCAL_WITHDRAWN"),
        (5,None,"REVOKE_UNKNOWN","REVOKE_UNKNOWN")]:
        defaults()
        assert first.request(callback(first.login()), None)["generation"]==g
        count=ROUTES[KOUT]
        if g==2:
            SCRIPTS[KOUT]=pause=Pause(answer)
            with futures.ThreadPoolExecutor(1) as pool:
                pending=pool.submit(first.withdraw,g,"BROKER")
                assert pause.seen.wait(5)
                second.status("REVOKING")
                second.credentials(g,409)
                second.login(409)
                second.withdraw(g,"BROKER",409)
                pause.proceed.set()
                result=pending.result()
        else:
            SCRIPTS[KOUT]=answer
            result=first.withdraw(g,"LOCAL" if g==1 else "BROKER")
        assert result["outcome"]==outcome
        assert ROUTES[KOUT]==count+(g!=1)
        first.credentials(g,409)
        preserved=first.status(state)
        first.stop()
        first.boot()
        assert first.status()==preserved
        first.credentials(g,409)
        if g==5:
            assert recover(first)==result["operationId"]
            first.status("LOCAL_WITHDRAWN")
            first.credentials(g,409)
        assert ROUTES[KOUT]==count+(g!=1) and ROUTES[KEX]==g
        passed(["REV-01","REV-04 REV-08","REV-05","REV-06","REV-07"][g-1],f"G{g} {state}, survived restart. No duplicate call")
    passed("REV-12","Restarted after all five outcomes, exact credential withheld after each")
    first.stop()
    second.stop()


def handover_tests():
    # Synthetic next-day restart. Instrument rollover is asserted on the MBDC side.
    defaults()
    timeline(0)
    kite_service = App("handover_kite")
    dhan_service = App("handover_dhan", "manual")
    origins = [kite_service, dhan_service]
    epochs = {}
    for day in range(2):
        if day:
            timeline(86400)
            defaults()
        for origin in origins:
            origin.boot()
            if day:
                wait_for(lambda: sql(origin, "select status from broker_session where generation=1") == "EXPIRED")
                origin.status("EXPIRED")
                origin.credentials(1, 409)
        generation = day + 1
        callbacks = [
            kite_service.request(callback(kite_service.login()), None),
            dhan_service.manual(expires=86400*day+3600)
        ]
        for origin, result in zip(origins, callbacks):
            assert result["generation"] == generation
            active = origin.status("ACTIVE")
            assert active["usable"]
            current = (active["sessionId"], active["revision"])
            if day:
                previous = epochs[origin]
                assert current[0] != previous[0] and current[1] > previous[1]
                origin.credentials(1, 409)
            origin.credentials(generation)
            actor = uid()
            assert origin.claim(actor)["instanceId"] == actor
            origin.claim(actor, 204, release=True)
            epochs[origin] = current
            assert int(sql(origin, "select count(distinct session_id) from broker_session")) == generation
        assert epochs[kite_service][0] != epochs[dhan_service][0]
        for origin in origins:
            origin.stop()
    assert ROUTES[KEX] == 2
    passed("REAL-08", "Synthetic 09:00 IST to next 09:00 IST. Both BSS restarted, G1 expiry persisted, G2 distinct IDs, two grants per origin and exact releases.")


def noack_tests():
    """The caller writes a request and loses the entire response including status."""
    defaults()
    timeline(0)
    app = App("no_ack")
    app.boot()
    paused = Pause(kite())
    SCRIPTS[KEX] = paused
    callback_url = callback(app.login())
    client = http.client.HTTPSConnection(MOCK, app.port, timeout=12, context=TLS)
    try:
        client.request("GET", callback_url)
        assert paused.seen.wait(5)
    finally:
        client.close()
        paused.proceed.set()
    wait_for(lambda: app.status()["usable"])
    active = app.status("ACTIVE")
    assert active["generation"] == 1
    assert app.request(callback_url, None)["generation"] == 1
    assert app.status() == active and ROUTES[KEX] == 1
    passed("OPS-08", "Lost status and body before exchange reply. One call, G1 still committed, retry unchanged")

    owner = uid()
    app.claim(owner)
    client = http.client.HTTPSConnection(MOCK, app.port, timeout=12, context=TLS)
    try:
        client.request("POST", "/internal/v1/kite/socket-owner/release",
                       json.dumps({"instanceId": owner}),
                       {"Content-Type": "application/json", "Authorization": "Bearer " + app.keys["mbdc"]})
        # Server-side confirmation via another connection. Closing the first TCP
        # socket immediately could also drop the request before the release.
        wait_for(lambda: not any(x["instanceId"] for x in app.request("socket-owners")))
    finally:
        client.close()
    replacement = uid()
    assert app.claim(replacement)["instanceId"] == replacement
    app.claim(owner, 409, release=True)
    app.claim(replacement, 204, release=True)
    passed("SLOT-12", "No release response read. Observed empty ownership before replacing. Wrong release 409")
    app.stop()


# END
if __name__ == "__main__":
    run()
