"""Host driver for the packaged fixture. Output contains coordinates and counts only."""
import datetime as dt
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.parse

from fixture_protocol import request

FILES = Path(__file__).resolve().parent
ROOT = FILES.parent
BSS = "http://127.0.0.1:18443"
MOCK = "http://127.0.0.1:18099"
S1 = "http://127.0.0.1:18080"
LEGACY = "http://127.0.0.1:18081"
SENTINEL = "http://127.0.0.1:18098"
OWNER = "fixture_owner_auth_only_0000000000"
MBDC = "fixture_mbdc_auth_only_00000000000"
SENT = "fixture_sentinel_auth_only_0000000"
MGMT = "fixture_mbdc_management_token_0000"
TOKEN = 421633
SENT_TOKEN = 220161
CANONICAL = "11111111-2222-4333-8444-555555555555"


def compose(*args, issuer=None, stdin=None, timeout=120):
    env = dict(os.environ)
    if issuer is not None:
        env["BSS_FIXTURE_ISSUER"] = "true" if issuer else "false"
    command = ["docker", "compose", "--env-file", "verification/fixture.env", "-f", "verification/compose.yml"]
    if env.get("BSS_UPGRADE_FIXTURE") == "1":
        command += ["--project-name", "bss09-fixture", "-f", "verification/compose-upgrade.yml"]
    elif env.get("BSS_RECOVERY_FIXTURE") == "1":
        command += ["--project-name", "bss01r-fixture", "-f", "verification/compose-recovery.yml"]
    result = subprocess.run([*command, "--profile", "legacy", *args],
                            cwd=ROOT, env=env, input=stdin, text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise AssertionError(f"Compose command failed: {' '.join(args[:3])}")
    return result.stdout.strip()


def sql(service, database, statement, *, input_sql=False):
    args = ["exec", "-T", service, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-U", "fixture", "-d", database, "-qAt"]
    return (compose(*args, stdin=statement) if input_sql else compose(*args, "-c", statement)).strip()


def bss_sql(statement):
    return sql("bss-db", "bss_fixture", "SET search_path TO broker_session; " + statement)


def mbdc_sql(statement):
    return sql("mbdc-db", "mbdc_fixture", statement)


def wait_for(label, predicate, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (OSError, ValueError):
            pass
        time.sleep(0.15)
    raise AssertionError(f"Timed out waiting for {label}")


def checked(base, path, *, code=200, method="GET", token=None, data=None):
    status, payload, headers = request(base, path, method=method, token=token, data=data)
    expected = code if isinstance(code, (list, tuple, set)) else [code]
    # Credential-bearing query strings and payloads are excluded from diagnostics.
    assert status in expected, f"{method} {path.split('?')[0]} returned HTTP {status}, expected {expected}"
    return payload, headers


def owner(path="/status", **kwargs):
    return checked(BSS, "/owner/v1/kite" + path, token=OWNER, **kwargs)[0]


def s1(path, **kwargs):
    return checked(S1, "/api/v1" + path, token=MGMT, **kwargs)[0]


def sentinel_status():
    return checked(SENTINEL, "/status")[0]


def mock_state():
    return checked(MOCK, "/control/state")[0]


def count(name):
    return mock_state()["counts"].get(name, 0)


def control(**value):
    checked(MOCK, "/control", method="POST", data=value)


def refetch(service, enabled):
    compose("up", "-d", "--force-recreate", "--no-deps", service, issuer=enabled)
    wait_for("BSS database readiness", lambda: request(BSS, "/actuator/health/readiness")[0] == 200)


def callback_url():
    response = owner("/login", method="POST", data={})
    internal = urllib.parse.urlsplit(response["loginUrl"])
    # This endpoint models the redirect echo after a simulated manual login.
    assert internal.hostname == "mock" and internal.path == "/connect/login"
    echo, _ = checked(MOCK, internal.path + "?" + internal.query)
    return "/callback/v1/kite?" + echo["callbackQuery"]


def callback(path):
    payload, headers = checked(BSS, path)
    assert "no-store" in headers["Cache-Control"]
    assert "accessToken" not in payload and "apiSecret" not in payload
    return payload


def login():
    result = callback(callback_url())
    assert result["outcome"] == "COMMITTED"
    return result["generation"]


def active(generation):
    meta = owner()
    return meta if meta["generation"] == generation and meta["state"] == "ACTIVE" and meta["usable"] else None


def socket_for(token):
    return next((socket for socket in mock_state()["sockets"] if token in socket["subscriptions"]), None)


def consumers_ready(generation):
    return (s1("/broker-session/kite/status")["generation"] == generation
            and s1("/broker-session/kite/status")["usable"]
            and sentinel_status().get("generation") == generation
            and sentinel_status().get("connected")
            and len(mock_state()["sockets"]) == 2)


def assert_quiet_broker():
    broker = mock_state()
    assert broker["counts"].get("prohibited", 0) == 0
    assert broker["counts"].get("over_budget", 0) == 0
    assert broker["maxOpenSockets"] <= 3
    return broker


def stopped(service):
    cid = compose("ps", "-aq", service)
    if not cid:
        return True
    return subprocess.check_output(["docker", "inspect", "--format", "{{.State.Running}}", cid],
                                   text=True).strip() == "false"


def fence_s1_gateway():
    assert stopped("mbdc")
    owner_id = mbdc_sql("SELECT owner_id FROM live_gateway_ownership WHERE singleton")
    if owner_id:
        if mbdc_sql("SELECT to_regclass('gateway_execution')"):
            # Only this stopped disposable container has access to its mock socket.
            # Record the fence without certifying coverage or retiring prior evidence.
            mbdc_sql(f"""
                WITH fenced AS (
                    UPDATE gateway_execution SET fenced_at=clock_timestamp(), fence_receipt=gen_random_uuid()
                    WHERE owner_id='{owner_id}' AND fenced_at IS NULL RETURNING generation,owner_id
                )
                DELETE FROM live_gateway_ownership c USING fenced f
                WHERE c.singleton AND c.owner_id=f.owner_id AND c.generation=f.generation""")
            assert not mbdc_sql("SELECT owner_id FROM live_gateway_ownership WHERE singleton")
        else:
            mbdc_sql(f"DELETE FROM live_gateway_ownership WHERE singleton AND owner_id = '{owner_id}'")


def record(path, check, **details):
    entry = {"check": check, "utc": dt.datetime.now(dt.timezone.utc).isoformat(), **details}
    with Path(path).open("a", encoding="utf-8") as log:
        log.write(json.dumps(entry, sort_keys=True) + "\n")
    print(check, json.dumps(details, sort_keys=True), flush=True)
