"""Fault cases for the packaged authority and its independent consumers."""
import json
import re
import time
import urllib.parse
import uuid

from fixture_driver import (
    BSS, S1, OWNER, MBDC, SENT, MGMT, compose, bss_sql, wait_for, checked, owner, s1, sentinel_status,
    mock_state, count, control, callback_url, callback, login, active, consumers_ready, assert_quiet_broker, record, request,
)


def no_credentials(generation):
    for client in (MBDC, SENT):
        body, headers = checked(BSS, f"/internal/v1/kite/credentials?generation={generation}", token=client, code=409)
        assert "accessToken" not in body and "no-store" in headers["Cache-Control"]


def recover(result):
    operation = owner()["operationId"]
    if "attemptId" in result:
        assert operation == result["attemptId"]
    elif "operationId" in result:
        assert operation == result["operationId"]
    owner("/recover", method="POST", code=204, data={"operationId": operation})


def faults(out):
    generation = owner()["generation"]
    if not active(generation):
        generation = login()
    wait_for("both consumers at fault-test start", lambda: consumers_ready(generation))
    for scenario in ("timeout", "network", "rate", "server", "plain-403"):
        previous = count("profile")
        control(faults={"profile": scenario})
        result = wait_for("typed degraded status " + scenario, lambda: degraded(generation, previous))
        assert result["usable"]
        checked(BSS, f"/internal/v1/kite/credentials?generation={generation}", token=MBDC)
        record(out, "BSS-06 degrade", scenario=scenario, generation=generation, state=result["state"], usable=True)
        control(faults={"profile": "ok"})
        wait_for("profile verified after " + scenario, lambda: active(generation), 15)

    old = generation
    before = count("profile")
    control(faults={"profile": "slow-invalid"})
    wait_for("old-generation profile started", lambda: count("profile") > before
             and any(event.get("scenario") == "slow-invalid" for event in mock_state()["events"]))
    control(faults={"profile": "ok"})
    generation = login()
    assert generation == old + 1
    checked(BSS, "/internal/v1/kite/recheck", method="POST", token=MBDC, code=204, data={"generation": old})
    time.sleep(0.75)
    assert active(generation)
    wait_for("both consumers switched generation", lambda: consumers_ready(generation))
    record(out, "BSS-09 rotation", previous=old, current=generation, staleProfileRejectedNewGeneration=False)

    control(faults={"profile": "invalid"})
    wait_for("typed invalidation", lambda: owner()["state"] == "INVALID")
    no_credentials(generation)
    wait_for("both consumers stopped after confirmed invalidation", lambda: not mock_state()["sockets"])
    control(faults={"profile": "ok"})
    record(out, "BSS-06 confirmed rejection", generation=generation, status="INVALID", sockets=0)

    generation = login()
    wait_for("generation active before forcing hard expiry", lambda: consumers_ready(generation))
    bss_sql(f"UPDATE broker_session SET expires_at = now() WHERE generation = {generation}")
    wait_for("hard expiry", lambda: owner()["state"] == "EXPIRED")
    no_credentials(generation)
    wait_for("upgraded S1 sees expiry", lambda: s1("/broker-session/kite/status")["state"] == "EXPIRED")
    wait_for("expired session drained", lambda: not mock_state()["sockets"])
    record(out, "BSS-06 and BSS-10 hard expiry", generation=generation, credentialsDenied=True, sockets=0)

    generation = login()
    wait_for("generation active before ambiguous replacement", lambda: consumers_ready(generation))
    control(faults={"exchange": "drop"})
    path = callback_url()
    before = count("exchange")
    result = callback(path)
    assert result["outcome"] == "EXCHANGE_UNKNOWN" and callback(path) == result
    assert count("exchange") == before + 1 and owner()["generation"] == generation
    no_credentials(generation)
    wait_for("ambiguous replacement withdraws both feeds", lambda: not mock_state()["sockets"])
    checked(BSS, "/owner/v1/kite/login", code=409, method="POST", token=OWNER)
    record(out, "BSS-07 lost exchange response", outcome=result["outcome"], exchangeDelta=1,
           unchangedGeneration=generation, priorCredentialDenied=True)
    recover(result)
    control(faults={"exchange": "ok"})

    bss_sql("""
        CREATE OR REPLACE FUNCTION broker_session.fixture_fail_insert() RETURNS trigger LANGUAGE plpgsql AS
        $$ BEGIN RAISE EXCEPTION 'synthetic persistence failure'; END; $$;
        CREATE TRIGGER fixture_fail_insert BEFORE INSERT ON broker_session.broker_session FOR EACH ROW
        EXECUTE FUNCTION broker_session.fixture_fail_insert()
        """)
    try:
        before = count("exchange")
        result = callback(callback_url())
        assert result["outcome"] == "EXCHANGE_UNKNOWN" and owner()["generation"] == generation
        assert count("exchange") == before + 1
        no_credentials(generation)
        assert bss_sql("SELECT count(*) FROM broker_session.broker_session WHERE status IN ('ACTIVE','DEGRADED')") == "0"
    finally:
        bss_sql("DROP TRIGGER fixture_fail_insert ON broker_session.broker_session")
    record(out, "BSS-07 persistence failure", generation=generation, outcome=result["outcome"], activeRows=0)
    recover(result)

    for scenario in ("wrong-account", "wrong-app"):
        control(faults={"exchange": scenario})
        rejected = callback(callback_url())
        assert rejected["outcome"] == "IDENTITY_MISMATCH" and owner()["generation"] == generation
        assert callback_duplicate_is_safe(rejected)
        record(out, "BSS-08 identity", scenario=scenario, generation=generation, outcome=rejected["outcome"])
    control(faults={"exchange": "ok"})
    first = callback_url()
    confirmed = callback(first)
    second = callback_url()
    first_params = urllib.parse.parse_qs(urllib.parse.urlsplit(first).query)
    second_params = urllib.parse.parse_qs(urllib.parse.urlsplit(second).query)
    second_params["request_token"] = first_params["request_token"]
    before = count("exchange")
    replay, _ = checked(BSS, "/callback/v1/kite?" + urllib.parse.urlencode(second_params, doseq=True), code=400)
    assert replay["code"] == "REQUEST_TOKEN_REPLAY" and count("exchange") == before
    assert confirmed["outcome"] == "COMMITTED"
    generation = callback(second)["generation"]
    record(out, "BSS-08 replay", rejected=True, exchangeDelta=0, nextGeneration=generation)

    wait_for("both consumers before local withdrawal", lambda: consumers_ready(generation))
    deletes = count("revoke")
    local = owner("/revoke", method="POST", data={"generation": generation, "mode": "LOCAL"})
    assert local["outcome"] == "LOCAL_WITHDRAWN" and count("revoke") == deletes
    no_credentials(generation)
    wait_for("local access withdrawal closes both feeds", lambda: not mock_state()["sockets"])
    record(out, "BSS-09 local withdrawal", generation=generation, brokerDeleteDelta=0)

    generation = login()
    wait_for("both consumers before ambiguous revocation", lambda: consumers_ready(generation))
    control(faults={"revoke": "drop"})
    unknown = owner("/revoke", method="POST", data={"generation": generation, "mode": "BROKER"})
    assert unknown["outcome"] == "REVOKE_UNKNOWN" and owner()["state"] == "REVOKE_UNKNOWN"
    no_credentials(generation)
    wait_for("revocation uncertainty closes both feeds", lambda: not mock_state()["sockets"])
    recover(unknown)
    control(faults={"revoke": "ok"})
    record(out, "BSS-09 uncertain broker logout", generation=generation, outcome=unknown["outcome"])

    generation = login()
    wait_for("both consumers before broker revocation", lambda: consumers_ready(generation))
    deletes = count("revoke")
    revoked = owner("/revoke", method="POST", data={"generation": generation, "mode": "BROKER"})
    assert revoked["outcome"] == "BROKER_REVOKED" and count("revoke") == deletes + 1
    no_credentials(generation)
    wait_for("broker revocation reached consumers", lambda: not mock_state()["sockets"]
             and not s1("/broker-session/kite/status")["usable"] and not sentinel_status()["usable"])
    record(out, "BSS-09 confirmed broker logout", generation=generation, brokerDeleteDelta=1, sockets=0)
    assert_quiet_broker()


def degraded(generation, profile_count):
    status = owner()
    return status if status["state"] == "DEGRADED" and status["generation"] == generation and count("profile") > profile_count else None


def callback_duplicate_is_safe(result):
    return result.get("generation") is None and result.get("attemptId") is not None


def audit(out):
    generation = owner()["generation"]
    if not active(generation):
        generation = login()
    wait_for("both sockets for provider error redaction", lambda: consumers_ready(generation))
    control(echoCredential=True)
    wait_for("MBDC handled broker control error", lambda:
             "Kite reported a WebSocket control error" in compose("logs", "--no-color", "--tail=100", "mbdc"))
    checks = [
        ("/owner/v1/kite/login", None, "POST", 401),
        ("/owner/v1/kite/revoke", MBDC, "POST", 403),
        ("/owner/v1/kite/login", SENT, "POST", 403),
        ("/internal/v1/kite/credentials?generation=" + str(generation), None, "GET", 401),
        ("/internal/v1/kite/credentials?generation=" + str(generation), OWNER, "GET", 403),
        ("/internal/v1/kite/status", "fixture_invalid_token_000000000000", "GET", 401),
        ("/callback/v1/kite?bss_intent=invalid&request_token=fixture-request-unbound&status=success", None, "GET", 400),
        ("/actuator/health/readiness", None, "GET", 200),
    ]
    for path, token, method, code in checks:
        body, headers = checked(BSS, path, token=token, method=method, code=code)
        assert "no-store" in headers["Cache-Control"]
        assert "accessToken" not in json.dumps(body)
    record(out, "BSS-08 unauthorized", routeChecks=len(checks), forbiddenCredentials=True)

    body, _ = checked(BSS, f"/internal/v1/kite/credentials?generation={generation}", token=MBDC)
    token = body["accessToken"]
    encrypted = bss_sql(f"""
        SELECT octet_length(encrypted_token) > 38 AND position(convert_to('fixture-access-', 'UTF8') in encrypted_token) = 0
        FROM broker_session.broker_session WHERE generation = {generation}
        """)
    assert encrypted == "t"
    bss_sql(f"""
        UPDATE broker_session.broker_session SET encrypted_token = set_byte(encrypted_token, 1, 255 - get_byte(encrypted_token, 1))
        WHERE generation = {generation}
        """)
    no_credentials(generation)
    assert owner()["state"] == "CORRUPT"
    wait_for("corrupt state drained sockets", lambda: not mock_state()["sockets"])

    routes, _ = checked(S1, "/actuator/mappings")
    beans, _ = checked(S1, "/actuator/beans")
    route_dump, bean_dump = json.dumps(routes), json.dumps(beans)
    assert "/api/v1/broker-session/kite/status" in route_dump
    assert "/api/v1/auth/kite" not in route_dump
    assert "HttpBrokerSessionClient" in bean_dump
    banned = ["KiteAuthService", "KiteConnectAuthProvider", "AuthSessionScheduler", "JdbcAccessTokenRepository",
              "AesTokenEncryptionService", "AesEncryptionConfig", "KiteAuthController", "AuthCallbackValidator"]
    assert all(name not in bean_dump for name in banned)
    assert mbdc_legacy_rows_are_inert()
    record(out, "BSS-15 runtime audit", retiredRoutesAbsent=True, bannedOwnerClassesAbsent=banned, remoteClientPresent=True)

    logs = compose("logs", "--no-color", "bss", "mbdc", "mock", "sentinel")
    assert token not in logs
    assert not re.search(r"fixture-(access|request)-[0-9a-f]{32}|generated security password|"
                         r"fixture-api-secret|fixture_(owner|mbdc|sentinel)_auth_only", logs)
    broker = assert_quiet_broker()
    record(out, "BSS-16", checkedRoutes=len(checks), encryptedAtRest=True, corruptCiphertext="CORRUPT",
           credentialEchoFrames=count("credential_echo_fixture"), exposedFixtureCredentialCount=0, prohibitedBrokerRequests=broker["counts"].get("prohibited", 0))


def mbdc_legacy_rows_are_inert():
    from fixture_driver import mbdc_sql
    return mbdc_sql("SELECT to_regclass('public.auth_session_tokens')") == "auth_session_tokens"
