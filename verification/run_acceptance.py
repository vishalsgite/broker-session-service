"""Run broker-free verification against the packaged Compose services."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import json
from pathlib import Path
import time
import urllib.parse
import uuid

from fixture_driver import (
    BSS, MOCK, S1, LEGACY, SENTINEL, OWNER, MBDC, SENT, MGMT, TOKEN, SENT_TOKEN, FILES, ROOT,
    compose, sql, bss_sql, mbdc_sql, wait_for, checked, owner, s1, sentinel_status, mock_state, count, control,
    refetch, callback_url, callback, login, active, socket_for, consumers_ready, assert_quiet_broker,
    stopped, fence_s1_gateway, record, request,
)
from lifecycle_faults import faults, audit


def legacy_login_route():
    result, _ = checked(LEGACY, "/api/v1/auth/kite/login-url")
    assert urllib.parse.urlsplit(result["loginUrl"]).path == "/connect/login"

def port_fenced(url):
    try:
        request(url, "/api/v1/auth/kite/login-url", timeout=1)
        return False
    except OSError:
        return True


def migration(out):
    databases = sql("mbdc-db", "mbdc_fixture", "SELECT datname FROM pg_database WHERE datname = 'mbdc_legacy'")
    if not databases:
        sql("mbdc-db", "mbdc_fixture", "CREATE DATABASE mbdc_legacy")
    refetch("bss", False)
    checked(BSS, "/owner/v1/kite/login", code=503, method="POST", token=OWNER)
    compose("up", "-d", "legacy", "mbdc", "sentinel", issuer=False)
    wait_for("legacy actuator", lambda: request(LEGACY, "/actuator/health/liveness")[0] == 200, 120)
    wait_for("S1 actuator", lambda: request(S1, "/actuator/health/liveness")[0] == 200, 120)
    before = count("exchange")
    legacy_login_route()
    assert count("exchange") == before
    compose("stop", "legacy")
    assert stopped("legacy") and port_fenced(LEGACY)
    retired = request(S1, "/api/v1/auth/kite/login-url", token=MGMT)[0]
    assert retired in (403, 404), retired
    wait_for("upgraded S1 to detect missing session",
             lambda: s1("/broker-session/kite/status")["state"] == "WAITING_FOR_AUTH")
    record(out, "BSS-14 cutover", legacyLoginRouteReachable=True, legacyExchangeDelta=0, oldProcessStopped=True, oldRouteUnreachable=True,
           upgradedOldRouteStatus=retired, bssIssuanceInitiallyFenced=True)
    refetch("bss", True)


def issuance(out):
    candidate = callback_url()
    checked(BSS, "/owner/v1/kite/login", code=409, method="POST", token=OWNER)
    before = count("exchange")
    control(faults={"exchange": "slow"})
    with ThreadPoolExecutor(max_workers=3) as workers:
        responses = list(workers.map(callback, [candidate] * 3))
    control(faults={"exchange": "ok"})
    committed = callback(candidate)
    generation = committed["generation"]
    assert committed["outcome"] == "COMMITTED" and generation > 0
    assert all(result["outcome"] in {"COMMITTED", "EXCHANGING"} for result in responses)
    assert count("exchange") == before + 1
    assert int(bss_sql("SELECT count(*) FROM broker_session WHERE status = 'ACTIVE'")) == 1
    record(out, "BSS-01", generation=generation, exchangeDelta=1, callbacks=4,
           duplicateOutcomes=[result["outcome"] for result in responses], postCommitDuplicate=committed["outcome"])
    record(out, "BSS-07 concurrency", secondIntent=409, exchangeDelta=1)
    assert_quiet_broker()


def consumers(out):
    generation = owner()["generation"]
    wait_for("both packaged consumers with a single generation", lambda: consumers_ready(generation), 70)
    creds = []
    for access in (MBDC, SENT):
        body, headers = checked(BSS, "/internal/v1/kite/credentials?generation=" + str(generation), token=access)
        assert "no-store" in headers["Cache-Control"]
        assert not {"apiSecret", "encryptionKey", "refreshToken"} & body.keys()
        creds.append(body)
    assert creds[0]["apiKey"] == creds[1]["apiKey"] and creds[0]["accessToken"] == creds[1]["accessToken"]
    assert creds[0]["status"]["session"]["sessionId"] == creds[1]["status"]["session"]["sessionId"]
    peers = mock_state()["sockets"]
    assert len({peer["id"] for peer in peers}) == 2 and len({peer["brokerGeneration"] for peer in peers}) == 1
    record(out, "BSS-02", generation=generation, sameCredential=True, sockets=peers)

def active_minute():
    # V62 requires an applied snapshot. Wait for a whole, closed minute of the
    # disposable session after that activation, even when the token is unchanged.
    window = mbdc_sql(f"""
        WITH period AS (SELECT date_trunc('minute',now()) AS stop)
        SELECT to_char((stop - interval '1 minute') AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS"Z"'),
               to_char(stop AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS"Z"')
        FROM kite_contract_vintage, period
        WHERE instrument_token={TOKEN} AND trading_symbol='TESTEQ'
          AND valid_from <= stop - interval '1 minute' AND available_at <= now()
          AND valid_to IS NULL""")
    if window:
        assert len(window.splitlines()) == 1
        return window.split("|")


def data_and_restart(out):
    generation = owner()['generation']
    wait_for('both consumers before data verification', lambda: consumers_ready(generation))
    canonical = wait_for("fixture equity mapping", lambda: mbdc_sql(
        f"SELECT canonical_instrument_id FROM provider_instrument_mappings WHERE provider='KITE' "
        f"AND provider_instrument_id='{TOKEN}' AND mapping_status='ACTIVE'"), 600)
    current = bool(mbdc_sql("SELECT to_regclass('kite_contract_vintage')"))
    if current:
        wait_for("applied fixture master", lambda: mbdc_sql(
            f"SELECT activation FROM kite_contract_vintage WHERE instrument_token={TOKEN} AND valid_to IS NULL"), 600)
    sql("mbdc-db", "mbdc_fixture", (FILES / "seed-mbdc.sql").read_text(), input_sql=True)
    start, stop = (wait_for("closed mapped minute", active_minute, 150) if current
                   else ("2026-12-17T03:45:00Z", "2026-12-17T03:46:00Z"))
    s1("/subscriptions/manual", method="POST", code=202,
       data=[{"instrumentToken": TOKEN, "tradingSymbol": "TESTEQ", "exchange": "NSE", "mode": "LTP"}])
    s1_peer = wait_for("MBDC synthetic equity subscription", lambda: socket_for(TOKEN))
    sentinel_peer = wait_for("Sentinel synthetic equity subscription", lambda: socket_for(SENT_TOKEN))
    assert s1_peer["id"] != sentinel_peer["id"] and TOKEN not in sentinel_peer["subscriptions"]

    if count('binary_fixture') == 0:
        control(emit=[TOKEN])
    tick = wait_for("normalized TimescaleDB tick", lambda: mbdc_sql(
        f"SELECT instrument_token, last_price, canonical_instrument_id FROM market_ticks WHERE instrument_token={TOKEN}"))
    sql_token, sql_price, sql_canonical = tick.splitlines()[0].split("|")
    assert int(sql_token) == TOKEN and Decimal(sql_price) == Decimal("123.45") and sql_canonical == canonical
    kafka = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                    "--bootstrap-server", "kafka:9092", "--topic", "marketdata.ticks.normalized", "--from-beginning",
                    "--timeout-ms", "12000", "--max-messages", "1")
    wire = json.loads(kafka.splitlines()[0])
    assert wire["payload"]["instrumentToken"] == TOKEN and wire["metadata"]["canonicalInstrumentId"] == canonical
    assert wire["payload"]["lastPrice"] == 123.45
    record(out, "BSS-13", syntheticFrames=count("binary_fixture"), sql=tick.splitlines()[0],
           kafkaToken=wire["payload"]["instrumentToken"], kafkaCanonicalId=wire["metadata"]["canonicalInstrumentId"])

    historic = count("historical")
    job = s1("/historical/backfill", method="POST", code=(200, 202),
             data={"instrumentToken": TOKEN, "tradingSymbol": "TESTEQ", "fromTimestamp": start,
                   "toTimestamp": stop, "timeFrame": "ONE_MINUTE", "isDerivative": False})
    wait_for("authorized historical wire call", lambda: count("historical") > historic)
    history = [item for item in mock_state()["events"] if item["event"] == "historical"][-1]
    assert history["brokerGeneration"] == s1_peer["brokerGeneration"]
    record(out, "BSS-12 packaged history", request=history, jobId=job)

    checked(SENTINEL, "/unsubscribe", method="POST", data=[SENT_TOKEN])
    wait_for("Sentinel unsubscribe", lambda: socket_for(SENT_TOKEN) is None)
    assert socket_for(TOKEN)["id"] == s1_peer["id"]
    s1("/subscriptions/manual", method="DELETE", code=204, data=[TOKEN])
    wait_for("MBDC unsubscribe", lambda: socket_for(TOKEN) is None)
    checked(SENTINEL, "/subscribe", method="POST", data=[SENT_TOKEN])
    wait_for("Sentinel resubscribe", lambda: socket_for(SENT_TOKEN))
    before = count("revoke"), count("exchange")
    compose("stop", "sentinel")
    wait_for("one consumer remains", lambda: len(mock_state()["sockets"]) == 1)
    assert active(generation) and (count("revoke"), count("exchange")) == before
    record(out, "BSS-03", generation=generation, unrelatedSocketKept=True, unsubscribeCounts=count("unsubscribe"),
           sessionExchangeAndRevocationUnchanged=True)


def restarts(out):
    generation = owner()["generation"]
    before = count("revoke"), count("exchange")
    compose("start", "sentinel")
    wait_for("Sentinel restart", lambda: consumers_ready(generation))
    compose("restart", "bss")
    wait_for("BSS restart reached readiness", lambda: request(BSS, "/actuator/health/readiness")[0] == 200)
    wait_for("BSS restart with persisted generation", lambda: consumers_ready(generation) and active(generation), 90)
    compose("stop", "-t", "30", "mbdc")
    fence_s1_gateway()
    assert next(row for row in owner("/socket-owners") if row["consumerId"] == "mbdc")["instanceId"] is None
    compose("start", "mbdc")
    wait_for("MBDC restart with persisted generation", lambda: consumers_ready(generation), 120)
    assert (count("revoke"), count("exchange")) == before
    record(out, "BSS-04", generation=generation, restarted=["sentinel", "bss", "mbdc"], exchangeDelta=0)
    record(out, "BSS-05 startup", generation=generation, discovery="poll", resumedAfterRestart=True)
    budget_and_outage(out, generation)


def budget_and_outage(out, generation):
    other = checked(BSS, "/internal/v1/kite/socket-owner", method="POST", code=409, token=MBDC,
                    data={"instanceId": str(uuid.uuid4())})[0]
    assert other["code"] == "SOCKET_OWNER_ALREADY_CLAIMED"
    before = count("socket_open")
    s1("/connectivity/reconnect", method="POST", code=202)
    wait_for("force reconnect without exceeding slots", lambda: count("socket_open") == before + 1)
    assert_quiet_broker()

    old = next(row for row in owner("/socket-owners") if row["consumerId"] == "sentinel")
    compose("kill", "-s", "SIGKILL", "sentinel")
    assert stopped("sentinel")
    wait_for("mock observed crashed Sentinel transport close", lambda: len(mock_state()["sockets"]) == 1)
    compose("start", "sentinel")
    wait_for("new Sentinel has looked up durable generation", lambda: sentinel_status().get("generation") == generation)
    assert not sentinel_status()["connected"]
    compose("stop", "sentinel")
    assert stopped("sentinel")
    owner("/socket-owner/fence", method="POST", code=204, data={"consumerId": "sentinel", "instanceId": old["instanceId"]})
    compose("start", "sentinel")
    wait_for("Sentinel admitted after external fence", lambda: consumers_ready(generation))
    broker = assert_quiet_broker()
    record(out, "BSS-11", competingClaim=409, highWater=broker["maxOpenSockets"], activeAfterReconnect=len(broker["sockets"]),
           crashAllocationHeldUntilExplicitFence=True)

    compose("pause", "bss")
    try:
        wait_for("authorized MBDC cache during outage", lambda:
                 s1("/broker-session/kite/status")["state"] == "BSS_UNAVAILABLE_CACHED", 5)
        assert sentinel_status()["usable"]
        record(out, "BSS-10 bounded outage", generation=generation, bothConsumersStillAuthorized=True)
        wait_for("bounded local authorization closes both feeds", lambda: not mock_state()["sockets"], 15)
    finally:
        compose("unpause", "bss")
    wait_for("both feeds reconciled after BSS outage", lambda: consumers_ready(generation), 60)
    record(out, "BSS-10 outage deadline", generation=generation, expiredLocalAuthorizationClosedBoth=True)


def rollback(out):
    assert stopped("legacy") and port_fenced(LEGACY)
    original = owner()["generation"]
    refetch("bss", False)
    checked(BSS, "/owner/v1/kite/login", code=503, method="POST", token=OWNER)
    compose("stop", "-t", "30", "mbdc", "sentinel")
    assert stopped("mbdc") and stopped("sentinel")
    compose("start", "legacy")
    wait_for("legacy rollback readiness", lambda: request(LEGACY, "/actuator/health/liveness")[0] == 200, 120)
    before = count("exchange")
    legacy_login_route()
    assert count("exchange") == before and owner()["generation"] == original
    compose("stop", "legacy")
    assert stopped("legacy") and port_fenced(LEGACY)
    record(out, "BSS-14 rollback", bssFencedBeforeLegacyStart=True, legacyLoginRouteReachable=True, legacyExchangeDelta=0, restoredSnapshot=False,
           bssPersistedGeneration=original, legacyRefenced=True)
    assert_quiet_broker()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["all", "migration", "issuance", "consumers", "data_and_restart", "restarts", "faults", "audit", "rollback"], default="all")
    parser.add_argument("--output", type=Path, default=ROOT / "fixture-output" / "acceptance.jsonl")
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    for name in ("migration", "issuance", "consumers", "data_and_restart", "restarts", "faults", "audit", "rollback"):
        if args.phase in {"all", name}:
            globals()[name](args.output)
    final = assert_quiet_broker()
    (args.output.parent / f"mock-observations-{args.phase}.json").write_text(json.dumps(final, indent=2), encoding="utf-8")
