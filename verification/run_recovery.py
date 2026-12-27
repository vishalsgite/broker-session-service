"""Run recovery acceptance against a fresh, isolated BSS/MBDC/Sentinel project."""
import argparse
import datetime as dt
from decimal import Decimal
import hashlib
import json
import os
import uuid

os.environ["BSS_RECOVERY_FIXTURE"] = "1"

from fixture_driver import (
    BSS, MBDC, MGMT, SENT, S1, TOKEN, SENT_TOKEN, FILES, ROOT,
    active, assert_quiet_broker, bss_sql, callback, callback_url, checked, compose, control, count, login,
    mbdc_sql, mock_state, owner, record, request, s1, sentinel_status, socket_for, sql, wait_for, stopped, fence_s1_gateway,
)
from run_acceptance import active_minute
from make_recovery_manifest import BANKNIFTY, FUTURE, NIFTY, OPTION, VIX

ACCEPTED = {
    "initial": 12500,
    "after-reset": 12501,
    "after-late-close": 12502,
    "after-upgrade-rotation": 12503,
    "after-suspension": 12504,
}
GAPS = {"before-reset-replacement": 12511, "while-close-unconfirmed": 12512}
ALLOWED = {NIFTY, VIX, OPTION, FUTURE}


def event(kind, **filters):
    return next((entry for entry in reversed(mock_state()["events"])
                 if entry["event"] == kind and all(entry.get(k) == v for k, v in filters.items())), None)


def connected(label, *, different=None, seconds=60):
    def probe():
        peer = socket_for(NIFTY)
        if not peer or peer["id"] == different or VIX not in peer["subscriptions"]:
            return None
        assert set(peer["subscriptions"]) <= ALLOWED
        return peer
    return wait_for(label, probe, seconds)


def session_seen(generation):
    status = s1("/broker-session/kite/status")
    return status["usable"] and status["generation"] == generation


def sentinel_peer(generation):
    def probe():
        status = sentinel_status()
        if status["connected"] and status["generation"] == generation:
            return socket_for(SENT_TOKEN)
        return None
    return wait_for("Sentinel's independent feed", probe)


def send_quote(label, expected, *, sentinel=None):
    price = (ACCEPTED | GAPS)[label]
    before = sentinel_status().get("binaryQuotes", 0)
    control(quotes=[{"instrument": NIFTY, "price": price, "label": label, "indexClock": label == "after-suspension"},
                    {"instrument": SENT_TOKEN, "price": price, "label": label + "-sentinel"}])
    sent = [item["socket"] for item in mock_state()["events"]
            if item["event"] == "quote_written" and item["quote"] == label]
    assert sent == ([] if expected is None else [expected]), (label, sent)
    if sentinel is not None:
        wait_for("Sentinel received fixture quote " + label, lambda: sentinel_status()["binaryQuotes"] > before)
        assert socket_for(SENT_TOKEN)["id"] == sentinel


def start(out):
    wait_for("MBDC actuator", lambda: request(S1, "/actuator/health/liveness")[0] == 200, 180)
    scope = s1("/subscriptions/live-scope")
    assert scope["restricted"] and scope["gateway"] and scope["deploymentPolicy"] == "SINGLE_UNDERLYING"
    assert scope["manifestSha256"] == hashlib.sha256((FILES / "recovery-manifest.json").read_bytes()).hexdigest()
    wait_for("pinned canonical index mappings", lambda: mbdc_sql(
        f"SELECT count(*) FROM provider_instrument_mappings WHERE provider='KITE' AND mapping_status='ACTIVE' "
        f"AND provider_instrument_id IN ('{NIFTY}','{VIX}','{OPTION}','{FUTURE}','{TOKEN}')") == "5", 1200)
    sql("mbdc-db", "mbdc_fixture", (FILES / "seed-mbdc.sql").read_text(), input_sql=True)
    generation = owner()["generation"]
    if generation == 0:
        assert not owner()["usable"]
        path = callback_url()
        first = callback(path)
        assert first["outcome"] == "COMMITTED" and first["generation"] == 1
        generation = first["generation"]
        assert callback(path) == first and count("exchange") == 1
        record(out, "R1 committed callback", generation=generation, duplicateExchange=False, mockExchangeCount=1)
    else:
        assert generation == 1 and active(generation) and count("exchange") == 1
        assert bss_sql("SELECT count(*) FROM login_intent WHERE outcome = 'COMMITTED' AND generation = 1") == "1"
    wait_for("S1 consumer sees the committed session", lambda: session_seen(generation))
    sentinel = sentinel_peer(generation)
    s1("/subscriptions/reconcile", method="POST", code=(200, 202))
    mbdc = connected("restricted subscribed S1")
    assert mbdc["id"] != sentinel["id"] and set(mbdc["subscriptions"]).isdisjoint(sentinel["subscriptions"])
    assert mbdc["brokerGeneration"] == sentinel["brokerGeneration"]
    views = [checked(BSS, "/internal/v1/kite/status", token=key)[0] for key in (MBDC, SENT)]
    assert all(view["session"]["generation"] == generation for view in views)
    assert views[0]["session"]["sessionId"] == views[1]["session"]["sessionId"] and [view["socketSlots"] for view in views] == [2, 1]
    checked(BSS, "/internal/v1/kite/socket-owner", token=MBDC, code=409,
            method="POST", data={"instanceId": str(uuid.uuid4())})
    checked(BSS, "/internal/v1/kite/socket-owner", code=401,
            method="POST", data={"instanceId": str(uuid.uuid4())})
    bad = [{"instrumentToken": BANKNIFTY, "tradingSymbol": "NIFTY BANK", "exchange": "NSE", "mode": "FULL"}]
    manual_status, _, _ = request(S1, "/api/v1/subscriptions/manual", method="POST", token=MGMT, data=bad)
    assert manual_status in (400, 403) and socket_for(BANKNIFTY) is None
    send_quote("initial", mbdc["id"], sentinel=sentinel["id"])
    record(out, "R1 shared generation and restricted scope", generation=generation, mockExchangeCount=1,
           mbdc=mbdc, sentinel=sentinel, sharedSessionId=True, duplicateExchange=False,
           competingOwnerStatus=409, unauthorizedClaimStatus=401, unpinnedManualStatus=manual_status,
           manifestSha256=scope["manifestSha256"])


def reset(out):
    generation = owner()["generation"]
    old = connected("S1 before abrupt reset")
    sentinel = sentinel_peer(generation)["id"]
    control(holdUpgrade="reset-replacement")
    control(peer={"id": old["id"], "reset": True})
    wait_for("broker issued targeted RST", lambda: event("socket_reset", socket=old["id"]))
    pending = wait_for("one replacement upgrade behind reset gate",
                       lambda: event("upgrade_wait", gate="reset-replacement"))
    send_quote("before-reset-replacement", None, sentinel=sentinel)
    control(releaseGate="reset-replacement")
    new = connected("S1 subscribed after abrupt reset", different=old["id"])
    assert new["id"] == pending["socket"] and session_seen(generation) and count("exchange") == generation
    send_quote("after-reset", new["id"], sentinel=sentinel)
    record(out, "R2 established socket RST recovery", generation=generation,
           oldSocket=old["id"], replacementSocket=new["id"], sentinelSocket=sentinel,
           gapOffers=1, unauthorizedAttempts=0)


def late_close(out):
    generation = owner()["generation"]
    old = connected("S1 before silence")
    sentinel = sentinel_peer(generation)["id"]
    control(peer={"id": old["id"], "silence": True, "closeGate": "late-close"})
    wait_for("S1 watchdog sent close after silence", lambda: event("close_wait", gate="late-close"))
    def local_waiting():
        status = s1("/connectivity/status")[0]
        return status["state"] == "SUSPENDED"
    wait_for("close deadline and no reusable slot", local_waiting, 25)
    assert not event("close_ack", socket=old["id"])
    send_quote("while-close-unconfirmed", old["id"], sentinel=sentinel)
    before = count("socket_open")
    control(releaseGate="late-close")
    wait_for("actual late peer close", lambda: event("close_ack", socket=old["id"]))
    new = connected("S1 subscribed after late peer close", different=old["id"])
    assert count("socket_open") == before + 1 and session_seen(generation) and count("exchange") == generation
    send_quote("after-late-close", new["id"], sentinel=sentinel)
    record(out, "R3 silent transport, close deadline and late acknowledgement", generation=generation,
           oldSocket=old["id"], replacementSocket=new["id"], sentinelSocket=sentinel,
           closeDeadlineObserved=True, noUpgradeBeforeAcknowledgement=True, fencedOldSocketOffers=1)


def rotate_upgrade(out):
    initial = owner()["generation"]
    old = connected("S1 before gated handshake")
    control(holdUpgrade="old-generation-upgrade")
    s1("/connectivity/reconnect", method="POST", code=202)
    pending = wait_for("old-generation upgrade held",
                       lambda: event("upgrade_wait", gate="old-generation-upgrade"))
    assert pending["brokerGeneration"] == old["brokerGeneration"]
    assert not event("socket_open", socket=pending["socket"])
    new_generation = login()
    assert new_generation == initial + 1
    wait_for("S1 observed rotation before old response", lambda: session_seen(new_generation))
    sentinel = sentinel_peer(new_generation)
    control(releaseGate="old-generation-upgrade")
    wait_for("obsolete handshake closed cleanly", lambda: event("close_ack", socket=pending["socket"]))
    new = connected("S1 subscribed using generation after held upgrade", different=old["id"])
    assert new["brokerGeneration"] == sentinel["brokerGeneration"] > pending["brokerGeneration"]
    assert new["id"] != pending["socket"] and not event("subscribe", socket=pending["socket"])
    send_quote("after-upgrade-rotation", new["id"], sentinel=sentinel["id"])
    record(out, "R4 rotation during pending upgrade", previous=initial, generation=new_generation,
           obsoleteSocket=pending["socket"], replacementSocket=new["id"], obsoleteSocketSubscriptions=0)


def rotate_suspension(out):
    initial = owner()["generation"]
    old = connected("S1 before session withdrawal")
    control(peer={"id": old["id"], "closeGate": "suspension"})
    owner("/revoke", method="POST", data={"generation": initial, "mode": "LOCAL"})
    wait_for("S1 suspension close held", lambda: event("close_wait", gate="suspension"))
    assert not s1("/broker-session/kite/status")["usable"]
    assert not event("close_ack", socket=old["id"])
    new_generation = login()
    assert new_generation == initial + 1
    wait_for("S1 saw usable generation before suspension close completed", lambda: session_seen(new_generation))
    sentinel = sentinel_peer(new_generation)
    control(releaseGate="suspension")
    wait_for("peer received suspension close", lambda: event("close_ack", socket=old["id"]))
    new = connected("S1 subscribed after pending suspension", different=old["id"])
    assert new["brokerGeneration"] == sentinel["brokerGeneration"] > old["brokerGeneration"]
    send_quote("after-suspension", new["id"], sentinel=sentinel["id"])
    record(out, "R5 rotation during pending suspension", previous=initial, generation=new_generation,
           oldSocket=old["id"], replacementSocket=new["id"], brokerRevocationCalls=count("revoke"))


def confirmed_ticks():
    manifest = json.loads((FILES / "recovery-manifest.json").read_text())
    canonical = manifest["liveScope"]["underlyings"]["NIFTY 50"]
    expected = [(NIFTY, Decimal(price) / 100, canonical) for price in ACCEPTED.values()]

    def normalize(lines):
        return [(int(token), Decimal(price), uuid_) for token, price, uuid_ in
                (row.split("|") for row in lines.splitlines())]

    def current_sql():
        lines = mbdc_sql(
            f"SELECT instrument_token, last_price, canonical_instrument_id FROM market_ticks "
            f"WHERE instrument_token={NIFTY} ORDER BY last_price")
        return lines if len(lines.splitlines()) >= len(expected) else None

    actual = normalize(wait_for("all recovered ticks persisted in TimescaleDB", current_sql, 75))
    assert actual == sorted(expected), actual
    offsets = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                      "--bootstrap-server", "kafka:9092", "--topic", "marketdata.ticks.normalized")
    assert sum(int(line.rsplit(":", 1)[1]) for line in offsets.splitlines()) == len(expected), offsets
    data = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                   "--bootstrap-server", "kafka:9092", "--topic", "marketdata.ticks.normalized", "--from-beginning",
                    "--consumer-property", "isolation.level=read_committed",
                   "--timeout-ms", "12000", "--max-messages", str(len(expected)))
    records = [json.loads(line, parse_float=Decimal) for line in data.splitlines()]
    assert [(row["payload"]["instrumentToken"], row["payload"]["lastPrice"], row["metadata"]["canonicalInstrumentId"])
            for row in records] == expected
    return actual, records, offsets, hashlib.sha256(data.encode()).hexdigest()


def clock_sample(out, record_data):
    # UTC wall times. The observation only bounds commit visibility.
    def epoch(value):
        if isinstance(value, str):
            return Decimal(str(dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()))
        return Decimal(value)

    sample = event("quote_offered", quote="after-suspension", instrument=NIFTY)
    offer = Decimal(sample["offeredNs"]) / 1_000_000_000
    source = Decimal(sample["exchangeSeconds"])
    payload = record_data["payload"]
    assert epoch(payload["exchangeTimestamp"]) == source
    ingress = epoch(payload["systemIngressTimestamp"])
    emitted = epoch(record_data["metadata"]["timestamp"])
    observed = Decimal(compose("exec", "-T", "mock", "python", "-c",
                               "import time; print(time.time_ns())")) / 1_000_000_000
    assert payload["timestampSource"] == "EXCHANGE_WIRE"
    assert source <= offer < source + 1 and ingress <= emitted <= observed
    record(out, "REAL-07 synthetic index clock sample",
           epochSeconds=[str(t) for t in (source, offer, ingress, emitted, observed)],
           offerToIngressMs=float((ingress-offer)*1000),
           ingressToEventMs=float((emitted-ingress)*1000),
           eventToCommittedReadBoundMs=float((observed-emitted)*1000))


def verify_data(out):
    generation = owner()["generation"]
    assert active(generation)
    peer = connected("S1 after recovery")
    sentinel = sentinel_peer(generation)
    assert peer["brokerGeneration"] == sentinel["brokerGeneration"]
    assert count("revoke") == 0 and count("exchange") == generation
    actual, records, offsets, digest = confirmed_ticks()
    clock_sample(out, records[-1])
    start_time, stop_time = wait_for("closed mapped minute", active_minute, 150)
    before = count("historical")
    job = s1("/historical/backfill", method="POST", code=(200, 202),
             data={"instrumentToken": TOKEN, "tradingSymbol": "TESTEQ", "fromTimestamp": start_time,
                   "toTimestamp": stop_time, "timeFrame": "ONE_MINUTE", "isDerivative": False})
    wait_for("historical request reached the mock", lambda: count("historical") == before + 1, 60)
    assert event("historical", instrument=TOKEN)["brokerGeneration"] == peer["brokerGeneration"]
    def historical_completed():
        status = s1("/historical/jobs/" + job)
        return status if status["state"] == "COMPLETED" and status["totalCandlesPersisted"] == 1 else None
    wait_for("mock history persisted", historical_completed, 60)

    broker = assert_quiet_broker()
    offered = broker["counts"].get("quote_offered", 0)
    written = broker["counts"].get("quote_written", 0)
    assert offered == 14 and written == 13
    assert sentinel_status()["binaryQuotes"] == 7
    assert not event("gate_expired") and all(BANKNIFTY not in entry.get("instruments", []) for entry in broker["events"]
                                            if entry["event"] == "subscribe")
    assert not any(item["event"] == "broker_replay" for item in broker["events"])
    mappings, _ = checked(S1, "/actuator/mappings")
    beans, _ = checked(S1, "/actuator/beans")
    assert "/api/v1/auth/kite" not in json.dumps(mappings)
    assert "/api/v1/broker-session/kite/status" in json.dumps(mappings)
    assert "HttpBrokerSessionClient" in json.dumps(beans)
    assert not any(name in json.dumps(beans) for name in (
        "KiteAuthService", "KiteConnectAuthProvider", "AuthSessionScheduler", "JdbcAccessTokenRepository",
        "AesTokenEncryptionService", "KiteAuthController"))
    assert mbdc_sql("SELECT to_regclass('public.auth_session_tokens')") == "auth_session_tokens"
    record(out, "R6 exact data population, history and owner deletion", generation=generation,
           mbdcOffered=7, mbdcWritten=6, kafkaAccepted=len(records), sqlAccepted=len(actual),
           gaps={"noSocket": 1, "retiredSocketRejected": 1}, sentinelOffered=7, sentinelReceived=7,
           historicalRequests=1, historicalJob=job, historicalCandles=1, normalizedOffsets=offsets, normalizedSha256=digest,
           highWater=broker["maxOpenSockets"], prohibitedCalls=0, excessRequests=0, localKiteIssuer=False)


def shutdown(out):
    generation = owner()["generation"]
    sentinel = sentinel_peer(generation)["id"]
    claims = {entry["consumerId"]: entry["instanceId"] for entry in owner("/socket-owners")}
    assert claims["mbdc"] and claims["sentinel"]
    compose("stop", "-t", "30", "mbdc")
    assert socket_for(NIFTY) is None and socket_for(SENT_TOKEN)["id"] == sentinel
    held = {entry["consumerId"]: entry["instanceId"] for entry in owner("/socket-owners")}
    assert held == claims and active(generation)
    record(out, "R7 shutdown retained unconfirmed allocation", generation=generation, gatewayStopped=True,
           exactMbdcClaimHeld=True, sentinelSocket=sentinel, brokerRevocationCalls=count("revoke"))


def restart(out):
    """Restart actual services and stores. The synthetic upstream stays independent."""
    assert stopped("mbdc")
    prior = [json.loads(line) for line in out.read_text().splitlines()]
    r6 = next(r for r in reversed(prior) if r["check"].startswith("R6 "))
    r7 = next(r for r in reversed(prior) if r["check"].startswith("R7 "))
    generation = r7["generation"]
    assert generation == r6["generation"] == owner()["generation"]
    compose("stop", "-t", "30", "sentinel")
    wait_for("peer confirms both clients disconnected", lambda: not mock_state()["sockets"])
    assert stopped("sentinel")
    fence_s1_gateway()
    # Release only exactly identified dead test processes after real peer closure.
    for claim in owner("/socket-owners"):
        if claim["instanceId"]:
            assert claim["consumerId"] in ("mbdc", "sentinel")
            owner("/socket-owner/fence", method="POST", code=204, data={
                "consumerId": claim["consumerId"], "instanceId": claim["instanceId"]})
    before = count("exchange"), count("revoke")
    stores = ["bss-db", "mbdc-db", "redis", "kafka"]
    compose("stop", "-t", "30", "bss")
    compose("stop", "-t", "30", *stores)
    assert all(stopped(name) for name in ["bss", *stores])
    compose("start", "--wait", "--wait-timeout", "200", *stores, timeout=225)
    compose("start", "bss")
    wait_for("BSS readiness", lambda: request(BSS, "/actuator/health/readiness")[0] == 200, 120)
    wait_for("BSS after all stores restarted", lambda: active(generation), 120)
    compose("start", "mbdc", "sentinel")
    wait_for("MBDC liveness", lambda: request(S1, "/actuator/health/liveness")[0] == 200, 180)
    wait_for("gateway rediscovered persisted issuer", lambda: session_seen(generation), 180)
    peer = connected("post-close gateway", seconds=240)
    assert peer["brokerGeneration"] == sentinel_peer(generation)["brokerGeneration"]
    assert count("exchange") == before[0] and count("revoke") == before[1]
    status = s1("/historical/jobs/" + r6["historicalJob"])
    assert status["state"] == "COMPLETED" and status["totalCandlesPersisted"] == 1
    actual, records, offsets, digest = confirmed_ticks()
    assert digest == r6["normalizedSha256"] and offsets == r6["normalizedOffsets"]
    assert count("quote_offered") == 14 and count("quote_written") == 13
    assert not event("broker_replay")
    assert_quiet_broker()
    record(out, "R8 restart preserved committed publications, historical job and known gaps",
           generation=generation, restarted=["mbdc", "sentinel", "bss", *stores],
           sqlAccepted=len(actual), kafkaAccepted=len(records), normalizedSha256=digest,
           historicalCandles=1, gaps=r6["gaps"], exchangeDelta=0)


PHASES = {"start": start, "reset": reset, "late-close": late_close, "upgrade": rotate_upgrade,
          "suspension": rotate_suspension, "verify": verify_data, "shutdown": shutdown, "restart": restart}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["all", *PHASES], default="all")
    args = parser.parse_args()
    output = ROOT / "fixture-output" / "recovery"
    output.mkdir(parents=True, exist_ok=True)
    try:
        for phase, run in PHASES.items():
            if args.phase in ("all", phase):
                run(output / "acceptance.jsonl")
    finally:
        (output / ("mock-observations-" + args.phase + ".json")).write_text(
            json.dumps(mock_state(), indent=2) + "\n", encoding="utf-8")
