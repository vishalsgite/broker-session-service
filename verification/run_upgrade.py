"""Isolated, populated Kite V1 to V2 rehearsal. Run from the BSS root."""
import os
import tempfile
import uuid
from pathlib import Path

import fixture_driver as driver

driver.BSS = "http://127.0.0.1:28443"
driver.SENTINEL = "http://127.0.0.1:28098"
driver.MOCK = "http://127.0.0.1:28099"

from run_acceptance import issuance

HISTORY = "fixture_history_auth_only_00000000"
API = "/internal/v1/kite/"


def snapshot():
    return driver.bss_sql("""
        SELECT session_id, generation, encrypted_token, expires_at
        FROM broker_session WHERE status='ACTIVE';
        SELECT consumer_id, slots, instance_id FROM socket_allocation ORDER BY consumer_id;
        SELECT platform_owner, provider, broker_account, api_application, generation, gate
        FROM session_scope;
        SELECT intent_id, outcome, generation FROM login_intent ORDER BY created_at""")


def consumers():
    values = []
    for name, token, slots in (("mbdc", driver.MBDC, 1), ("mbdc-history", HISTORY, 0), ("sentinel", driver.SENT, 1)):
        body, headers = driver.checked(driver.BSS, API + "credentials?generation=1", token=token)
        assert "no-store" in headers["Cache-Control"]
        assert body["status"]["consumerId"] == name and body["status"]["socketSlots"] == slots
        assert body["accessToken"] and body["status"]["session"]["generation"] == 1
        values.append(body["accessToken"])
    assert len(set(values)) == 1
    return values[0]


def run():
    os.environ["BSS_UPGRADE_FIXTURE"] = "1"
    os.environ["BSS_UPGRADE_TARGET"] = "1"
    assert not driver.compose("ps", "-aq"), "Use an empty bss09-fixture project"
    try:
        driver.compose("up", "-d", "--pull", "never", "bss", "probe", issuer=True)
        driver.wait_for("V1", lambda: driver.request(driver.BSS, "/actuator/health/readiness")[0] == 200)
        assert driver.bss_sql("select max(version) from flyway_schema_history") == "1"
        with tempfile.TemporaryDirectory() as folder:
            issuance(Path(folder) / "events.jsonl")
        lease = {"instanceId": str(uuid.uuid4())}
        driver.checked(driver.BSS, API + "socket-owner", token=HISTORY, method="POST", code=409, data=lease)
        driver.checked(driver.BSS, API + "socket-owner", token=driver.MBDC, method="POST", data=lease)
        before, token = snapshot(), consumers()
        revision = driver.owner()["revision"]
        os.environ["BSS_UPGRADE_TARGET"] = "latest"
        driver.refetch("bss", True)
        assert driver.bss_sql("select max(version) from flyway_schema_history") == "2"
        assert driver.active(1) and driver.owner()["revision"] >= revision
        assert snapshot() == before and consumers() == token
        driver.checked(driver.BSS, API + "socket-owner/release", token=driver.MBDC,
                       method="POST", data=lease, code=204)
        driver.compose("up", "-d", "--pull", "never", "--no-deps", "sentinel")
        driver.wait_for("Sentinel", lambda: driver.sentinel_status().get("connected"))
        assert driver.sentinel_status()["generation"] == 1
        assert driver.login() == 2
        driver.wait_for("Sentinel rotation", lambda: driver.sentinel_status().get("generation") == 2
                        and driver.sentinel_status().get("connected"))
        assert driver.assert_quiet_broker()["counts"]["exchange"] == 2
        print("E09 Kite V1->V2 generation=1 encryptedState=preserved consumers=3 "
              "liveClaim=released historicalDenied=409 sentinelRotation=2", flush=True)
    finally:
        driver.compose("down", "--volumes")


if __name__ == "__main__":
    run()
