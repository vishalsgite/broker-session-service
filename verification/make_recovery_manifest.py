"""Generate a pinned manifest for the four invented instruments in the recovery fixture."""
import hashlib
import json
import uuid

from fixture_driver import FILES

NIFTY = 256265
VIX = 264969
OPTION = 910002
FUTURE = 910082
BANKNIFTY = 260105
EXPIRY = "2030-12-26"


def canonical(exchange, segment, kind, name, symbol, expiry="", strike="", side=""):
    key = "|".join((exchange, segment, kind, name, expiry, strike, side, symbol)).upper()
    return str(uuid.UUID(bytes=hashlib.md5(key.encode()).digest(), version=3))


def generate():
    nifty = canonical("NSE", "INDICES", "INDEX", "Fixture Nifty", "NIFTY 50")
    vix = canonical("NSE", "INDICES", "INDEX", "Fixture Vix", "INDIA VIX")

    def entry(token, symbol, kind, exchange, segment, identity, underlying, expiry=None, strike=None, side=None):
        return {"binding": {"providerToken": token, "provider": "KITE", "canonicalId": identity,
                            "underlyingId": underlying, "symbol": symbol, "product": kind,
                            "exchange": exchange, "segment": segment, "expiry": expiry, "strike": strike,
                            "side": side},
                "effectiveFrom": "2024-01-01T00:00:00Z", "knownAt": "2024-01-01T00:00:00Z",
                "expiresAt": EXPIRY + "T10:00:00Z" if expiry else None}

    option = canonical("NFO", "NFO-OPT", "OPTION", "NIFTY", "NIFTY30DEC125CE", EXPIRY, "125", "CE")
    future = canonical("NFO", "NFO-FUT", "FUTURE", "NIFTY", "NIFTY30DECFUT", EXPIRY)
    document = {
        "liveScope": {"deploymentPolicy": "SINGLE_UNDERLYING", "underlyings": {"NIFTY 50": nifty},
                      "context": {"INDIA VIX": vix}, "futures": True},
        "references": {"entries": [
            entry(NIFTY, "NIFTY 50", "SPOT", "NSE", "INDICES", nifty, nifty),
            entry(VIX, "INDIA VIX", "SPOT", "NSE", "INDICES", vix, vix),
            entry(OPTION, "NIFTY30DEC125CE", "OPTION", "NFO", "NFO-OPT", option, nifty, EXPIRY, 125, "CE"),
            entry(FUTURE, "NIFTY30DECFUT", "FUTURE", "NFO", "NFO-FUT", future, nifty, EXPIRY),
        ]},
    }
    data = json.dumps(document, sort_keys=True, indent=2) + "\n"
    (FILES / "recovery-manifest.json").write_bytes(data.encode())
    return document


if __name__ == "__main__":
    generate()
