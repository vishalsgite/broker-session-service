CREATE TABLE session_scope (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    platform_owner text NOT NULL,
    provider text NOT NULL CHECK (provider = 'KITE'),
    broker_account text NOT NULL,
    api_application text NOT NULL,
    api_key text NOT NULL,
    connection_ceiling integer NOT NULL CHECK (connection_ceiling BETWEEN 1 AND 3),
    revision bigint NOT NULL DEFAULT 0,
    generation bigint NOT NULL DEFAULT 0,
    gate text NOT NULL DEFAULT 'READY'
        CHECK (gate IN ('READY', 'EXCHANGING', 'EXCHANGE_UNKNOWN', 'REVOKING', 'REVOKE_UNKNOWN')),
    operation_id uuid,
    operation_deadline timestamptz,
    CHECK ((gate = 'READY') = (operation_id IS NULL)),
    CHECK ((gate IN ('EXCHANGING', 'REVOKING')) = (operation_deadline IS NOT NULL))
);

CREATE TABLE broker_session (
    generation bigint PRIMARY KEY CHECK (generation > 0),
    session_id uuid UNIQUE NOT NULL,
    status text NOT NULL CHECK (status IN
        ('ACTIVE', 'DEGRADED', 'EXPIRED', 'INVALID', 'SUPERSEDED', 'LOCAL_WITHDRAWN', 'REVOKED', 'CORRUPT')),
    encrypted_token bytea,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    verified_at timestamptz NOT NULL,
    checked_at timestamptz NOT NULL,
    next_check timestamptz NOT NULL,
    check_id uuid,
    CHECK ((status IN ('ACTIVE', 'DEGRADED')) = (encrypted_token IS NOT NULL))
);

CREATE TABLE login_intent (
    intent_id uuid PRIMARY KEY,
    correlation_hash text UNIQUE NOT NULL,
    request_hash text UNIQUE,
    outcome text NOT NULL CHECK (outcome IN
        ('OPEN', 'EXPIRED', 'EXCHANGING', 'EXCHANGE_UNKNOWN', 'COMMITTED', 'BROKER_REJECTED', 'IDENTITY_MISMATCH')),
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    completed_at timestamptz,
    generation bigint REFERENCES broker_session(generation)
);
CREATE UNIQUE INDEX one_open_login_intent ON login_intent ((true)) WHERE outcome IN ('OPEN', 'EXCHANGING');

CREATE TABLE socket_allocation (
    consumer_id text PRIMARY KEY,
    slots integer NOT NULL CHECK (slots BETWEEN 0 AND 3),
    instance_id uuid,
    claimed_at timestamptz,
    CHECK ((instance_id IS NULL) = (claimed_at IS NULL)),
    CHECK (instance_id IS NULL OR slots > 0)
);
