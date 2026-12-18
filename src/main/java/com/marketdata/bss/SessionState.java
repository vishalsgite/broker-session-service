package com.marketdata.bss;

import java.time.Instant;
import java.util.UUID;

final class SessionState {
    private SessionState() {}

    enum Gate { READY, EXCHANGING, EXCHANGE_UNKNOWN, REVOKING, REVOKE_UNKNOWN }

    enum State {
        WAITING_FOR_AUTH, EXCHANGING, EXCHANGE_UNKNOWN, ACTIVE, DEGRADED,
        EXPIRED, INVALID, SUPERSEDED, LOCAL_WITHDRAWN, REVOKING, REVOKE_UNKNOWN, REVOKED, CORRUPT;

        boolean hasToken() {
            return this == ACTIVE || this == DEGRADED;
        }
    }

    enum Outcome { OPEN, EXPIRED, EXCHANGING, EXCHANGE_UNKNOWN, COMMITTED, BROKER_REJECTED, IDENTITY_MISMATCH }

    record StoredSession(long generation, UUID id, State state, byte[] ciphertext, Instant expiresAt,
                         Instant verifiedAt, Instant checkedAt, Instant nextCheck, UUID checkId) {}

    record Snapshot(long revision, long generation, Gate gate, UUID operationId, Instant deadline,
                    StoredSession session) {}

    record Metadata(BrokerSettings.Scope scope, long revision, long generation, UUID sessionId, State state,
                    Instant expiresAt, Instant validatedAt, Instant checkedAt, Instant usableUntil,
                    boolean usable, UUID operationId) {}

    record ConsumerStatus(Metadata session, String consumerId, int socketSlots) {}

    record Credentials(ConsumerStatus status, String apiKey, String accessToken) {
        @Override
        public String toString() {
            return "Credentials[redacted]";
        }
    }

    record Intent(UUID id, String requestHash, Outcome outcome, Instant createdAt, Instant expiresAt,
                  Long generation) {
        Attempt result() {
            return new Attempt(id, outcome, generation);
        }
    }

    record Attempt(UUID attemptId, Outcome outcome, Long generation) {}

    record Login(UUID attemptId, Instant expiresAt, String loginUrl) {
        @Override
        public String toString() {
            return "Login[attemptId=" + attemptId + "]";
        }
    }

    record Allocation(String consumerId, int slots, UUID instanceId, Instant claimedAt) {}

    enum Revocation { LOCAL_WITHDRAWN, BROKER_REVOKED, ALREADY_INVALID, BROKER_REJECTED, REVOKE_UNKNOWN }

    record RevocationResult(UUID operationId, long generation, Revocation outcome) {}
}
