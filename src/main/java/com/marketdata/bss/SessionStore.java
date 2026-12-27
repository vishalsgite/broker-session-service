package com.marketdata.bss;

import static com.marketdata.bss.SessionState.*;

import jakarta.annotation.PostConstruct;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

@Repository
@DependsOnDatabaseInitialization
class SessionStore {
    private static final String VIEW = """
            SELECT scope.revision, scope.generation, scope.gate, scope.operation_id, scope.operation_deadline,
                   session.session_id, session.status, session.encrypted_token, session.expires_at,
                   session.verified_at, session.checked_at, session.next_check, session.check_id
            FROM session_scope scope LEFT JOIN broker_session session USING (generation)
            WHERE scope.singleton
            """;

    private final JdbcTemplate jdbc;
    private final BrokerSettings settings;
    private final TransactionTemplate transactions;

    SessionStore(JdbcTemplate jdbc, BrokerSettings settings, TransactionTemplate transactions,
                 @Value("${spring.flyway.default-schema}") String schema) {
        if (!schema.matches("[a-z][a-z0-9_]{0,62}") || schema.equals("public")
                || schema.equals("information_schema") || schema.startsWith("pg_")) {
            throw new IllegalArgumentException("A dedicated BSS database schema is required");
        }
        this.jdbc = jdbc;
        this.settings = settings;
        this.transactions = transactions;
    }

    @PostConstruct
    void initialize() {
        transactions.executeWithoutResult(ignored -> {
            var scope = settings.scope();
            int inserted = jdbc.update("""
                    INSERT INTO session_scope (platform_owner, provider, broker_account, api_application, api_key, connection_ceiling)
                    VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (singleton) DO NOTHING
                    """, scope.owner(), scope.provider(), scope.account(), scope.application(),
                    settings.apiKey(), settings.connectionCeiling());
            var matches = jdbc.queryForObject("""
                    SELECT platform_owner = ? AND provider = ? AND broker_account = ? AND api_application = ?
                        AND api_key = ? AND connection_ceiling = ? FROM session_scope WHERE singleton FOR UPDATE
                    """, Boolean.class, scope.owner(), scope.provider(), scope.account(), scope.application(),
                    settings.apiKey(), settings.connectionCeiling());
            if (!Boolean.TRUE.equals(matches)) {
                throw new IllegalStateException("Configured BSS identity or ceiling differs from the persisted binding");
            }
            var expected = settings.consumers().entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey, entry -> entry.getValue().slots()));
            if (inserted == 1) {
                expected.forEach((id, slots) -> jdbc.update(
                        "INSERT INTO socket_allocation (consumer_id, slots) VALUES (?, ?)", id, slots));
            }
            var actual = allocations().stream().collect(Collectors.toMap(Allocation::consumerId, Allocation::slots));
            if (!expected.equals(actual)) {
                throw new IllegalStateException("Configured BSS allocations differ from the persisted policy");
            }
        });
    }

    Snapshot read() {
        return snapshot(VIEW);
    }

    Snapshot lock() {
        // PostgreSQL can resume a waiting FOR UPDATE with an old snapshot of
        // the joined session. Read both rows only after owning the scope lock.
        jdbc.queryForObject("SELECT generation FROM session_scope WHERE singleton FOR UPDATE", Long.class);
        return read();
    }

    private Snapshot snapshot(String sql) {
        return Objects.requireNonNull(jdbc.queryForObject(sql, (rs, row) -> {
            long generation = rs.getLong("generation");
            UUID id = uuid(rs, "session_id");
            var session = id == null ? null : new StoredSession(generation, id, State.valueOf(rs.getString("status")),
                    rs.getBytes("encrypted_token"), instant(rs, "expires_at"), instant(rs, "verified_at"),
                    instant(rs, "checked_at"), instant(rs, "next_check"), uuid(rs, "check_id"));
            return new Snapshot(rs.getLong("revision"), generation, Gate.valueOf(rs.getString("gate")),
                    uuid(rs, "operation_id"), instant(rs, "operation_deadline"), session);
        }));
    }

    void gate(Gate gate, UUID operation, Instant deadline) {
        jdbc.update("""
                UPDATE session_scope SET gate = ?, operation_id = ?, operation_deadline = ?, revision = revision + 1
                WHERE singleton
                """, gate.name(), operation, time(deadline));
    }

    void advance(long generation) {
        jdbc.update("""
                UPDATE session_scope SET generation = ?, gate = 'READY', operation_id = NULL,
                    operation_deadline = NULL, revision = revision + 1 WHERE singleton
                """, generation);
    }

    void changed() {
        jdbc.update("UPDATE session_scope SET revision = revision + 1 WHERE singleton");
    }

    void closeSession(long generation, State state, Instant now) {
        int changed = jdbc.update("""
                UPDATE broker_session SET status = ?, encrypted_token = NULL, check_id = NULL, checked_at = ?
                WHERE generation = ? AND status IN ('ACTIVE', 'DEGRADED')
                """, state.name(), time(now), generation);
        if (changed > 0) {
            changed();
        }
    }

    void insertSession(long generation, UUID id, byte[] ciphertext, Instant now, Instant expiry) {
        jdbc.update("""
                INSERT INTO broker_session (generation, session_id, status, encrypted_token, created_at,
                    expires_at, verified_at, checked_at, next_check)
                VALUES (?, ?, 'ACTIVE', ?, ?, ?, ?, ?, ?)
                """, generation, id, ciphertext, time(now), time(expiry), time(now), time(now),
                time(now.plus(settings.validationInterval())));
    }

    void expireOpenIntents(Instant now) {
        jdbc.update("""
                UPDATE login_intent SET outcome = 'EXPIRED', completed_at = ?
                WHERE outcome = 'OPEN' AND expires_at <= ?
                """, time(now), time(now));
    }

    void cancelOpenIntent(Instant now) {
        jdbc.update("UPDATE login_intent SET outcome = 'EXPIRED', completed_at = ? WHERE outcome = 'OPEN'", time(now));
    }

    boolean openIntentExists() {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM login_intent WHERE outcome = 'OPEN')", Boolean.class));
    }

    void insertIntent(UUID id, String correlationHash, Instant now, Instant expiry) {
        jdbc.update("""
                INSERT INTO login_intent (intent_id, correlation_hash, outcome, created_at, expires_at)
                VALUES (?, ?, 'OPEN', ?, ?)
                """, id, correlationHash, time(now), time(expiry));
    }

    Intent byCorrelation(String hash) {
        return jdbc.query("SELECT * FROM login_intent WHERE correlation_hash = ?",
                rs -> rs.next() ? intent(rs) : null, hash);
    }

    Intent attempt(UUID id) {
        return jdbc.query("SELECT * FROM login_intent WHERE intent_id = ?",
                rs -> rs.next() ? intent(rs) : null, id);
    }

    private Intent intent(ResultSet rs) throws SQLException {
        return new Intent(uuid(rs, "intent_id"), rs.getString("request_hash"), Outcome.valueOf(rs.getString("outcome")),
                instant(rs, "created_at"), instant(rs, "expires_at"), rs.getObject("generation", Long.class));
    }

    boolean hasRequestHash(String hash) {
        return Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM login_intent WHERE request_hash = ?)", Boolean.class, hash));
    }

    void claimIntent(UUID id, String requestHash) {
        jdbc.update("UPDATE login_intent SET outcome = 'EXCHANGING', request_hash = ? WHERE intent_id = ?",
                requestHash, id);
    }

    Attempt finishIntent(UUID id, Outcome outcome, Long generation, Instant now) {
        jdbc.update("UPDATE login_intent SET outcome = ?, generation = ?, completed_at = ? WHERE intent_id = ?",
                outcome.name(), generation, time(now), id);
        return new Attempt(id, outcome, generation);
    }

    void claimCheck(long generation, UUID id, Instant deadline) {
        jdbc.update("UPDATE broker_session SET check_id = ?, next_check = ? WHERE generation = ?",
                id, time(deadline), generation);
    }

    void finishCheck(long generation, State state, Instant verified, Instant now, Instant next) {
        jdbc.update("""
                UPDATE broker_session SET check_id = NULL, status = ?, verified_at = ?, checked_at = ?, next_check = ?
                WHERE generation = ?
                """, state.name(), time(verified), time(now), time(next), generation);
        changed();
    }

    List<Allocation> allocations() {
        return jdbc.query("SELECT * FROM socket_allocation ORDER BY consumer_id", (rs, i) -> allocation(rs));
    }

    Allocation lockAllocation(String consumer) {
        return jdbc.query("SELECT * FROM socket_allocation WHERE consumer_id = ? FOR UPDATE",
                rs -> rs.next() ? allocation(rs) : null, consumer);
    }

    void saveAllocation(String consumer, UUID instance, Instant now) {
        jdbc.update("UPDATE socket_allocation SET instance_id = ?, claimed_at = ? WHERE consumer_id = ?",
                instance, time(now), consumer);
    }

    private static Allocation allocation(ResultSet rs) throws SQLException {
        return new Allocation(rs.getString("consumer_id"), rs.getInt("slots"),
                uuid(rs, "instance_id"), instant(rs, "claimed_at"));
    }

    private static UUID uuid(ResultSet rs, String name) throws SQLException {
        return rs.getObject(name, UUID.class);
    }

    private static Timestamp time(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }

    private static Instant instant(ResultSet rs, String name) throws SQLException {
        var timestamp = rs.getTimestamp(name);
        return timestamp == null ? null : timestamp.toInstant();
    }
}
