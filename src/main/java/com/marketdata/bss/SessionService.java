package com.marketdata.bss;

import static com.marketdata.bss.SessionState.*;
import static com.marketdata.bss.BssProblem.*;

import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

@Service
final class SessionService {
    private static final Logger log = LoggerFactory.getLogger(SessionService.class);
    private static final ZoneId INDIA = ZoneId.of("Asia/Kolkata");
    private final SecureRandom random = new SecureRandom();
    private final SessionStore store;
    private final BrokerSettings settings;
    private final TokenCipher cipher;
    private final KiteGateway kite;
    private final DhanGateway dhan;
    private final Clock clock;
    private final TransactionTemplate tx;

    SessionService(SessionStore store, BrokerSettings settings, TokenCipher cipher, KiteGateway kite, DhanGateway dhan, Clock clock,
                   TransactionTemplate tx) {
        this.store = store;
        this.settings = settings;
        this.cipher = cipher;
        this.kite = kite;
        this.dhan = dhan;
        this.clock = clock;
        this.tx = tx;
    }

    Login login() {
        requireIssuer();
        if (settings.dhan()) return dhanLogin();
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        String correlation = Base64.getUrlEncoder().withoutPadding().encodeToString(nonce);
        return tx.execute(ignored -> {
            var scope = store.lock();
            requireReady(scope);
            Instant now = clock.instant();
            store.expireOpenIntents(now);
            if (store.openIntentExists()) {
                throw conflict("LOGIN_ALREADY_OPEN");
            }
            UUID id = UUID.randomUUID();
            Instant expiry = now.plus(settings.intentLifetime());
            store.insertIntent(id, KiteGateway.sha256(correlation), now, expiry);
            return new Login(id, expiry, kite.loginUrl(correlation));
        });
    }

    // Dhan supplies tokenId without our own redirect state. Only an authenticated
    // operator can pair it with the issued attempt. Never exchange on a browser GET.
    private Login dhanLogin() {
        var id = UUID.randomUUID();
        var original = tx.execute(ignored -> {
            var scope = store.lock();
            requireReady(scope);
            var now = clock.instant();
            store.expireOpenIntents(now);
            if (store.openIntentExists()) throw conflict("LOGIN_ALREADY_OPEN");
            store.insertIntent(id, correlation(id), now, now.plus(settings.intentLifetime()));
            if (!settings.manualDhan()) store.gate(Gate.EXCHANGING, id, now.plus(settings.operationTimeout()));
            return store.attempt(id);
        });
        if (settings.manualDhan()) return new Login(id, original.expiresAt(), null);
        try {
            String url = dhan.authorize();
            return tx.execute(ignored -> {
                var scope = store.lock();
                if (!ownsOperation(scope, Gate.EXCHANGING, id) || !clock.instant().isBefore(scope.deadline()))
                    throw conflict("CONSENT_UNAVAILABLE");
                store.gate(Gate.READY, null, null);
                return new Login(id, original.expiresAt(), url);
            });
        } catch (KiteGateway.BrokerFailure failure) {
            finishExchange(original, failure.failure == KiteGateway.Failure.UNVERIFIABLE
                    ? Outcome.EXCHANGE_UNKNOWN : Outcome.BROKER_REJECTED, null);
            throw conflict("CONSENT_UNAVAILABLE");
        }
    }

    private static String correlation(UUID id) { return KiteGateway.sha256("DHAN/" + id); }

    Attempt dhanExchange(UUID id, String tokenId, String supplied, Instant expiresAt) {
        requireIssuer();
        boolean manual = settings.manualDhan();
        if (!settings.dhan() || id == null || (manual
                ? tokenId != null || !DhanGateway.validToken(supplied) || expiresAt == null
                : supplied != null || expiresAt != null || tokenId == null
                        || !tokenId.matches("[A-Za-z0-9._~-]{1,2048}")))
            throw badRequest("INVALID_DHAN_HANDOFF");
        var fingerprint = KiteGateway.sha256(manual ? supplied : tokenId);
        var claim = tx.execute(ignored -> claimExchange(correlation(id), fingerprint));
        if (!claim.claimed()) return claim.intent().result();
        try {
            var grant = manual ? new DhanGateway.Grant(supplied, expiresAt) : dhan.consume(tokenId);
            if (grant != null && !clock.instant().plus(settings.expiryMargin()).isBefore(grant.expiry()))
                return finishExchange(claim.intent(), Outcome.EXPIRED, null);
            if (grant != null) grant = dhan.validate(grant);
            if (grant == null) return finishExchange(claim.intent(), Outcome.IDENTITY_MISMATCH, null);
            return finishExchange(claim.intent(), Outcome.COMMITTED, new Issued(grant.token(), grant.expiry()));
        } catch (KiteGateway.BrokerFailure failure) {
            return finishExchange(claim.intent(), failure.failure == KiteGateway.Failure.UNVERIFIABLE
                    ? Outcome.EXCHANGE_UNKNOWN : Outcome.BROKER_REJECTED, null);
        }
    }

    private record Issued(String token, Instant expiry) {
        @Override public String toString() { return "Issued[redacted]"; }
    }

    Attempt callback(String correlation, String requestToken, String status, String action) {
        requireIssuer();
        if (correlation == null || !correlation.matches("[A-Za-z0-9_-]{43}") || requestToken == null
                || !requestToken.matches("[A-Za-z0-9._~-]{8,512}") || !"success".equals(status)
                || (action != null && !"login".equals(action))) {
            throw badRequest("INVALID_CALLBACK");
        }
        String fingerprint = KiteGateway.sha256(requestToken);
        var claim = tx.execute(ignored -> claimExchange(KiteGateway.sha256(correlation), fingerprint));
        if (!claim.claimed()) {
            return claim.intent().result();
        }

        KiteGateway.Exchange exchange;
        try {
            exchange = kite.exchange(requestToken);
        } catch (KiteGateway.BrokerFailure failure) {
            log.info("Kite exchange attempt {} received category {} and HTTP status {}",
                    claim.intent().id(), failure.failure, failure.httpStatus);
            Outcome result = failure.failure == KiteGateway.Failure.UNVERIFIABLE
                    ? Outcome.EXCHANGE_UNKNOWN : Outcome.BROKER_REJECTED;
            return finishExchange(claim.intent(), result, null);
        }

        boolean identityVerified = settings.apiKey().equals(exchange.apiKey())
                && settings.scope().account().equals(exchange.account()) && "ZERODHA".equals(exchange.broker());
        return finishExchange(claim.intent(), identityVerified ? Outcome.COMMITTED : Outcome.IDENTITY_MISMATCH,
                new Issued(exchange.token(), kiteExpiry(claim.intent().createdAt())));
    }

    private record Claim(Intent intent, boolean claimed) {}

    private Claim claimExchange(String correlationHash, String fingerprint) {
        var scope = store.lock();
        var intent = store.byCorrelation(correlationHash);
        if (intent == null || (intent.requestHash() != null && !intent.requestHash().equals(fingerprint))) {
            throw badRequest("INVALID_CALLBACK");
        }
        if (intent.outcome() != Outcome.OPEN) {
            return new Claim(intent, false);
        }
        Instant now = clock.instant();
        if (!now.isBefore(intent.expiresAt())) {
            store.finishIntent(intent.id(), Outcome.EXPIRED, null, now);
            return new Claim(store.attempt(intent.id()), false);
        }
        requireReady(scope);
        if (store.hasRequestHash(fingerprint)) {
            throw badRequest("REQUEST_TOKEN_REPLAY");
        }
        store.claimIntent(intent.id(), fingerprint);
        store.gate(Gate.EXCHANGING, intent.id(), now.plus(settings.operationTimeout()));
        return new Claim(intent, true);
    }

    private Attempt finishExchange(Intent intent, Outcome result, Issued exchange) {
        try {
            return tx.execute(ignored -> completeExchange(intent, result, exchange));
        } catch (DataAccessException | TransactionException failure) {
            // The upstream result and the DB commit are separate observations. Preserve a committed result if present.
            log.warn("Storage failed after broker exchange attempt {}", intent.id());
            return tx.execute(ignored -> completeExchange(intent, Outcome.EXCHANGE_UNKNOWN, null));
        }
    }

    private Attempt completeExchange(Intent intent, Outcome requested, Issued exchange) {
        var scope = store.lock();
        if (!ownsOperation(scope, Gate.EXCHANGING, intent.id())) {
            return store.attempt(intent.id()).result();
        }
        Instant now = clock.instant();
        Outcome result = now.isBefore(scope.deadline()) ? requested : Outcome.EXCHANGE_UNKNOWN;
        if (result == Outcome.COMMITTED && settings.dhan()
                && !now.plus(settings.expiryMargin()).isBefore(exchange.expiry())) result = Outcome.EXPIRED;
        if (result == Outcome.COMMITTED) {
            long generation = scope.generation() + 1;
            UUID sessionId = UUID.randomUUID();
            Instant expiry = exchange.expiry();
            byte[] encrypted = cipher.seal(exchange.token(), generation, sessionId);
            store.closeSession(scope.generation(), State.SUPERSEDED, now);
            store.insertSession(generation, sessionId, encrypted, now, expiry);
            store.advance(generation);
            return store.finishIntent(intent.id(), result, generation, now);
        }
        store.closeSession(scope.generation(), State.LOCAL_WITHDRAWN, now);
        if (result == Outcome.EXCHANGE_UNKNOWN) {
            store.gate(Gate.EXCHANGE_UNKNOWN, intent.id(), null);
        } else {
            store.gate(Gate.READY, null, null);
        }
        return store.finishIntent(intent.id(), result, null, now);
    }

    static Instant kiteExpiry(Instant earliestLogin) {
        return earliestLogin.atZone(INDIA).toLocalDate().plusDays(1).atTime(LocalTime.of(6, 0))
                .atZone(INDIA).toInstant();
    }

    Metadata status() {
        return metadata(store.read(), clock.instant());
    }

    ConsumerStatus consumerStatus(String actor) {
        return consumerStatus(actor, status());
    }

    private ConsumerStatus consumerStatus(String actor, Metadata metadata) {
        return new ConsumerStatus(metadata, actor, settings.consumers().get(actor).slots());
    }

    Credentials credentials(String actor, long expectedGeneration) {
        var scope = store.read();
        var metadata = metadata(scope, clock.instant());
        if (expectedGeneration != scope.generation() || !metadata.usable()) {
            throw conflict("GENERATION_UNAVAILABLE");
        }
        try {
            var row = scope.session();
            var token = cipher.open(row.ciphertext(), row.generation(), row.id());
            return new Credentials(consumerStatus(actor, metadata), settings.apiKey(), token);
        } catch (TokenCipher.CorruptToken failure) {
            corrupt(expectedGeneration);
            throw conflict("CREDENTIAL_UNAVAILABLE");
        }
    }

    private Metadata metadata(Snapshot snapshot, Instant now) {
        var row = snapshot.session();
        State state;
        Instant until = null;
        if (snapshot.gate() != Gate.READY) {
            state = State.valueOf(snapshot.gate().name());
        } else if (row == null) {
            state = State.WAITING_FOR_AUTH;
        } else {
            state = row.state();
            if (state.hasToken()) {
                until = earlier(row.expiresAt().minus(settings.expiryMargin()),
                        row.verifiedAt().plus(settings.validationMaxAge()));
                if (!now.isBefore(row.expiresAt())) {
                    state = State.EXPIRED;
                } else if (!now.isBefore(row.verifiedAt().plus(settings.validationMaxAge()))) {
                    state = State.DEGRADED;
                }
            }
        }
        return new Metadata(settings.scope(), snapshot.revision(), snapshot.generation(), row == null ? null : row.id(),
                state, row == null ? null : row.expiresAt(), row == null ? null : row.verifiedAt(),
                row == null ? null : row.checkedAt(), until, state.hasToken() && until != null && now.isBefore(until),
                snapshot.operationId());
    }

    private Instant earlier(Instant first, Instant second) {
        return first.isBefore(second) ? first : second;
    }

    RevocationResult revoke(long generation, boolean remote) {
        requireIssuer();
        if (remote && settings.dhan()) throw badRequest("BROKER_REVOCATION_UNSUPPORTED");
        var snapshot = tx.execute(ignored -> {
            var scope = store.lock();
            requireReady(scope);
            var row = scope.session();
            Instant now = clock.instant();
            if (row == null || generation != scope.generation() || !row.state().hasToken()
                    || !now.isBefore(row.expiresAt())) {
                throw conflict("GENERATION_UNAVAILABLE");
            }
            store.cancelOpenIntent(now);
            if (remote) {
                store.gate(Gate.REVOKING, UUID.randomUUID(), now.plus(settings.operationTimeout()));
            } else {
                store.closeSession(generation, State.LOCAL_WITHDRAWN, now);
            }
            return store.read();
        });
        if (!remote) {
            return new RevocationResult(null, generation, Revocation.LOCAL_WITHDRAWN);
        }
        Revocation outcome;
        try {
            var row = snapshot.session();
            kite.revoke(cipher.open(row.ciphertext(), row.generation(), row.id()));
            outcome = Revocation.BROKER_REVOKED;
        } catch (TokenCipher.CorruptToken failure) {
            outcome = Revocation.REVOKE_UNKNOWN;
        } catch (KiteGateway.BrokerFailure failure) {
            outcome = switch (failure.failure) {
                case TOKEN_REJECTED -> Revocation.ALREADY_INVALID;
                case REQUEST_REJECTED -> Revocation.BROKER_REJECTED;
                case UNVERIFIABLE -> Revocation.REVOKE_UNKNOWN;
            };
        }
        var proposed = outcome;
        return tx.execute(ignored -> finishRevocation(snapshot.operationId(), generation, proposed));
    }

    private RevocationResult finishRevocation(UUID operation, long generation, Revocation outcome) {
        var scope = store.lock();
        Instant now = clock.instant();
        if (!ownsOperation(scope, Gate.REVOKING, operation)) {
            return new RevocationResult(operation, generation, Revocation.REVOKE_UNKNOWN);
        }
        Revocation result = now.isBefore(scope.deadline()) ? outcome : Revocation.REVOKE_UNKNOWN;
        State state = switch (result) {
            case BROKER_REVOKED -> State.REVOKED;
            case ALREADY_INVALID -> State.INVALID;
            default -> State.LOCAL_WITHDRAWN;
        };
        store.closeSession(generation, state, now);
        if (result == Revocation.REVOKE_UNKNOWN) {
            store.gate(Gate.REVOKE_UNKNOWN, operation, null);
        } else {
            store.gate(Gate.READY, null, null);
        }
        return new RevocationResult(operation, generation, result);
    }

    void recover(UUID operation) {
        requireIssuer();
        tx.executeWithoutResult(ignored -> {
            var scope = store.lock();
            if (!Objects.equals(scope.operationId(), operation)
                    || (scope.gate() != Gate.EXCHANGE_UNKNOWN && scope.gate() != Gate.REVOKE_UNKNOWN)) {
                throw conflict("NO_MATCHING_UNKNOWN_OPERATION");
            }
            store.gate(Gate.READY, null, null);
        });
        log.info("Operator acknowledged ambiguous broker operation {}", operation);
    }

    @Scheduled(fixedDelayString = "${bss.reconcile-interval:2s}")
    void reconcile() {
        try {
            tx.executeWithoutResult(ignored -> {
                var scope = store.lock();
                var now = clock.instant();
                if (scope.deadline() != null && !now.isBefore(scope.deadline())) {
                    if (scope.gate() == Gate.EXCHANGING) {
                        completeExchange(store.attempt(scope.operationId()), Outcome.EXCHANGE_UNKNOWN, null);
                    } else {
                        finishRevocation(scope.operationId(), scope.generation(), Revocation.REVOKE_UNKNOWN);
                    }
                } else if (scope.gate() == Gate.READY && scope.session() != null
                        && !now.isBefore(scope.session().expiresAt())) {
                    store.closeSession(scope.generation(), State.EXPIRED, now);
                }
            });
            validate(null);
        } catch (DataAccessException | TransactionException failure) {
            log.warn("BSS reconciliation temporarily could not access storage");
        }
    }

    void validate(Long hintGeneration) {
        var row = tx.execute(ignored -> claimValidation(hintGeneration));
        if (row == null) {
            return;
        }
        State result;
        try {
            var token = cipher.open(row.ciphertext(), row.generation(), row.id());
            if (settings.dhan()) {
                var profile = dhan.validate(new DhanGateway.Grant(token, row.expiresAt()));
                result = profile != null && !profile.expiry().isBefore(row.expiresAt()) ? State.ACTIVE : State.INVALID;
            } else {
                result = kite.profileMatches(token) ? State.ACTIVE : State.INVALID;
            }
        } catch (KiteGateway.BrokerFailure failure) {
            result = failure.failure == KiteGateway.Failure.TOKEN_REJECTED ? State.INVALID : State.DEGRADED;
        } catch (TokenCipher.CorruptToken failure) {
            result = State.CORRUPT;
        }
        State observed = result;
        tx.executeWithoutResult(ignored -> finishValidation(row, observed));
    }

    private StoredSession claimValidation(Long hint) {
        var scope = store.lock();
        var row = scope.session();
        var now = clock.instant();
        if (scope.gate() != Gate.READY || row == null || !row.state().hasToken() || !now.isBefore(row.expiresAt())) {
            return null;
        }
        boolean due = !now.isBefore(row.nextCheck());
        boolean expedite = hint != null && hint == row.generation() && row.checkId() == null
                && !now.isBefore(row.checkedAt().plus(settings.validationRetry()));
        if (!due && !expedite || hint != null && hint != row.generation()) {
            return null;
        }
        UUID checkId = UUID.randomUUID();
        store.claimCheck(row.generation(), checkId, now.plus(settings.operationTimeout()));
        return new StoredSession(row.generation(), row.id(), row.state(), row.ciphertext(), row.expiresAt(),
                row.verifiedAt(), row.checkedAt(), row.nextCheck(), checkId);
    }

    private void finishValidation(StoredSession checked, State result) {
        var scope = store.lock();
        var row = scope.session();
        if (scope.gate() != Gate.READY || row == null || row.generation() != checked.generation()
                || !checked.checkId().equals(row.checkId())) {
            return;
        }
        var now = clock.instant();
        if (!now.isBefore(row.expiresAt())) {
            store.closeSession(row.generation(), State.EXPIRED, now);
        } else if (!result.hasToken()) {
            store.closeSession(row.generation(), result, now);
        } else {
            var verified = result == State.ACTIVE ? now : row.verifiedAt();
            var interval = result == State.ACTIVE ? settings.validationInterval() : settings.validationRetry();
            store.finishCheck(row.generation(), result, verified, now, now.plus(interval));
        }
    }

    private void corrupt(long generation) {
        tx.executeWithoutResult(ignored -> {
            var scope = store.lock();
            if (scope.generation() == generation && scope.gate() == Gate.READY) {
                store.closeSession(generation, State.CORRUPT, clock.instant());
            }
        });
    }

    List<Allocation> allocations() {
        return store.allocations();
    }

    Allocation claimSockets(String consumer, UUID instance) {
        return tx.execute(ignored -> {
            var allocation = store.lockAllocation(consumer);
            if (allocation == null || allocation.slots() < 1) {
                throw conflict("NO_SOCKET_ALLOCATION");
            }
            if (instance.equals(allocation.instanceId())) {
                return allocation;
            }
            if (allocation.instanceId() != null) {
                throw conflict("SOCKET_OWNER_ALREADY_CLAIMED");
            }
            Instant now = clock.instant();
            store.saveAllocation(consumer, instance, now);
            return new Allocation(consumer, allocation.slots(), instance, now);
        });
    }

    void releaseSockets(String consumer, UUID instance) {
        tx.executeWithoutResult(ignored -> {
            var allocation = store.lockAllocation(consumer);
            if (allocation == null) {
                throw conflict("NO_SOCKET_ALLOCATION");
            }
            if (allocation.instanceId() == null) {
                return;
            }
            if (!instance.equals(allocation.instanceId())) {
                throw conflict("SOCKET_OWNER_MISMATCH");
            }
            store.saveAllocation(consumer, null, null);
        });
    }

    private boolean ownsOperation(Snapshot scope, Gate gate, UUID operation) {
        return scope.gate() == gate && Objects.equals(scope.operationId(), operation);
    }

    private void requireReady(Snapshot scope) {
        if (scope.gate() != Gate.READY) {
            throw conflict(scope.gate().name());
        }
    }

    private void requireIssuer() {
        if (!settings.issuerEnabled()) {
            throw new BssProblem(HttpStatus.SERVICE_UNAVAILABLE, "ISSUER_FENCED");
        }
    }
}
