package com.marketdata.bss;

import static com.marketdata.bss.SessionState.*;

import java.security.Principal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.transaction.TransactionException;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

@RestController
final class SessionController {
    private final SessionService sessions;

    SessionController(SessionService sessions) {
        this.sessions = sessions;
    }

    @GetMapping("/owner/v1/kite/status")
    Metadata ownerStatus() {
        return sessions.status();
    }

    @PostMapping("/owner/v1/kite/login")
    Login login() {
        return sessions.login();
    }

    @GetMapping("/callback/v1/kite")
    Attempt callback(@RequestParam MultiValueMap<String, String> query) {
        return sessions.callback(single(query, "bss_intent"), single(query, "request_token"),
                single(query, "status"), single(query, "action"));
    }

    private String single(MultiValueMap<String, String> query, String field) {
        List<String> values = query.get(field);
        if (values != null && values.size() != 1) {
            throw BssProblem.badRequest("INVALID_CALLBACK");
        }
        return values == null ? null : values.getFirst();
    }

    enum RevokeMode { LOCAL, BROKER }
    record RevokeCommand(long generation, RevokeMode mode) {}
    record Operation(UUID operationId) {}
    record SocketOwner(UUID instanceId) {}
    record SocketFence(String consumerId, UUID instanceId) {}
    record Recheck(long generation) {}

    @PostMapping("/owner/v1/kite/revoke")
    RevocationResult revoke(@RequestBody RevokeCommand command) {
        if (command.generation() < 1 || command.mode() == null) {
            throw BssProblem.badRequest("INVALID_REVOCATION");
        }
        return sessions.revoke(command.generation(), command.mode() == RevokeMode.BROKER);
    }

    @PostMapping("/owner/v1/kite/recover")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void recover(@RequestBody Operation operation) {
        sessions.recover(required(operation.operationId()));
    }

    @GetMapping("/owner/v1/kite/socket-owners")
    List<Allocation> socketOwners() {
        return sessions.allocations();
    }

    @PostMapping("/owner/v1/kite/socket-owner/fence")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void fenceSocketOwner(@RequestBody SocketFence command) {
        if (!BrokerSettings.identifier(command.consumerId())) {
            throw BssProblem.badRequest("INVALID_CONSUMER");
        }
        sessions.releaseSockets(command.consumerId(), required(command.instanceId()));
    }

    @GetMapping("/internal/v1/kite/status")
    ConsumerStatus status(Principal consumer) {
        return sessions.consumerStatus(consumer.getName());
    }

    @GetMapping("/internal/v1/kite/credentials")
    Credentials credentials(Principal consumer, @RequestParam long generation) {
        return sessions.credentials(consumer.getName(), generation);
    }

    @PostMapping("/internal/v1/kite/socket-owner")
    Allocation claimSockets(Principal consumer, @RequestBody SocketOwner command) {
        return sessions.claimSockets(consumer.getName(), required(command.instanceId()));
    }

    @PostMapping("/internal/v1/kite/socket-owner/release")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void releaseSockets(Principal consumer, @RequestBody SocketOwner command) {
        sessions.releaseSockets(consumer.getName(), required(command.instanceId()));
    }

    @PostMapping("/internal/v1/kite/recheck")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void recheck(@RequestBody Recheck command) {
        if (command.generation() < 1) {
            throw BssProblem.badRequest("INVALID_GENERATION");
        }
        sessions.validate(command.generation());
    }

    private static UUID required(UUID value) {
        if (value == null) {
            throw BssProblem.badRequest("MISSING_IDENTIFIER");
        }
        return value;
    }
}

@RestControllerAdvice
final class SessionErrors {
    private static final Logger log = LoggerFactory.getLogger(SessionErrors.class);

    @ExceptionHandler(BssProblem.class)
    ResponseEntity<Map<String, String>> outcome(BssProblem problem) {
        return ResponseEntity.status(problem.status).body(Map.of("code", problem.code));
    }

    @ExceptionHandler({HttpMessageNotReadableException.class, MethodArgumentTypeMismatchException.class,
            MissingServletRequestParameterException.class})
    ResponseEntity<Map<String, String>> badInput() {
        return ResponseEntity.badRequest().body(Map.of("code", "INVALID_REQUEST"));
    }

    @ExceptionHandler({DataAccessException.class, TransactionException.class})
    ResponseEntity<Map<String, String>> storageFailure() {
        log.warn("BSS request could not complete against storage");
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("code", "STORAGE_UNAVAILABLE"));
    }

    @ExceptionHandler(RuntimeException.class)
    ResponseEntity<Map<String, String>> unexpected() {
        log.error("BSS request failed unexpectedly");
        return ResponseEntity.internalServerError().body(Map.of("code", "INTERNAL_ERROR"));
    }
}
