package com.marketdata.bss;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class KiteGatewayTest {

    @Test
    void onlyTyped403ConfirmsInvalidityAndWritesDoNotRetry() throws IOException {
        var status = new AtomicInteger(403);
        var error = new AtomicReference<>("TokenException");
        var calls = new AtomicInteger();
        var mock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mock.createContext("/", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                exchange.getRequestBody().readAllBytes();
                exchange.getResponseHeaders().add("Retry-After", "0");
                byte[] response = ("{\"status\":\"error\",\"error_type\":\"" + error.get() + "\",\"message\":"
                        + "\"checksum and fixture-access-opaque should stay out of diagnostics\"}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(status.get(), response.length);
                exchange.getResponseBody().write(response);
            }
        });
        mock.start();
        try {
            var kite = new KiteGateway(settings(mock.getAddress().getPort()), JsonMapper.builder().build());
            var invalid = catchThrowableOfType(KiteGateway.BrokerFailure.class, () -> kite.profileMatches("fixture-token"));
            assertThat(invalid.failure).isEqualTo(KiteGateway.Failure.TOKEN_REJECTED);
            assertThat(invalid.httpStatus).isEqualTo(403);
            assertThat(invalid.getMessage()).doesNotContain("fixture-access-opaque", "checksum");

            error.set("GeneralException");
            assertThat(catchThrowableOfType(KiteGateway.BrokerFailure.class,
                    () -> kite.profileMatches("fixture-token")).failure).isEqualTo(KiteGateway.Failure.UNVERIFIABLE);

            status.set(503);
            error.set("TokenException");
            calls.set(0);
            var unknown = catchThrowableOfType(KiteGateway.BrokerFailure.class, () -> kite.exchange("fixture-request-token"));
            assertThat(unknown.failure).isEqualTo(KiteGateway.Failure.UNVERIFIABLE);
            assertThat(unknown.httpStatus).isEqualTo(503);
            assertThat(calls).hasValue(1);
        } finally {
            mock.stop(0);
        }
    }

    @Test
    void conflictingExchangeIdentityCannotBeSelectedByFieldOrder() throws IOException {
        var mock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        mock.createContext("/session/token", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                byte[] reply = """
                        {"status":"success","data":{"user_id":"OTHER","user_id":"FIX123",
                        "broker":"ZERODHA","access_token":"fixture-value","api_key":"fixture-key"}}
                        """.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, reply.length);
                exchange.getResponseBody().write(reply);
            }
        });
        mock.start();
        try {
            var kite = new KiteGateway(settings(mock.getAddress().getPort()), JsonMapper.builder().build());
            var error = catchThrowableOfType(KiteGateway.BrokerFailure.class,
                    () -> kite.exchange("fixture-request-token"));
            assertThat(error).as("ambiguous identity must withhold the grant").isNotNull();
            assertThat(error.failure).isEqualTo(KiteGateway.Failure.UNVERIFIABLE);
        } finally {
            mock.stop(0);
        }
    }

    @Test
    void expiryUsesTheNextIndiaCalendarDate() {
        assertThat(SessionService.kiteExpiry(Instant.parse("2026-12-18T18:29:59Z")))
                .isEqualTo("2026-12-19T00:30:00Z");
        assertThat(SessionService.kiteExpiry(Instant.parse("2026-12-18T18:30:00Z")))
                .isEqualTo("2026-12-20T00:30:00Z");
    }

    @Test
    void ciphertextIsBoundToGenerationAndSessionIdentityAndDetectsCorruption() {
        var cipher = new TokenCipher(settings(8099));
        var id = UUID.randomUUID();
        String token = "fixture-access-opaque";
        var encrypted = cipher.seal(token, 2, id);
        assertThat(new String(encrypted, StandardCharsets.ISO_8859_1)).doesNotContain(token);
        assertThat(cipher.open(encrypted, 2, id)).isEqualTo(token);
        assertThat(catchThrowableOfType(TokenCipher.CorruptToken.class, () -> cipher.open(encrypted, 3, id))).isNotNull();
        assertThat(catchThrowableOfType(TokenCipher.CorruptToken.class,
                () -> cipher.open(encrypted, 2, UUID.randomUUID()))).isNotNull();
        encrypted[encrypted.length - 1] ^= 1;
        assertThat(catchThrowableOfType(TokenCipher.CorruptToken.class, () -> cipher.open(encrypted, 2, id))).isNotNull();
    }

    private BrokerSettings settings(int port) {
        String mock = "http://127.0.0.1:" + port;
        return new BrokerSettings(new BrokerSettings.Scope("fixture", "KITE", "FIX123", "fixture-app"), "fixture-key",
                "fixture-secret", "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=",
                "fixture_owner_token_0000000000000", URI.create(mock), URI.create(mock + "/connect/login"),
                URI.create("http://127.0.0.1:18443"), true, true, Duration.ofSeconds(1), Duration.ofMinutes(1),
                Duration.ofSeconds(3), Duration.ofSeconds(5), Duration.ofSeconds(2), Duration.ofSeconds(30),
                Duration.ofSeconds(1), Duration.ofSeconds(1),
                3, Map.of("mbdc", new BrokerSettings.Consumer("fixture_mbdc_token_00000000000000", 1)));
    }
}
