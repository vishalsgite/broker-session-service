package com.marketdata.bss;

import static org.assertj.core.api.Assertions.*;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class DhanGatewayTest {
    @Test void individualConsentExchangeAndShorterProfileDeadline() throws Exception {
        var mock = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        var status = new AtomicInteger(200);
        var profile = new AtomicReference<>("{\"dhanClientId\":\"1234\",\"tokenValidity\":\"01/02/2030 14:30:00\"}");
        mock.createContext("/", exchange -> {
            try (exchange) {
                calls.incrementAndGet();
                var headers = exchange.getRequestHeaders();
                String reply;
                if (exchange.getRequestURI().getPath().equals("/v2/profile")) {
                    assertThat(headers.getFirst("access-token")).isEqualTo("example-credential");
                    assertThat(headers.getFirst("app_secret")).isNull();
                    reply = profile.get();
                } else {
                    assertThat(headers.getFirst("app_id")).isEqualTo("fixture-app");
                    assertThat(headers.getFirst("app_secret")).isEqualTo("fictional");
                    reply = switch (exchange.getRequestMethod() + " " + exchange.getRequestURI()) {
                        case "POST /app/generate-consent?client_id=1234" ->
                                "{\"status\":\"success\",\"consentAppId\":\"opaque\"}";
                        case "GET /app/consumeApp-consent?tokenId=once" ->
                                "{\"dhanClientId\":\"1234\",\"accessToken\":\"example-credential\",\"expiryTime\":\"2030-02-01T15:00:00.000\"}";
                        default -> throw new AssertionError();
                    };
                }
                if (status.get()==503) exchange.getResponseHeaders().add("Retry-After","0");
                exchange.sendResponseHeaders(status.get(), reply.length());
                exchange.getResponseBody().write(reply.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            }
        });
        mock.start();
        try {
            var settings = settings(mock.getAddress().getPort(), 5);
            var dhan = new DhanGateway(settings, new JsonMapper(), "Asia/Kolkata");
            assertThat(dhan.authorize()).endsWith("/login/consentApp-login?consentAppId=opaque");
            var grant = dhan.consume("once");
            assertThat(grant.expiry()).isEqualTo(Instant.parse("2030-02-01T09:30:00Z"));
            assertThat(dhan.validate(grant).expiry()).isEqualTo(Instant.parse("2030-02-01T09:00:00Z"));
            profile.set("{\"dhanClientId\":\"1234\",\"appId\":\"other\"}");
            assertThat(dhan.validate(grant)).isNull();
            profile.set("{\"dhanClientId\":\"9999\"}");
            assertThat(dhan.validate(grant)).isNull();
            assertThatThrownBy(() -> new DhanGateway(settings, new JsonMapper(), "").consume("once"))
                    .hasMessage("UNVERIFIABLE").hasNoCause();
            status.set(401);
            assertThatThrownBy(() -> dhan.validate(grant)).hasMessage("TOKEN_REJECTED").hasNoCause();
            status.set(503);
            assertThatThrownBy(() -> dhan.consume("once")).hasMessage("UNVERIFIABLE").hasNoCause();
            assertThat(calls.get()).isEqualTo(8);
            assertThat(grant.toString()).doesNotContain("example-credential");
        } finally {
            mock.stop(0);
        }
    }

    @Test void limitsAndProviderIsolation() {
        assertThatThrownBy(() -> settings(1234, 4, "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> settings(1234, 6)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BrokerSettings.Scope("owner","OTHER","123","app"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(settings(1234,5).toString()).doesNotContain("fictional");
    }

    private BrokerSettings settings(int port, int slots) {
        return settings(port,slots,"fictional");
    }

    private BrokerSettings settings(int port,int slots,String secret) {
        String url = "http://127.0.0.1:" + port;
        return new BrokerSettings(new BrokerSettings.Scope("fixture","DHAN","1234","data"),
                "fixture-app", secret, "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=",
                "fixture_owner_token_0000000000000", URI.create(url), URI.create(url+"/connect/login"),
                URI.create("http://127.0.0.1:18443"),true,true,Duration.ofSeconds(1),Duration.ofMinutes(1),
                Duration.ofSeconds(3),Duration.ofSeconds(5),Duration.ofSeconds(2),Duration.ofSeconds(30),
                Duration.ofSeconds(1),Duration.ofSeconds(1),slots,Map.of(
                    "mbdc",new BrokerSettings.Consumer("fixture_mbdc_token_00000000000000",slots),
                    "mbdc-history",new BrokerSettings.Consumer("fixture_history_token_00000000000",0)));
    }
}
