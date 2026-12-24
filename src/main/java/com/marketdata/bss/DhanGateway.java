package com.marketdata.bss;

import static com.marketdata.bss.KiteGateway.Failure.*;

import com.marketdata.bss.KiteGateway.BrokerFailure;
import java.io.IOException;
import java.net.URI;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Only the individual consent flow and read-only session profile. No challenge automation. */
@Component
final class DhanGateway {
    private final BrokerSettings settings;
    private final ObjectMapper json;
    private final OkHttpClient http;
    private final ZoneId localExpiryZone;
    private static final int LIMIT = 65536;

    DhanGateway(BrokerSettings settings, ObjectMapper json, @Value("${bss.dhan-expiry-zone:}") String zone) {
        this.settings = settings;
        this.json = json;
        // Consuming consent is a one-shot operation despite its GET verb. OkHttp
        // can follow a 503 with Retry-After 0 even with connection retries off.
        http = KiteGateway.client(settings).newBuilder().addNetworkInterceptor(chain -> {
            var sent = chain.request().tag(java.util.concurrent.atomic.AtomicBoolean.class);
            if (sent == null || !sent.compareAndSet(false, true))
                throw new IOException("Dhan follow-up refused");
            return chain.proceed(chain.request());
        }).build();
        localExpiryZone = zone.isBlank() ? null : ZoneId.of(zone);
    }

    String authorize() {
        var url = auth("/app/generate-consent").addQueryParameter("client_id", settings.scope().account()).build();
        var data = send(application(url).post(KiteGateway.once(RequestBody.create(new byte[0], null))).build());
        if (!"success".equals(required(data, "status"))) throw unknown();
        String consent = required(data, "consentAppId");
        return auth("/login/consentApp-login").addQueryParameter("consentAppId", consent).build().toString();
    }

    record Grant(String token, Instant expiry) {
        @Override public String toString() { return "Grant[redacted]"; }
    }

    Grant consume(String tokenId) {
        var url = auth("/app/consumeApp-consent").addQueryParameter("tokenId", tokenId).build();
        var data = send(application(url).get().build());
        if (!identity(data)) return null;
        var access = required(data, "accessToken");
        if (!validToken(access)) throw unknown();
        return new Grant(access, expiry(required(data, "expiryTime")));
    }

    Grant validate(Grant grant) {
        var data = send(new Request.Builder().url(settings.apiBase().resolve("/v2/profile").toString())
                .header("access-token", grant.token()).header("dhanClientId", settings.scope().account()).get().build());
        if (!identity(data)) return null;
        // A profile may shorten the original deadline. It cannot extend an existing grant.
        for (var key : new String[]{"tokenValidity", "expiryTime"}) {
            if (data.has(key)) {
                Instant limit = expiry(required(data, key));
                if (limit.isBefore(grant.expiry())) grant = new Grant(grant.token(), limit);
            }
        }
        return grant;
    }

    private boolean identity(JsonNode data) {
        for (var key : new String[]{"appId", "app_id"}) {
            if (data.has(key) && !settings.apiKey().equals(required(data, key))) return false;
        }
        return settings.scope().account().equals(required(data, "dhanClientId"));
    }

    private HttpUrl.Builder auth(String path) {
        URI base = settings.mockMode() ? settings.apiBase() : settings.brokerLogin();
        return HttpUrl.get(base.resolve(path)).newBuilder();
    }

    private Request.Builder application(HttpUrl target) {
        return new Request.Builder().url(target)
                .header("app_id", settings.apiKey()).header("app_secret", settings.apiSecret());
    }

    private JsonNode send(Request request) {
        var once = request.newBuilder().tag(java.util.concurrent.atomic.AtomicBoolean.class,
                new java.util.concurrent.atomic.AtomicBoolean()).build();
        try (var response = http.newCall(once).execute()) {
            if (response.code() == 401) throw new BrokerFailure(TOKEN_REJECTED, 401);
            if (response.body() == null || response.code() >= 500 || response.code() == 429) throw unknown();
            byte[] bytes = response.peekBody(LIMIT + 1).bytes();
            if (bytes.length > LIMIT) throw unknown();
            JsonNode data = json.reader()
                    .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(bytes);
            if (data == null || !data.isObject()) throw unknown();
            if ("DH-901".equals(data.path("errorCode").asString("")))
                throw new BrokerFailure(TOKEN_REJECTED, response.code());
            if (response.code() != 200 || data.hasNonNull("errorCode")
                    || data.has("status") && !"success".equalsIgnoreCase(required(data,"status"))) throw unknown();
            return data;
        } catch (IOException | tools.jackson.core.JacksonException | IllegalArgumentException failure) {
            throw unknown();
        }
    }

    private static String required(JsonNode data, String field) {
        var value = data.get(field);
        if (value == null || !value.isString() || value.asString().isBlank()) throw unknown();
        return value.asString();
    }

    static boolean validToken(String token) {
        return token != null && token.matches("[\\x21-\\x7e]{8,8192}");
    }

    private Instant expiry(String value) {
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (DateTimeException noOffset) {
            if (localExpiryZone == null) throw unknown();
            try {
                var local = value.contains("/") ? LocalDateTime.parse(value,
                        DateTimeFormatter.ofPattern("dd/MM/uuuu HH:mm:ss").withResolverStyle(ResolverStyle.STRICT))
                        : LocalDateTime.parse(value.replace(' ', 'T'));
                var offsets = localExpiryZone.getRules().getValidOffsets(local);
                if (offsets.size() != 1) throw unknown();
                return local.toInstant(offsets.getFirst());
            } catch (DateTimeException badFormat) {
                throw unknown();
            }
        }
    }

    private static BrokerFailure unknown() { return new BrokerFailure(UNVERIFIABLE, 0); }
}
