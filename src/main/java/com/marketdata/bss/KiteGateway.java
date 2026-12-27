package com.marketdata.bss;

import java.io.IOException;
import java.net.Proxy;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import okhttp3.FormBody;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.RequestBody;
import okio.BufferedSink;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
final class KiteGateway {
    enum Failure { TOKEN_REJECTED, REQUEST_REJECTED, UNVERIFIABLE }
    record Exchange(String apiKey, String account, String broker, String token) {
        @Override public String toString() { return "Exchange[redacted]"; }
    }

    static final class BrokerFailure extends RuntimeException {
        final Failure failure;
        final int httpStatus;

        BrokerFailure(Failure failure, int httpStatus) {
            super(failure.name());
            this.failure = failure;
            this.httpStatus = httpStatus;
        }
    }

    private static final int MAX_RESPONSE_BYTES = 65_536;
    private final BrokerSettings settings;
    private final ObjectMapper json;
    private final OkHttpClient http;

    KiteGateway(BrokerSettings settings, ObjectMapper json) {
        this.settings = settings;
        this.json = json;
        http = client(settings);
    }

    static OkHttpClient client(BrokerSettings settings) {
        return new OkHttpClient.Builder()
                .callTimeout(settings.requestTimeout())
                .followRedirects(false)
                .followSslRedirects(false)
                .retryOnConnectionFailure(false)
                .protocols(List.of(Protocol.HTTP_1_1))
                .proxy(Proxy.NO_PROXY)
                .build();
    }

    String loginUrl(String correlation) {
        return HttpUrl.get(settings.brokerLogin()).newBuilder()
                .addQueryParameter("v", "3")
                .addQueryParameter("api_key", settings.apiKey())
                .addQueryParameter("redirect_params", "bss_intent=" + correlation).build().toString();
    }

    Exchange exchange(String requestToken) {
        var form = new FormBody.Builder()
                .add("api_key", settings.apiKey())
                .add("request_token", requestToken)
                .add("checksum", sha256(settings.apiKey() + requestToken + settings.apiSecret()))
                .build();
        var data = send(request("/session/token").post(once(form)).build());
        String token = value(data, "access_token");
        if (token == null || !token.matches("[\\x21-\\x7e]{1,2048}")) {
            throw new BrokerFailure(Failure.UNVERIFIABLE, 200);
        }
        return new Exchange(value(data, "api_key"), value(data, "user_id"), value(data, "broker"), token);
    }

    boolean profileMatches(String accessToken) {
        var data = send(request("/user/profile").header("Authorization", authorization(accessToken)).get().build());
        String account = value(data, "user_id");
        String broker = value(data, "broker");
        if (account == null || broker == null) {
            throw new BrokerFailure(Failure.UNVERIFIABLE, 200);
        }
        return settings.scope().account().equals(account) && "ZERODHA".equals(broker);
    }

    void revoke(String accessToken) {
        var url = HttpUrl.get(settings.apiBase().resolve("/session/token")).newBuilder()
                .addQueryParameter("api_key", settings.apiKey()).addQueryParameter("access_token", accessToken).build();
        var data = send(request("/session/token").url(url).delete(once(RequestBody.create(new byte[0], null))).build());
        if (!data.isBoolean() || !data.asBoolean()) {
            throw new BrokerFailure(Failure.UNVERIFIABLE, 200);
        }
    }

    private String authorization(String token) {
        return "token " + settings.apiKey() + ":" + token;
    }

    private Request.Builder request(String path) {
        return new Request.Builder().url(settings.apiBase().resolve(path).toString()).header("X-Kite-Version", "3");
    }

    private JsonNode send(Request request) {
        try (var response = http.newCall(request).execute()) {
            int code = response.code();
            // A rate-limit or gateway error cannot carry decisive credential evidence.
            if (code == 429 || code >= 500 || response.body() == null) {
                throw new BrokerFailure(Failure.UNVERIFIABLE, code);
            }
            byte[] body = response.peekBody(MAX_RESPONSE_BYTES + 1L).bytes();
            if (body.length > MAX_RESPONSE_BYTES) {
                throw new BrokerFailure(Failure.UNVERIFIABLE, code);
            }
            // Identity and outcome must not depend on the order of duplicate JSON members.
            var envelope = json.reader()
                    .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(body);
            if (response.isSuccessful() && "success".equals(value(envelope, "status"))) {
                return envelope.path("data");
            }
            String type = value(envelope, "error_type");
            if (code == 403 && "TokenException".equals(type)) {
                throw new BrokerFailure(Failure.TOKEN_REJECTED, code);
            }
            if (code >= 400 && code < 500 && ("InputException".equals(type) || "UserException".equals(type))) {
                throw new BrokerFailure(Failure.REQUEST_REJECTED, code);
            }
            throw new BrokerFailure(Failure.UNVERIFIABLE, code);
        } catch (IOException | tools.jackson.core.JacksonException failure) {
            throw new BrokerFailure(Failure.UNVERIFIABLE, 0);
        }
    }

    static RequestBody once(RequestBody body) {
        // Prevent OkHttp follow-up requests (including a retryable response) for broker writes.
        return new RequestBody() {
            @Override public MediaType contentType() { return body.contentType(); }
            @Override public long contentLength() throws IOException { return body.contentLength(); }
            @Override public void writeTo(BufferedSink target) throws IOException { body.writeTo(target); }
            @Override public boolean isOneShot() { return true; }
        };
    }

    private static String value(JsonNode node, String field) {
        var value = node == null ? null : node.get(field);
        return value != null && value.isString() ? value.asString() : null;
    }

    static String sha256(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }
}
