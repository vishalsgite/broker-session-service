package com.marketdata.bss;

import java.net.URI;
import java.time.Duration;
import java.util.Base64;
import java.util.HashSet;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("bss")
record BrokerSettings(Scope scope, String apiKey, String apiSecret, String encryptionKey,
                      String ownerToken, URI apiBase, URI brokerLogin, URI publicBase,
                      boolean issuerEnabled, boolean mockMode, Duration requestTimeout, Duration intentLifetime,
                      Duration operationTimeout, Duration validationInterval, Duration validationRetry,
                      Duration validationMaxAge, Duration expiryMargin, Duration reconcileInterval,
                      int connectionCeiling, Map<String, Consumer> consumers) {
    record Scope(String owner, String provider, String account, String application) {
        Scope {
            require(identifier(owner) && ("KITE".equals(provider) || "DHAN".equals(provider)) && identifier(account) && identifier(application),
                    "Invalid BSS owner/provider/account/application binding");
        }
    }

    record Consumer(String token, int slots) {
        @Override
        public String toString() {
            return "Consumer[slots=" + slots + "]";
        }
    }

    BrokerSettings {
        boolean dhan = scope != null && "DHAN".equals(scope.provider());
        require(scope != null && identifier(apiKey) && (dhan && "MANUAL".equals(apiKey)
                        ? apiSecret == null || apiSecret.isEmpty()
                        : apiSecret != null && !apiSecret.isBlank()),
                "BSS requires a consistent application binding");
        if (dhan) {
            require(scope.account().matches("[0-9]{1,32}") && consumers != null
                            && consumers.keySet().equals(java.util.Set.of("mbdc", "mbdc-history"))
                            && consumers.get("mbdc-history").slots() == 0,
                    "Invalid Dhan account or consumer policy");
        }
        require(encryptionKey != null && validEncryptionKey(encryptionKey), "BSS requires a base64 256-bit AES key");
        require(bearer(ownerToken), "Invalid BSS owner bearer credential");
        if (mockMode) {
            require(validBase(apiBase, "http") && localMockHost(apiBase)
                            && URI.create(apiBase + "/connect/login").equals(brokerLogin)
                            && validBase(publicBase, "http") && "127.0.0.1".equals(publicBase.getHost()),
                    "Fixture endpoints must target the disposable mock and a loopback callback");
        } else if (dhan) {
            require(URI.create("https://api.dhan.co").equals(apiBase)
                            && URI.create("https://auth.dhan.co").equals(brokerLogin)
                            && validBase(publicBase, "https"), "Invalid Dhan origin");
        } else {
            require(URI.create("https://api.kite.trade").equals(apiBase)
                            && URI.create("https://kite.zerodha.com/connect/login").equals(brokerLogin)
                            && validBase(publicBase, "https"),
                    "Invalid HTTPS Kite API, login or BSS public base URL");
        }
        require(!dhan || operationTimeout != null && requestTimeout != null
                        && operationTimeout.compareTo(requestTimeout.multipliedBy(2)) > 0,
                "The Dhan operation deadline must allow exchange and validation");
        require(between(requestTimeout, Duration.ofMillis(100), Duration.ofSeconds(30))
                        && between(intentLifetime, Duration.ofSeconds(10), Duration.ofMinutes(10))
                        && between(operationTimeout, requestTimeout.plusSeconds(1), Duration.ofMinutes(2))
                        && between(reconcileInterval, Duration.ofMillis(100), Duration.ofSeconds(30))
                        && between(validationInterval, reconcileInterval, Duration.ofMinutes(5))
                        && between(validationRetry, reconcileInterval, validationInterval)
                        && between(validationMaxAge, validationInterval.plus(requestTimeout), Duration.ofMinutes(15))
                        && between(expiryMargin, Duration.ZERO, Duration.ofMinutes(5)),
                "Invalid BSS timeouts, validation policy or expiry margin");
        require(connectionCeiling >= 1 && connectionCeiling <= (dhan ? 5 : 3) && consumers != null && !consumers.isEmpty(),
                "Invalid provider websocket ceiling or consumer configuration");
        var tokens = new HashSet<String>();
        tokens.add(ownerToken);
        for (var entry : consumers.entrySet()) {
            var consumer = entry.getValue();
            require(identifier(entry.getKey()) && consumer != null && bearer(consumer.token())
                            && tokens.add(consumer.token()) && consumer.slots() >= 0
                            && consumer.slots() <= connectionCeiling,
                    "Invalid or duplicated BSS consumer identity, credential or socket allocation");
        }
        require(consumers.values().stream().mapToInt(Consumer::slots).sum() <= connectionCeiling,
                "BSS consumer allocations exceed the provider ceiling");
        consumers = Map.copyOf(consumers);
    }

    boolean dhan() { return "DHAN".equals(scope.provider()); }
    boolean manualDhan() { return dhan() && "MANUAL".equals(apiKey); }

    static boolean identifier(String input) {
        return input != null && input.matches("[A-Za-z0-9_-]{1,100}");
    }

    private static boolean bearer(String token) {
        return token != null && token.matches("[A-Za-z0-9_-]{32,200}");
    }

    private static boolean validEncryptionKey(String key) {
        try {
            return Base64.getDecoder().decode(key).length == 32;
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    private static boolean validBase(URI uri, String scheme) {
        return uri != null && scheme.equals(uri.getScheme()) && uri.getHost() != null
                && uri.getUserInfo() == null && uri.getRawQuery() == null && uri.getRawFragment() == null
                && uri.getRawPath().isEmpty() && (uri.getPort() == -1 || (uri.getPort() > 0 && uri.getPort() <= 65535));
    }

    private static boolean localMockHost(URI uri) {
        return "mock".equals(uri.getHost()) || "127.0.0.1".equals(uri.getHost());
    }

    private static boolean between(Duration value, Duration min, Duration max) {
        return value != null && value.compareTo(min) >= 0 && value.compareTo(max) <= 0;
    }

    private static void require(boolean valid, String message) {
        if (!valid) {
            throw new IllegalArgumentException(message);
        }
    }

    @Override
    public String toString() {
        return "BrokerSettings[redacted]";
    }
}
