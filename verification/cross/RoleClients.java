package com.marketdata.connectivity.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.dhan.PackagedSessions;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;

public final class RoleClients {
    public static BrokerSessionProperties settings(PackagedSessions kite, boolean history) {
        return new BrokerSessionProperties(kite.base,history?"mbdc-history":"mbdc",
                history?"h".repeat(36):PackagedSessions.KITE_LIVE, "fixture","FIX123","market",true,
                Duration.ofSeconds(3),Duration.ofMillis(100),Duration.ofSeconds(30),
                Duration.ofSeconds(4),Duration.ZERO,Duration.ofSeconds(4));
    }
    public static HttpBrokerSessionClient newConsumer(BrokerSessionProperties settings) {
        return new HttpBrokerSessionClient(settings, "OFFLINE_TEST_ONLY",new ObjectMapper().findAndRegisterModules(),
                Clock.systemUTC(), HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build());
    }
}
