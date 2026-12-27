package com.marketdata.bss;

import org.springframework.context.annotation.Profile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import org.springframework.boot.SpringApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

/** Isolated qualification launcher. Only selected by the explicit test profile and never bundled in the service jar. */
@Profile("fixture-clock")
public final class QualificationClock {
    private QualificationClock() {}

    public static void main(String[] args) {
        if (!"true".equals(System.getenv("BSS_MOCK_MODE"))
                || !System.getenv("BSS_JDBC_URL").startsWith("jdbc:postgresql://127.0.0.1:")
                || !System.getenv("BSS_API_BASE").startsWith("http://127.0.0.1:")) {
            throw new IllegalArgumentException("Loopback fixture required");
        }
        SpringApplication.run(new Class<?>[]{BrokerSessionApplication.class, QualificationClock.class}, args);
    }

    @Bean
    @Primary
    static Clock fixtureClock() {
        var timeline = Path.of(System.getenv("TEST_TIMELINE"));
        return new Clock() {
            public Instant instant() {
                try {
                    return Instant.parse(Files.readString(timeline).strip());
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }

            public ZoneId getZone() { return ZoneOffset.UTC; }
            public Clock withZone(ZoneId zone) { return Clock.fixed(instant(), zone); }
        };
    }
}
