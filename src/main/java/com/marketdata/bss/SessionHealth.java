package com.marketdata.bss;

import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

@Component("brokerSession")
final class SessionHealth implements HealthIndicator {
    private final SessionService sessions;

    SessionHealth(SessionService sessions) {
        this.sessions = sessions;
    }

    @Override
    public Health health() {
        try {
            var status = sessions.status();
            return (status.usable() ? Health.up() : Health.outOfService())
                    .withDetail("state", status.state()).build();
        } catch (DataAccessException unavailable) {
            return Health.down().build();
        }
    }
}
