package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.JacksonConfig;
import com.marketdata.config.redis.RedisConfig;
import com.marketdata.connectivity.session.RoleClients;
import com.marketdata.dhan.PackagedSessions;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.GenericContainer;
import static com.marketdata.connectivity.ownership.QuoteAuthorityTest.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

public final class CacheBridge {
    public static void main(String[] args) throws Exception {
        try (var redis=new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
             var pg=EmbeddedPostgres.builder().start();
             var k=PackagedSessions.kite(pg,Path.of(args[0]))) {
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            migrate(sql);
            var owner=GatewayGenerationTest.gateway(sql);
            owner.initialize();
            var client=RoleClients.newConsumer(RoleClients.settings(k,false));
            long token=5001;
            redis.start();
            var initial=new LettuceConnectionFactory(
                    new org.springframework.data.redis.connection.RedisStandaloneConfiguration(redis.getHost(),redis.getMappedPort(6379)),
                    org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration.builder()
                            .commandTimeout(java.time.Duration.ofSeconds(3)).build());
            initial.afterPropertiesSet();
            try {
                var template=new RedisConfig().redisTemplate(initial,new JacksonConfig().objectMapper());
                var writer=cache(template,Runnable::run,owner);
                k.kiteLogin();
                client.poll();
                assertTrue(client.isUsable(1));
                writer.updateQuoteCache(quote(token,2));
                assertEquals(quote(token,2),writer.getBoundQuote(scope(token)).orElseThrow());
                assertEquals(0,redis.execInContainer("redis-cli","SAVE").getExitCode());
                redis.getDockerClient().stopContainerCmd(redis.getContainerId()).withTimeout(3).exec();
                k.kiteLogin(2);
                client.poll();
                assertFalse(client.isUsable(1));
                assertTrue(client.isUsable(2));
                assertFalse(Boolean.TRUE.equals(redis.getDockerClient().inspectContainerCmd(redis.getContainerId())
                        .exec().getState().getRunning()));
                assertTrue(writer.getLatestQuote(token).isEmpty());
                assertEquals(1,sql.queryForObject("select count(*) from gateway_quote_head",Integer.class));
            } finally {
                initial.destroy();
            }
            redis.getDockerClient().startContainerCmd(redis.getContainerId()).exec();
            await().atMost(20,TimeUnit.SECONDS).ignoreExceptions().until(
                    ()->"PONG".equals(redis.execInContainer("redis-cli","PING").getStdout().trim()));
            var ports=redis.getDockerClient().inspectContainerCmd(redis.getContainerId()).exec()
                    .getNetworkSettings().getPorts().getBindings();
            int port=Integer.parseInt(ports.get(com.github.dockerjava.api.model.ExposedPort.tcp(6379))[0].getHostPortSpec());
            var fresh=new LettuceConnectionFactory(redis.getHost(),port);
            fresh.afterPropertiesSet();
            try {
                owner.checkRegistration();
                client.poll();
                assertTrue(client.isUsable(2));
                var recovered=new RedisConfig().redisTemplate(fresh,new JacksonConfig().objectMapper());
                var active=cache(recovered,Runnable::run,owner);
                active.updateQuoteCache(quote(token,4));
                cache(recovered,Runnable::run,owner).updateQuoteCache(quote(token,3));
                assertEquals(quote(token,4),cache(recovered,Runnable::run,owner).getBoundQuote(scope(token)).orElseThrow());
                assertEquals(1,sql.queryForObject("select count(*) from gateway_quote_head",Integer.class));
                System.out.println("PASS ROT-11 Redis stopped at G1->G2, old session withheld, head retained. New G2 writer 4, delayed 3, fresh reader 4.");
            } finally {
                fresh.destroy();
            }
        }
    }
}
