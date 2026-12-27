package com.marketdata.dhan;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.config.application.*;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.ownership.GatewayGenerationTest;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.dhan.*;
import com.marketdata.observation.ObservationJournal;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;
import java.net.http.*;
import java.time.*;
import java.util.*;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.kafka.core.*;
import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.*;

/** Managed Dhan consumer, installed roster and gateway. Shares MBDC fixtures.
 * The owner is fenced in PostgreSQL. Local transports replace the external provider. */
final class PairRig implements AutoCloseable {
    private final java.util.concurrent.ScheduledExecutorService authority =
            java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
    final HikariDataSource pool = new HikariDataSource();
    final JdbcTemplate db;
    final DhanStore store;
    final DhanAuthServiceImpl auth;
    final DhanGateway gateway;
    DhanRoster roster;
    final ApplicationProperties props;
    final com.marketdata.connectivity.ownership.LiveGatewayOwnership owner;
    final java.util.function.Supplier<DhanRoster> replacement;
    final KafkaTemplate<String,Object> producer;
    final HttpClient client=HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
    final DhanWebSocketConnectionManager routes=mock(DhanWebSocketConnectionManager.class);

    PairRig(EmbeddedPostgres pg, Path receipts, EmbeddedKafkaKraftBroker broker, PackagedSessions sessions) throws Exception {
        pool.setDataSource(pg.getPostgresDatabase());
        pool.setMaximumPoolSize(6);
        db=new JdbcTemplate(pool);
        for (String name : List.of("11__canonical_instrument_mapping","45__live_gateway_ownership",
                "51__typed_market_observations","54__gateway_generation","61__dhan_acquisition"))
            new ResourceDatabasePopulator(new ClassPathResource("db/migration/V"+name+".sql")).execute(pool);
        owner=GatewayGenerationTest.gateway(db);
        owner.initialize();
        authority.scheduleWithFixedDelay(owner::checkRegistration,5,5,TimeUnit.SECONDS);
        var named=new NamedParameterJdbcTemplate(db);
        var mappings=new CanonicalInstrumentMappingServiceImpl(new JdbcCanonicalInstrumentRepository(named),
                new JdbcProviderInstrumentMappingRepository(named),event -> {});
        props=DhanTestProperties.with(sessions.configuration(false));
        var beans=new org.springframework.beans.factory.support.DefaultListableBeanFactory();
        beans.registerSingleton("mapper",JSON);
        auth=new DhanAuthServiceImpl(props,beans.getBeanProvider(com.fasterxml.jackson.databind.ObjectMapper.class),beans.getBeanProvider(Clock.class),"GATEWAY");
        sessions.issue(1);
        refresh(1);
        DhanScripMasterParser.parse(new ByteArrayInputStream(CSV.getBytes(UTF_8)),entries::add);
        var kafka=new KafkaProperties();
        if (broker!=null) kafka.setBootstrapServers(List.of(broker.getBrokersAsString()));
        producer=broker==null ? null : new KafkaProducerConfig(JSON,kafka).durableKafkaTemplate();
        var settings=new DhanSettings("SPOT","VIX","ROOT","v1",List.of("STOCK"),1,1,1,List.of(),0,0,
                List.of(),List.of(),List.of(),2,Duration.ofSeconds(4),true,false,
                EnumSet.allOf(DhanSettings.Product.class),List.of("RSI_14"),"5",10,Duration.ofMinutes(1),Duration.ofMinutes(5),TOPIC);
        store=new DhanStore(owner,new ObservationJournal(db,JSON),JSON,db,producer,settings);
        ReflectionTestUtils.setField(store,"wideDepthTopic","offline.wide");
        store.openCustody(new MockEnvironment().withProperty(
                "marketdata.provider.dhan.pro.receipt-directory",receipts.toString()));
        replacement=()->owner.withQuotePin(tx -> store.install(() -> {
            var r=new DhanRoster(settings,TODAY,entries,mappings::registerMapping);
            r.bind(auth.current().orElseThrow());
            return r;
        }));
        roster=replacement.get();
        gateway=new DhanGateway(props,settings,owner,mock(DhanInstrumentMappingSyncService.class),
                mappings,auth,store,mock(WebSocketLivenessHealthIndicator.class),mock(HttpClient.class),false);
        ReflectionTestUtils.setField(gateway,"current",roster);
        ReflectionTestUtils.setField(gateway,"subscribed",roster.all.keySet());
        ReflectionTestUtils.setField(gateway,"sockets",routes);
    }

    void refresh(int g) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(12)).until(()->{
            auth.poll();return auth.current().filter(x->x.generation()==g).isPresent();
        });
    }

    private final ArrayList<DhanScripMasterParser.Entry> entries=new ArrayList<>();
    void roll() throws Exception {
        String next=CSV.replace(EXPIRY.toString(),EXPIRY.plusDays(7).toString())
             .replace("D,21,FUTIDX,ROOT-FUT","D,22,FUTIDX,ROOT-NEXTFUT")
             .replace("D,3","D,4").replace("ROOT-CALL","ROOT-NEXTCALL").replace("ROOT-PUT","ROOT-NEXTPUT");
        entries.clear();
        DhanScripMasterParser.parse(new ByteArrayInputStream(next.getBytes(UTF_8)),entries::add);
        advance();
    }

    void advance() {
        roster=replacement.get();
        ReflectionTestUtils.setField(gateway,"current",roster);
        ReflectionTestUtils.setField(gateway,"subscribed",roster.all.keySet());
    }
    @Override public void close() throws Exception {
        auth.stop();
        authority.close();
        store.closeCustody();
        if (producer!=null) ((DefaultKafkaProducerFactory<?,?>)producer.getProducerFactory()).destroy();
        client.close();
        pool.close();
    }
}
