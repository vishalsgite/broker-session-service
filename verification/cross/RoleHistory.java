package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.dhan.PackagedSessions;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.model.OptionType;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.math.BigDecimal;
import java.time.*;
import java.util.UUID;
import org.springframework.web.client.RestClient;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public final class RoleHistory {
    public static void request(PackagedSessions dhan,String url) {
        var base=HistoricalTestProperties.create();
        var config=new ApplicationProperties(new ApplicationProperties.Provider("dhan",base.provider().kite(),
                dhan.configuration(true)),base.ingestion(),base.buffer(),base.health(),base.historical());
        var beans=new org.springframework.beans.factory.support.DefaultListableBeanFactory();
        beans.registerSingleton("mapper",new ObjectMapper().findAndRegisterModules());
        var auth=new DhanAuthServiceImpl(config,beans.getBeanProvider(ObjectMapper.class),
                beans.getBeanProvider(Clock.class),"HISTORICAL");
        try {
            var from=LocalDate.now(ZoneId.of("Asia/Kolkata")).with(java.time.temporal.TemporalAdjusters.previous(DayOfWeek.TUESDAY)).atTime(3,45).toInstant(ZoneOffset.UTC);
            // Scope this probe to BSS request credentials. V62 has its own dated approval integration test.
            var resolver=mock(DhanInstrumentMappingResolver.class);
            var ce=new DhanInstrumentMapping(50001L,new UUID(123,45),"111","NSE_FNO","OPTIDX",
                    "NFO","NFO-OPT","NIFTY","NIFTY25000CE",InstrumentType.CE,LocalDate.now(ZoneId.of("Asia/Kolkata")).plusDays(9),
                    new BigDecimal("25000"),OptionType.CE,50,new BigDecimal("0.05"));
            when(resolver.resolve(50001L,from,from.plusSeconds(60))).thenReturn(ce);
            var http=new RestClientDhanHistoricalHttpTransport(RestClient.builder().baseUrl(url).build());
            var client=new DhanHistoricalClient(config,http,resolver,new DhanRequestRateLimiter(config),new SimpleMeterRegistry(),auth);
            auth.poll();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(10)).until(()->auth.current().isPresent());
            var rows=client.fetchCandles(50001,from,from.plusSeconds(60),HistoricalInterval.MINUTE,false,true);
            assertEquals(1,rows.size());
            var bar=rows.getFirst();
            assertEquals("DHAN",bar.sourceProvider());
            assertEquals(50001L,bar.instrumentToken());
            assertEquals(0,bar.close().compareTo(new BigDecimal("11")));
            assertEquals(0L,bar.openInterest());
            assertEquals(100L,bar.volume());
            assertEquals(from,bar.bucketStartTime());
        } finally {
            auth.stop();
        }
    }
}
