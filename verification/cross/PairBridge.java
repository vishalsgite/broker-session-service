package com.marketdata.dhan;

import com.marketdata.connectivity.connection.*;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.session.*;
import com.marketdata.connectivity.websocket.*;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.historical.client.*;
import com.marketdata.historical.dhan.RoleHistory;
import com.marketdata.historical.model.HistoricalInterval;
import com.marketdata.historical.rateLimit.HistoricalRateLimiter;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.springframework.test.util.ReflectionTestUtils;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public final class PairBridge {
    // A stopped origin cannot prolong a grant beyond its contact deadline.
    static final Duration WAIT=Duration.ofSeconds(20);

    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        try (var pg=EmbeddedPostgres.builder().start();
             var k=PackagedSessions.kite(pg,dir);
             var d=new PackagedSessions(pg,dir,false);
             var rig=new PairRig(pg,dir,null,d);
             var kp=new LoopbackWs();
             var dp=new LoopbackWs()) {
            k.kiteLogin();
            var liveSettings=RoleClients.settings(k,false);
            var histSettings=RoleClients.settings(k,true);
            var live=RoleClients.newConsumer(liveSettings);
            var hist=RoleClients.newConsumer(histSettings);
            var data=mock(MarketDataIngestionService.class);
            var kite=new JavaNetKiteWebSocketClient(rig.client,data,mock(HeartbeatMonitor.class),
                    new ConnectionStateManager(e->{}),mock(WebSocketLivenessHealthIndicator.class),null,null,
                    liveSettings,live,rig.owner,kp.uri().toString(),Duration.ofSeconds(6));
            var kc=new WebSocketConnection(new ConnectionIdentifier("synthetic"));
            var histories=new AtomicInteger();
            var bad=new AtomicInteger();
            var peer=com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
            var base="http://127.0.0.1:"+peer.getAddress().getPort();
            var packet=ByteBuffer.allocate(12).putShort((short)1).putShort((short)8).putInt(12345).putInt(12575).array();
            peer.createContext("/",ex->{
                try (ex) {
                    histories.incrementAndGet();
                    byte[] reply;
                    if (ex.getRequestURI().getPath().equals("/v2/charts/intraday")) {
                        if (!"synthetic_market_1".equals(ex.getRequestHeaders().getFirst("access-token"))
                                || !"111".equals(JSON.readTree(ex.getRequestBody()).path("securityId").asText())) bad.incrementAndGet();
                        kp.binary(packet);
                        reply="""
                                {"timestamp":[%d],"open":[10],"high":[12],"low":[9],
                                 "close":[11],"volume":[100],"open_interest":[0]}
                                """.formatted(TODAY.with(java.time.temporal.TemporalAdjusters.previous(DayOfWeek.TUESDAY)).atTime(3,45).toEpochSecond(ZoneOffset.UTC)).getBytes(UTF_8);
                    } else {
                        if (!"token OFFLINE_TEST_ONLY:synthetic_market_kite".equals(ex.getRequestHeaders().getFirst("Authorization"))
                                || !ex.getRequestURI().getPath().equals("/instruments/historical/12345/minute")) bad.incrementAndGet();
                        dp.binary(prices(8,21).putFloat(8,112.5f).array());
                        reply="""
                                {"status":"success","data":{"candles":[["2024-01-02T09:15:00+0530",100,105,98,102,45,123]]}}
                                """.getBytes(UTF_8);
                    }
                    ex.getResponseHeaders().add("Content-Type","application/json");
                    ex.sendResponseHeaders(200,reply.length);
                    ex.getResponseBody().write(reply);
                } catch (Exception failed) { bad.incrementAndGet(); }
            });
            peer.start();
            try {
                live.poll();
                assertTrue(live.isUsable(1));
                kite.connect(kc,live.current().orElseThrow()).get(10,TimeUnit.SECONDS);
                kite.sendSubscribe(kc,List.of(12345L));
                await().atMost(WAIT).until(()->kp.messages().size()==1);
                assertTrue(kp.messages().getFirst().contains("12345"));
                var dhanHistory=HttpBrokerSessionClient.dhan(d.configuration(true),JSON,Clock.systemUTC());
                dhanHistory.poll();
                assertTrue(dhanHistory.isUsable(1));
                assertFalse(dhanHistory.claimSockets(1));
                RoleHistory.request(d,base);
                verify(data,timeout(6000)).handleIncomingBinaryFrame(eq(packet),anyString());
                assertEquals(1,histories.get());
                assertEquals(0,bad.get());
                System.out.println("H04 Kite G1 12345 LTP frame received during Dhan G1 111 CE history, 50001 close 11 OI0 volume100, history claim denied");

                rig.refresh(1);
                assertTrue(rig.auth.claim(1));
                var http=mock(HttpClient.class);
                var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
                when(http.newWebSocketBuilder()).thenReturn(builder);
                var handshakes=new AtomicInteger();
                when(builder.buildAsync(any(),any())).thenAnswer(inv->{
                    handshakes.incrementAndGet();
                    return rig.client.newWebSocketBuilder().buildAsync(dp.uri(),inv.getArgument(1));
                });
                var state=new DhanConnectionStateManager(e->{});
                var holder=new AtomicReference<DhanWebSocketConnectionManager>();
                var wire=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),state,null,e->{
                    if(e instanceof DhanFeedDisconnectedEvent error) holder.get().onFeedDisconnected(error);
                },null,rig.props);
                ReflectionTestUtils.setField(wire,"gateway",rig.gateway);
                var manager=new DhanWebSocketConnectionManager(wire,state,rig.auth,rig.props);
                holder.set(manager);
                ReflectionTestUtils.setField(manager,"gateway",rig.gateway);
                ReflectionTestUtils.setField(rig.gateway,"sockets",manager);
                var key=rig.roster.symbols.get("ROOT-FUT").key();
                manager.subscribe(List.of(key));
                manager.startConnections().get(20,TimeUnit.SECONDS);
                await().atMost(WAIT).until(()->dp.messages().size()==1);
                assertTrue(dp.messages().getFirst().contains("21"));
                var api=new DefaultHistoricalApiClientFactory(histSettings,base,Duration.ofSeconds(10));
                var client=new KiteHistoricalClientImpl(hist,mock(HistoricalRateLimiter.class),HistoricalTestProperties.create(),api);
                hist.poll();
                assertTrue(hist.isUsable(1));
                assertFalse(hist.claimSockets(1));
                var from=Instant.parse("2024-01-02T03:45:00Z");
                var candles=client.fetchCandles(12345,from,from.plusSeconds(60),HistoricalInterval.MINUTE,false,true);
                assertEquals(1,candles.size());
                var bar=candles.getFirst();
                assertEquals("KITE",bar.sourceProvider());
                assertEquals(12345L,bar.instrumentToken());
                assertEquals(102,bar.close().intValueExact());
                assertEquals(45L,bar.volume());
                assertEquals(123L,bar.openInterest());
                assertEquals(from,bar.bucketStartTime());
                assertEquals(0,bad.get());
                assertEquals(2,histories.get());
                await().atMost(WAIT).until(()->rig.gateway.quote(key).isPresent());
                assertEquals(112.50,rig.gateway.quote(key).orElseThrow().at("/observations/0/fields/PRICE/number").asDouble());
                assertEquals(1,rig.db.queryForObject("select count(*) from dhan_acquisition where product='FULL'",Integer.class));
                System.out.println("H05 Dhan G1 21 FULL 112.50 SQL=1 during Kite G1 12345 history close102 OI123 volume45, history claim denied");
                var claimed=rig.auth.current().orElseThrow().identity();
                var kiteId=live.current().orElseThrow().sessionId();
                assertNotEquals(kiteId,claimed.id());
                int reason=Integer.parseInt(System.getProperty("case.reason","806"));
                if(reason==806) {
                    rig.refresh(1);
                    live.poll();
                    d.stop();
                    rig.auth.poll();
                    live.poll();
                    assertTrue(live.isUsable(1));
                    await().pollInterval(Duration.ofMillis(550)).atMost(Duration.ofSeconds(39)).until(()->{
                        live.poll();
                        assertTrue(live.isUsable(1));
                        return rig.auth.current().isEmpty();
                    });
                    kp.binary(packet);
                    verify(data,timeout(3000).times(2)).handleIncomingBinaryFrame(eq(packet),anyString());
                    dp.binary(prices(8,21).putFloat(8,999f).array());
                    k.stop();
                    live.poll();
                    await().atMost(WAIT).until(()->live.current().isEmpty());
                    kp.binary(packet);
                    assertTrue(rig.auth.current().isEmpty());
                    k.start();
                    live.poll();
                    assertEquals(kiteId,live.current().orElseThrow().sessionId());
                    kp.binary(packet);
                    verify(data,timeout(3000).times(3)).handleIncomingBinaryFrame(eq(packet),anyString());
                    d.start();
                    rig.refresh(1);
                    live.poll();
                    assertEquals(claimed,rig.auth.current().orElseThrow().identity());
                    dp.binary(prices(8,21).putFloat(8,113.75f).array());
                    await().atMost(WAIT).until(()->rig.gateway.quote(key).filter(
                        row->row.at("/observations/0/fields/PRICE/number").asDouble()==113.75).isPresent());
                    assertEquals(2,rig.db.queryForObject("select count(*) from dhan_acquisition where product='FULL'",Integer.class));
                    System.out.println("DUAL-11 H25 stop D then K, D grant expired with K usable, then both unavailable, restore K then D G1 unchanged, D rejected 999 and SQL accepted 2. K 3/4 forwarded.");
                }
                live.poll();
                rig.refresh(1);
                dp.binary(packet(50,10,0,0).putShort((short)reason).array());
                var connection=manager.getPrimaryConnection().orElseThrow();
                @SuppressWarnings("unchecked") var suspended=(Set<ConnectionIdentifier>)ReflectionTestUtils.getField(manager,"suspended");
                await().atMost(WAIT).until(()->suspended.contains(connection.getConnectionId()));
                assertEquals(reason==806,rig.auth.dataDenied());
                assertEquals(claimed,rig.auth.current().orElseThrow().identity());
                assertEquals(0,rig.auth.rejectionReasonCode());
                assertEquals(kiteId,live.current().orElseThrow().sessionId());
                kp.binary(packet);
                verify(data,timeout(3000).times(reason==806?4:2)).handleIncomingBinaryFrame(eq(packet),anyString());
                if(reason==806) {
                    var blocked=manager.forceReconnect(connection.getConnectionId());
                    assertTrue(blocked.isCompletedExceptionally());
                    d.issue(2,24);
                    rig.refresh(2);
                    assertTrue(rig.auth.dataDenied());
                    await().pollInterval(Duration.ofMillis(600)).atMost(Duration.ofSeconds(20)).until(()->{
                        live.poll();
                        assertTrue(live.isUsable(1));
                        rig.auth.poll();
                        return rig.auth.current().isEmpty();
                    });
                    kp.binary(packet);
                    verify(data,timeout(3000).times(5)).handleIncomingBinaryFrame(eq(packet),anyString());
                    assertEquals(2,rig.db.queryForObject("select count(*) from dhan_acquisition where product='FULL'",Integer.class));
                    System.out.println("H13 account 806 G1 remains valid, reconnect denied, G2 did not restore entitlement. H12 G2 withheld at margin. K G1 continues");
                } else {
                    assertEquals(805,reason);
                    System.out.println("REAL-04 account 805 configured ceiling four, one connected, suspended after denial, login and Kite active");
                }
                kite.disconnect(kc,1000,"finished").get(10,TimeUnit.SECONDS);
                live.releaseSockets();
                wire.disconnect(manager.getPrimaryConnection().orElseThrow(),1000,"finished").get(10,TimeUnit.SECONDS);
                manager.stopAllConnections();
                await().atMost(WAIT).until(rig.auth::drained);
                assertEquals(1,handshakes.get());
            } finally {
                peer.stop(0);
            }
        }
        System.out.println("PASS opposite histories");
    }
}
