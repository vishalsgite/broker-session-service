package com.marketdata.dhan;
import com.marketdata.config.application.*;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.dhan.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.test.util.ReflectionTestUtils;
import java.net.http.*;
import java.time.*;
import java.util.*;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import com.marketdata.fixture.LoopbackWs;
import org.springframework.kafka.core.*;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mockito.Mockito.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient;
public final class TransportRace {
    // Read actual FULL rows on this source. Evaluate the selector only, not the identity join.
    static HybridSelection.State select(PairRig rig,HybridSelection.State prior,int count,int price) throws Exception {
        await().atMost(Duration.ofSeconds(10)).until(()->rig.db.queryForObject(
                "select count(*) from dhan_acquisition where product='FULL'", Integer.class)==count);
        var rows=rig.db.queryForList("""
                select evidence::text from dhan_acquisition where product='FULL' and source_id=(
                select source_id from dhan_acquisition where product='FULL' order by admission desc limit 1)
                order by admission desc
                """,String.class);
        var stored=new ArrayList<com.marketdata.observation.MarketObservation>();
        for(String text:rows) {
            var doc=JSON.readTree(text);
            assertFalse(doc.path("analyticsEligible").asBoolean(true));
            stored.add(JSON.treeToValue(doc.at("/observations/0"),com.marketdata.observation.MarketObservation.class));
        }
        assertEquals(count==2?2:1,stored.size());
        var rule=HybridSelectionTest.RECEIPT;
        var current=new HybridSelection.Inputs("DHAN/"+stored.getFirst().scope().generation(),stored);
        var result=HybridSelection.decide(HybridSelectionTest.policy("bridge",rule),rule,Instant.now(),
                rig.owner.generation(),prior,HybridSelection.Inputs.EMPTY,current);
        var selected=result.selected().get(HybridSelection.Product.PRICE);
        assertNotNull(selected,result.withheld().toString());
        assertEquals(price,selected.number(com.marketdata.observation.MarketObservation.Field.PRICE).intValueExact());
        assertEquals(stored.getLast().delivery(),selected.delivery());
        return result.next();
    }

    public static void main(String[] args) throws Exception {
      try(var pg=EmbeddedPostgres.builder().start();var bss=new PackagedSessions(pg,Path.of(args[0]),false)){
        try(var rig=new PairRig(pg,Path.of(args[0]),null,bss);
            var peer1=new LoopbackWs();var peer2=new LoopbackWs()){
            assertTrue(rig.auth.claim(1));
            var calls=new java.util.concurrent.atomic.AtomicInteger();
            var listeners=new java.util.concurrent.CopyOnWriteArrayList<WebSocket.Listener>();
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(),any())).thenAnswer(inv->{
                var peer=calls.incrementAndGet()==1?peer1:peer2;
                listeners.add(inv.getArgument(1));
                return rig.client.newWebSocketBuilder().buildAsync(peer.uri(),inv.getArgument(1));
            });
            var state=new DhanConnectionStateManager(e->{});
            var wire=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),state,null,e->{},null,rig.props);
            ReflectionTestUtils.setField(wire,"gateway",rig.gateway);
            var manager=new DhanWebSocketConnectionManager(wire,state,rig.auth,rig.props);
            ReflectionTestUtils.setField(manager,"gateway",rig.gateway);
            ReflectionTestUtils.setField(rig.gateway,"sockets",manager);
            var future=rig.roster.symbols.get("ROOT-FUT").key();
            var old=rig.roster.symbols.get("ROOT-CALL").key();
            var replacement=rig.roster.symbols.get("ROOT-CALL2").key();
            manager.subscribe(List.of(future,old));
            manager.startConnections().get(20,TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(6)).until(()->peer1.messages().size()==1);
            assertTrue(peer1.messages().getFirst().contains("31"));
            var conn=manager.getPrimaryConnection().orElseThrow();
            var socket=conn.getSocket();
            int trade=(int)Instant.now().getEpochSecond();
            peer1.binary(prices(8,21).putFloat(8,102).putInt(14,trade).array());
            var first=select(rig,HybridSelection.State.EMPTY,1,102);
            peer1.binary(prices(8,21).putFloat(8,98).putInt(14,trade-1).array());
            var delayed=select(rig,first,2,102);
            await().atMost(Duration.ofSeconds(10)).until(()->rig.gateway.quote(future).isPresent());
            var gate=new java.util.concurrent.CountDownLatch(1);
            try(var exec=java.util.concurrent.Executors.newFixedThreadPool(2)){
                var err=exec.submit(()->{gate.await();listeners.getFirst().onError(socket,new java.io.IOException("interrupted")); return null;});
                var close=exec.submit(()->{gate.await();peer1.send(0x88,new byte[]{3,(byte)232}); return null;});
                gate.countDown();err.get();close.get();
            }
            await().atMost(Duration.ofSeconds(10)).until(rig.auth::drained);
            assertTrue(rig.gateway.quote(future).isEmpty());
            manager.unsubscribe(List.of(old));
            manager.subscribe(List.of(replacement));
            manager.subscribe(List.of(future,replacement));
            assertEquals(Set.of(future,replacement),manager.allocatedInstruments(conn.getConnectionId()));
            var active=manager.startConnections();
            listeners.getFirst().onClose(socket,1000,"duplicate");
            listeners.getFirst().onError(socket,new java.io.IOException("delayed"));
            active.get(20,TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(6)).until(()->peer2.messages().size()==1);
            var members=JSON.readTree(peer2.messages().getFirst()).findValuesAsText("SecurityId");
            assertEquals(2,members.size()); assertEquals(Set.of("21","33"),Set.copyOf(members));
            assertEquals(2,calls.get());
            assertEquals(1,ReflectionTestUtils.getField(rig.auth,"charged"));
            assertThrows(IllegalStateException.class,()->rig.auth.reserve(rig.auth.current().orElseThrow()));
            peer2.binary(prices(8,21).putFloat(8,103).putInt(14,trade).array());
            select(rig,delayed,3,103);
            await().atMost(Duration.ofSeconds(10)).until(()->rig.gateway.quote(future).isPresent());
            assertEquals(103,rig.gateway.quote(future).orElseThrow().at("/observations/0/fields/PRICE/number").asDouble());
            wire.disconnect(conn,1000,"done").get(10,TimeUnit.SECONDS);
            peer2.awaitClosed();
            await().atMost(Duration.ofSeconds(10)).until(rig.auth::drained);
            assertEquals(3,rig.db.queryForObject("select count(*) from dhan_acquisition where product='FULL'",Integer.class));
            System.out.println("PASS DUAL-07 G1 same source 102,98->102 reconnect 103. WS-09 real close raced with error, duplicate old terminal notices, single replacement. WS-10 [21,31] -> [21,33] once, charge 1->0->1->0");
            manager.stopAllConnections();
        }
      }
    }
}
