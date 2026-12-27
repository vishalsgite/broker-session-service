package com.marketdata.dhan;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.websocket.JavaNetDhanWebSocketClient;
import com.marketdata.fixture.LoopbackWs;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.ByteArrayOutputStream;
import java.net.http.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public final class RateBridge {
    private record Expected(UUID master,int price,byte[] raw,boolean full) { }
    // Short rotation probe. The sustained runs belong to DhanLoopbackIT.
    private static final int SECONDS=3;
    private static final Duration WAIT=Duration.ofSeconds(60);

    public static void main(String[] args) throws Exception {
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        var dir=Path.of(args[0]);
        try (var pg=EmbeddedPostgres.builder().start();
             var d=new PackagedSessions(pg,dir,false);
             var rig=new PairRig(pg,dir,broker,d);
             var reader=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                     "isolation.level","read_committed","enable.auto.commit",false),
                     new StringDeserializer(),new StringDeserializer())) {
            var part=new TopicPartition(TOPIC,0);
            reader.assign(List.of(part));
            reader.seek(part,0);
            assertTrue(rig.auth.claim(1));
            int g=1;
            for(int rate : new int[]{300,700,1000,500}) {
                var inputs=new LinkedHashMap<String,Expected>();
                var canonical=rig.roster.symbols.get("ROOT-FUT").canonical();
                var old=rig.roster.session();
                var pending=send(rig,d,rate,inputs,true);
                var fresh=rig.auth.current().orElseThrow();
                assertEquals(++g,fresh.generation());
                assertNotEquals(old.id(),fresh.id());
                assertEquals(pending,inputs.size());
                assertTrue(rig.auth.drained());
                rig.advance();
                assertEquals(canonical,rig.roster.symbols.get("ROOT-FUT").canonical());
                assertTrue(rig.auth.claim(1));
                rig.store.publish();
                send(rig,d,rate,inputs,false);
                var observed=new HashSet<String>();
                long began=System.nanoTime();
                while(observed.size()<inputs.size()) {
                    assertTrue(System.nanoTime()-began<TimeUnit.SECONDS.toNanos(120));
                    rig.store.publish();
                    for(var row:reader.poll(Duration.ofMillis(100))) {
                        var event=JSON.readTree(row.value());
                        String delivery=event.get("delivery").asText();
                        var expected=inputs.get(delivery);
                        assertTrue(observed.add(delivery));
                        assertNotNull(expected);
                        assertEquals("DHAN",event.path("provider").asText());
                        assertFalse(event.path("analyticsEligible").asBoolean(true));
                        assertEquals(canonical.toString(),row.key());
                        var observation=event.at("/observations/0");
                        assertEquals(canonical.toString(),observation.at("/scope/canonical").asText());
                        assertEquals(21,observation.at("/scope/securityId").asInt());
                        assertArrayEquals(expected.raw,Base64.getDecoder().decode(event.at("/data/raw").asText()));
                        assertEquals(expected.price/4d,observation.at("/fields/PRICE/number").asDouble());
                        assertEquals(event.path("receipt"),observation.at("/clocks/knownAt"));
                        if(expected.full) {
                            assertEquals(0,observation.at("/fields/OI/number").asInt(-1));
                            assertEquals(21000,observation.at("/fields/VOLUME/number").asInt());
                            assertEquals(2,observation.at("/fields/LAST_QUANTITY/number").asInt());
                            assertEquals(99.5,observation.at("/fields/AVERAGE/number").asDouble());
                        } else assertFalse(observation.path("fields").has("OI"));
                    }
                }
                assertEquals(inputs.keySet(),observed);
                assertEquals(reader.position(part),reader.endOffsets(List.of(part)).get(part).longValue());
                assertEquals(0,rig.store.pendingReceipts());
                rig.db.query("""
                    SELECT source_id,delivery,original,master,price,acknowledged_at FROM dhan_acquisition
                    WHERE product IN ('FULL','LAST_PRICE')
                    """, rs->{
                    var item=inputs.get(rs.getString("delivery"));
                    if(item==null) return;
                    assertTrue(observed.remove(rs.getString("delivery")));
                    assertEquals(item.master,rs.getObject("master"));
                    assertEquals(item.price/4d,rs.getDouble("price"));
                    assertNotNull(rs.getTimestamp("acknowledged_at"));
                    assertArrayEquals(item.raw,rs.getBytes("original"));
                });
                assertTrue(observed.isEmpty());
                assertEquals(0,rig.db.queryForObject("select count(*) from dhan_acquisition where product='QUARANTINE'",Integer.class));
                System.out.printf("DUAL-10 rate=%d burst=%b elapsedOffer=%d g=%d->%d retiredIgnored=1 pendingAtSwitch=%d acceptedAndConfirmed=%d additionalDrainMs=%d%n",
                    rate,rate==500,SECONDS*2,g-1,g,pending,inputs.size(),(System.nanoTime()-began)/1_000_000);
            }
        } finally {broker.destroy();}
        System.out.println("PASS managed loads");
    }

    private static int send(PairRig rig,PackagedSessions sessions,int rate,Map<String,Expected> inputs,boolean rotate) throws Exception {
        var session=rig.auth.current().orElseThrow();
        rig.refresh((int)session.generation());
        var listener=new AtomicReference<WebSocket.Listener>();
        var id=ConnectionIdentifier.of("DHAN_WS_CONN_1");
        var conn=new WebSocketConnection(id);
        when(rig.routes.getConnections()).thenReturn(List.of(conn));
        when(rig.routes.allocatedInstruments(id)).thenReturn(Set.of(rig.roster.symbols.get("ROOT-FUT").key()));
        try(var peer=new LoopbackWs()) {
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            when(builder.buildAsync(any(),any())).thenAnswer(inv->{
                assertTrue(listener.compareAndSet(null,inv.getArgument(1)));
                return rig.client.newWebSocketBuilder().buildAsync(peer.uri(),listener.get());
            });
            var wire=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),new DhanConnectionStateManager(e->{}),
                    null,e->{},null,rig.props);
            ReflectionTestUtils.setField(wire,"gateway",rig.gateway);
            wire.connectManaged(conn,session,rig.auth).get(10,TimeUnit.SECONDS);
            var source=ReflectionTestUtils.getField(listener.get(),"source");
            var frames=new ArrayList<byte[]>();
            var next=0;
            for(int t=1;t<=10*SECONDS;t++) {
                var frame=new ByteArrayOutputStream();
                for(int n=0;n<rate/10+(rotate&&t==1&&rate==500 ? 250:0);n++) {
                    var full=n%10==0;
                    var q=400+inputs.size()%17;
                    byte[] bytes=full?prices(8,21).putFloat(8,q/4f).array()
                            :packet(2,16,2,21).putFloat(q/4f).putInt(TRADE).array();
                    assertNull(inputs.put("v1:DHAN:"+source+":"+t+":"+n+":0",new Expected(rig.roster.master,q,bytes,full)));
                    frame.writeBytes(bytes); next++;
                }
                frames.add(frame.toByteArray());
            }
            String count="select count(*) from dhan_acquisition where source_id=?";
            long start=System.nanoTime();
            for (int q=0;q<frames.size();q++) {
                long due=start+q*100_000_000L;
                while(System.nanoTime()<due) LockSupport.parkNanos(Math.max(0,due-System.nanoTime()));
                peer.binary(frames.get(q));
            }
            long cutoff=start+SECONDS*1_000_000_000L;
            while(System.nanoTime()<cutoff) LockSupport.parkNanos(Math.max(0,cutoff-System.nanoTime()));
            var sql=rig.db.queryForObject(count,Integer.class,source);
            long cut=System.nanoTime();
            var total=next;
            await().atMost(WAIT).until(()->rig.db.queryForObject(count,Integer.class,source)==total);
            System.out.printf("OFFER rate=%d g=%d scheduledAndSent=%d sql=%d sampleMs=%d drained=%d elapsedMs=%d%n",
                    rate,session.generation(),total,sql,(cut-start)/1_000_000,total,(System.nanoTime()-start)/1_000_000);
            var pending=rig.db.queryForObject(count+" and acknowledged_at is null",Integer.class,source);
            assertEquals(total,pending);
            if(rotate) {
                sessions.issue((int)session.generation()+1);
                rig.refresh((int)session.generation()+1);
                peer.binary(prices(8,21).putFloat(8,999f).array());
            }
            wire.disconnect(conn,1000,"finished").get(10,TimeUnit.SECONDS);
            peer.awaitClosed();
            await().atMost(WAIT).until(rig.auth::drained);
            assertEquals(total,rig.db.queryForObject(count,Integer.class,source));
            return pending;
        }
    }
}
