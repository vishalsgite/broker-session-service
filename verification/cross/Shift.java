package com.marketdata.dhan;

import com.marketdata.connectivity.connection.*;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.connectivity.session.RoleClients;
import com.marketdata.connectivity.websocket.*;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.test.util.ReflectionTestUtils;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Accelerated synthetic 375-minute schedule. This tests broker/session boundaries.
 * Kite stops at raw ingress. Dhan continues through SQL and a committed consumer. */
public final class Shift {
    record Expected(String kind, UUID master, UUID canonical, int price, byte[] raw) {}
    static final LinkedHashMap<String,Expected> manifest=new LinkedHashMap<>();
    static final List<byte[]> index=new ArrayList<>();
    static final int OPEN=(int)TODAY.atTime(9,15).atZone(ZoneId.of("Asia/Kolkata")).toEpochSecond();
    static final String SQL="select count(*) from dhan_acquisition where product<>'ROSTER'";

    public static void main(String[] args) throws Exception {
        var dir=Path.of(args[0]);
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        try(var pg=EmbeddedPostgres.builder().start();
            var db=new PackagedSessions(pg,dir,false);
            var kb=PackagedSessions.kite(pg,dir);
            var rig=new PairRig(pg,dir,broker,db);
            var kp=new LoopbackWs();
            var reader=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                    "isolation.level","read_committed","enable.auto.commit",false),
                    new StringDeserializer(),new StringDeserializer())) {
            var part=new TopicPartition(TOPIC,0);
            reader.assign(List.of(part));reader.seek(part,0);
            kb.kiteLogin();
            var settings=RoleClients.settings(kb,false);
            var client=RoleClients.newConsumer(settings);
            var expectedKite=new ConcurrentLinkedQueue<byte[]>();
            var ingress=mock(MarketDataIngestionService.class);
            doAnswer(inv->{expectedKite.add(inv.<byte[]>getArgument(0));return null;})
                    .when(ingress).handleIncomingBinaryFrame(any(),anyString());
            var kite=new JavaNetKiteWebSocketClient(rig.client,ingress,mock(HeartbeatMonitor.class),
                    new ConnectionStateManager(e->{}),mock(WebSocketLivenessHealthIndicator.class),null,null,
                    settings,client,rig.owner,kp.uri().toString(),Duration.ofSeconds(8));
            var kc=new WebSocketConnection(new ConnectionIdentifier("fixture"));
            client.poll();
            kite.connect(kc,client.current().orElseThrow()).get(10,SECONDS);
            kite.sendSubscribe(kc,List.of(256265L));
            await().atMost(10,SECONDS).until(()->kp.messages().size()==1);
            assertTrue(kp.messages().getFirst().contains("256265"));
            try(var heartbeats=Executors.newSingleThreadScheduledExecutor()) {
                var renewal=heartbeats.scheduleWithFixedDelay(()->{client.poll();rig.auth.poll();},0,1,SECONDS);
                try {
                    assertTrue(rig.auth.claim(2));
                    var previous=rig.roster.symbols.get("ROOT-FUT");
                    offer(rig,kp,0,150,false);
                    assertTrue(rig.auth.drained());
                    assertTrue(rig.auth.claim(2));
                    offer(rig,kp,150,375,true);
                    assertTrue(rig.auth.drained());
                    assertEquals(377,manifest.size());
                    assertEquals(375,index.size());
                    await().atMost(15,SECONDS).until(()->expectedKite.size()==375);
                    for(var raw:index) assertArrayEquals(raw,expectedKite.remove());
                    assertTrue(expectedKite.isEmpty());
                    assertTrue(client.isUsable(1));
                    kite.disconnect(kc,1000,"close").get(10,SECONDS);
                    client.releaseSockets();
                    db.issue(2);rig.refresh(2);
                    rig.roll();
                    var next=rig.roster.symbols.get("ROOT-NEXTFUT");
                    assertNotNull(next);
                    assertFalse(rig.roster.symbols.containsKey("ROOT-FUT"));
                    assertNotEquals(next.canonical(),previous.canonical());
                    assertEquals(EXPIRY.plusDays(7),next.instrument().expiryDate());
                    assertTrue(rig.auth.claim(2));
                    offer(rig,null,0,1,false);
                    assertTrue(rig.auth.drained());
                    assertEquals(378,manifest.size());
                    assertEquals(378,rig.db.queryForObject(SQL+" and acknowledged_at is null",Integer.class));
                    rig.store.publish(); rig.store.publish();
                    var accepted=new HashSet<String>();
                    long deadline=System.nanoTime()+SECONDS.toNanos(36);
                    while(accepted.size()<manifest.size()){
                        assertTrue(System.nanoTime()<deadline);
                        for(var rec:reader.poll(Duration.ofMillis(100))){
                            var doc=JSON.readTree(rec.value());
                            var id=doc.get("delivery").asText();
                            assertTrue(accepted.add(id));
                            var item=manifest.get(id);
                            assertNotNull(item);
                            assertEquals(item.canonical.toString(),rec.key());
                            assertEquals(item.kind,doc.get("product").asText());
                            if(item.kind.equals("CAS_INDEX")) assertEquals(25003,doc.get("data").intValue());
                            else {
                                var o=doc.at("/observations/0");
                                assertEquals(item.price,o.at("/fields/PRICE/number").intValue());
                                if(item.kind.equals("FULL")) {
                                    assertTrue(o.at("/fields/OI/number").isNumber());
                                    assertEquals(0,o.at("/fields/OI/number").intValue());
                                    assertEquals(item.price-1,o.at("/fields/BIDS/levels/0/price").intValue());
                                    assertEquals(item.price+1,o.at("/fields/ASKS/levels/0/price").intValue());
                                }
                            }
                            assertFalse(doc.path("analyticsEligible").asBoolean(true));
                        }
                    }
                    assertEquals(manifest.keySet(),accepted);
                    assertEquals(reader.position(part),reader.endOffsets(List.of(part)).get(part).longValue());
                    rig.db.query("select delivery,master,original,canonical,product,acknowledged_at from dhan_acquisition where product<>'ROSTER'",rs->{
                        String id=rs.getString("delivery");
                        assertTrue(accepted.remove(id));
                        var want=manifest.get(id);
                        assertEquals(want.canonical,rs.getObject("canonical"));
                        assertEquals(want.master,rs.getObject("master"));
                        assertEquals(want.kind,rs.getString("product"));
                        assertArrayEquals(want.raw,rs.getBytes("original"));
                        assertNotNull(rs.getTimestamp("acknowledged_at"));
                    });
                    assertTrue(accepted.isEmpty());
                    assertEquals(0,rig.store.pendingReceipts());
                    System.out.println("PASS DUAL-09 G1 login 2 origins. 375 Kite raw. 1 Dhan pre-open reference + 375 regular + 1 closing + 1 new expiry confirmed SQL and Kafka. Reconnect at 150, SQL lock, EOD drain, G2 new subscription.");
                } finally {renewal.cancel(false);}
            }
        } finally {broker.destroy();}
    }

    static void offer(PairRig rig,LoopbackWs kp,int start,int end,boolean close) throws Exception {
        var s=rig.auth.current().orElseThrow();
        var id=ConnectionIdentifier.of("DHAN_WS_CONN_1");
        var conn=new WebSocketConnection(id);
        var spot=rig.roster.spot();
        var future=rig.roster.symbols.get(kp==null?"ROOT-NEXTFUT":"ROOT-FUT");
        var security=kp==null ? 22:21;
        when(rig.routes.getConnections()).thenReturn(List.of(conn));
        when(rig.routes.allocatedInstruments(id)).thenReturn(Set.of(spot.key(),future.key()));
        try(var dp=new LoopbackWs();var auction=new LoopbackWs()){
            var http=mock(HttpClient.class);
            var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
            when(http.newWebSocketBuilder()).thenReturn(builder);
            var callbacks=new ArrayList<WebSocket.Listener>();
            when(builder.buildAsync(any(),any())).thenAnswer(inv->{
                callbacks.add(inv.getArgument(1));
                return rig.client.newWebSocketBuilder().buildAsync(callbacks.size()==1?dp.uri():auction.uri(),callbacks.getLast());
            });
            var wire=new JavaNetDhanWebSocketClient(http,mock(HeartbeatMonitor.class),new DhanConnectionStateManager(e->{}),
                    null,e->{},null,rig.props);
            ReflectionTestUtils.setField(wire,"gateway",rig.gateway);
            wire.connectManaged(conn,s,rig.auth).get(10,SECONDS);
            wire.sendSubscribe(conn,com.marketdata.config.application.ApplicationProperties.DhanSubscriptionMode.FULL,List.of(future.key(),spot.key()));
            await().atMost(10,SECONDS).until(()->dp.messages().size()==1);
            assertTrue(dp.messages().getFirst().contains(Integer.toString(security)));
            var source=ReflectionTestUtils.getField(callbacks.getFirst(),"source");
            int frame=0;
            var live=new ArrayList<byte[]>();
            var ordinary=new ArrayList<byte[]>();
            if(kp!=null&&start==0){
                var ref=packet(2,16,0,11).putFloat(25001).putInt(OPEN-900).array();
                var key="v1:DHAN:"+source+":"+(++frame)+":0:0";
                assertNull(manifest.put(key,new Expected("LAST_PRICE",rig.roster.master,spot.canonical(),25001,ref)));
                ordinary.add(ref);
            }
            for(int n=start;n<end;n++){
                int price=25002+n;
                if(kp!=null){
                    var msg=ByteBuffer.allocate(36).putShort((short)1).putShort((short)32)
                          .putInt(256265).putInt(price*100).putInt(2600000).putInt(2490000).putInt(2500000).putInt(2500000)
                          .putInt(price*100-2500000).putInt(OPEN+n*60).array();
                    index.add(msg);live.add(msg);
                }
                var packet=prices(8,security).putFloat(8,price).putInt(14,OPEN+n*60)
                        .putFloat(18,25002+n*0.5f).putInt(22,100+2*n)
                        .putFloat(46,25002).putFloat(54,price).putFloat(58,25002);
                for(int i=0;i<5;i++) packet.putFloat(74+20*i,price-i-1).putFloat(78+20*i,price+i+1);
                var full=packet.array();
                var key="v1:DHAN:"+source+":"+(++frame)+":0:0";
                assertNull(manifest.put(key,new Expected("FULL",rig.roster.master,future.canonical(),price,full)));
                ordinary.add(full);
            }
            if(start==150) {
                try(var hold=rig.pool.getConnection()){
                    hold.setAutoCommit(false);
                    try(var lock=hold.createStatement()){lock.execute("lock table dhan_acquisition in share mode");}
                    dp.binary(ordinary.removeFirst());
                    await().atMost(8,SECONDS).until(()->rig.db.queryForObject(
                         "select exists(select from pg_locks where relation='dhan_acquisition'::regclass and not granted)",Boolean.class));
                    hold.commit();
                }
            }
            for(var msg:live)kp.binary(msg);
            for(var msg:ordinary)dp.binary(msg);
            await().atMost(45,SECONDS).until(()->rig.db.queryForObject(SQL,Integer.class)==manifest.size());
            if(close){
                var specialist=new DhanSpecialists(http,rig.auth,rig.store,rig.owner);
                var listener=specialist.new Listener(new DhanSpecialists.Channel(0,List.of(spot)),rig.roster);
                listener.open();
                await().atMost(10,SECONDS).until(()->auction.messages().size()==1);
                var src=ReflectionTestUtils.getField(listener,"source");
                var cas=packet(10,12,0,11).putFloat(25003).array();
                assertNull(manifest.put(src+"/1/0",new Expected("CAS_INDEX",rig.roster.master,spot.canonical(),25003,cas)));
                auction.binary(cas);
                await().atMost(15,SECONDS).until(()->rig.db.queryForObject(SQL,Integer.class)==manifest.size());
                listener.close();auction.awaitClosed();
            }
            wire.disconnect(conn,1000,"next").get(10,SECONDS);
            dp.awaitClosed();
            await().atMost(10,SECONDS).until(rig.auth::drained);
        }
    }
}
