package com.messageflow.client.demo;

import com.messageflow.broker.server.TcpBrokerServer;
import com.messageflow.client.sdk.MessageFlowClient;
import com.messageflow.common.model.Topic;
import com.messageflow.common.protocol.CommandType;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.PacketCodec;
import com.messageflow.common.protocol.RoutingMode;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Automated end-to-end verification for MessageFlow:
 * 1. PacketCodec binary framing
 * 2. Topic wildcard matching (* and #)
 * 3. Work Queue Round-Robin across 2 consumers
 * 4. Multi-Broker Cluster Discovery (UDP Multicast) & TCP BROKER_SYNC
 */
public class MessageFlowIntegrationTest {
    public static void main(String[] args) throws Exception {
        testPacketCodec();
        testTopicWildcards();
        testBrokerRoutingAndClusterSync();
        System.out.println("ALL INTEGRATION TESTS PASSED!");
    }

    private static void testPacketCodec() throws Exception {
        MessagePacket original = new MessagePacket(
                CommandType.PUBLISH, RoutingMode.TOPIC, "order.created", "prod-1", "{\"id\":42}");
        original.setLamportClock(7);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        PacketCodec.writePacket(new DataOutputStream(baos), original);
        MessagePacket decoded = PacketCodec.readPacket(
                new DataInputStream(new ByteArrayInputStream(baos.toByteArray())));

        assertTrue(decoded.getCommand() == CommandType.PUBLISH, "Command mismatch");
        assertTrue(decoded.getRoutingMode() == RoutingMode.TOPIC, "RoutingMode mismatch");
        assertTrue("order.created".equals(decoded.getRoutingKey()), "RoutingKey mismatch");
        assertTrue(decoded.getLamportClock() == 7, "LamportClock mismatch");
        assertTrue("{\"id\":42}".equals(decoded.getPayloadAsString()), "Payload mismatch");
        System.out.println("[PASS] testPacketCodec");
    }

    private static void testTopicWildcards() {
        assertTrue(Topic.matches("order.*", "order.created"), "order.* should match order.created");
        assertTrue(!Topic.matches("order.*", "order.item.added"), "order.* should not match order.item.added");
        assertTrue(Topic.matches("order.#", "order.item.added"), "order.# should match order.item.added");
        assertTrue(Topic.matches("payment.*", "payment.success"), "payment.* should match payment.success");
        System.out.println("[PASS] testTopicWildcards");
    }

    private static void testBrokerRoutingAndClusterSync() throws Exception {
        TcpBrokerServer broker1 = new TcpBrokerServer("test-b1", "127.0.0.1", 19001);
        TcpBrokerServer broker2 = new TcpBrokerServer("test-b2", "127.0.0.1", 19002);
        broker1.start();
        broker2.start();

        // Wait for UDP Multicast heartbeat discovery (initial heartbeat fires immediately at t=0)
        Thread.sleep(1500);

        MessageFlowClient producer = new MessageFlowClient("test-prod", "127.0.0.1", 19001);
        MessageFlowClient topicSubOnB2 = new MessageFlowClient("test-sub-b2", "127.0.0.1", 19002);
        MessageFlowClient queueWorker1 = new MessageFlowClient("test-q1", "127.0.0.1", 19001);
        MessageFlowClient queueWorker2 = new MessageFlowClient("test-q2", "127.0.0.1", 19001);

        try {
            producer.connect();
            topicSubOnB2.connect();
            queueWorker1.connect();
            queueWorker2.connect();

            CountDownLatch syncLatch = new CountDownLatch(1);
            List<String> syncedPayloads = new CopyOnWriteArrayList<>();
            topicSubOnB2.subscribe(RoutingMode.TOPIC, "order.*", pkt -> {
                syncedPayloads.add(pkt.getPayloadAsString());
                syncLatch.countDown();
            });

            CountDownLatch queueLatch = new CountDownLatch(4);
            List<String> q1Msgs = new CopyOnWriteArrayList<>();
            List<String> q2Msgs = new CopyOnWriteArrayList<>();
            queueWorker1.subscribe(RoutingMode.QUEUE, "jobs", pkt -> {
                q1Msgs.add(pkt.getPayloadAsString());
                queueLatch.countDown();
            });
            queueWorker2.subscribe(RoutingMode.QUEUE, "jobs", pkt -> {
                q2Msgs.add(pkt.getPayloadAsString());
                queueLatch.countDown();
            });

            Thread.sleep(300);

            // 1. Test Multi-Broker Sync (Publish on B1 -> Receive on B2)
            producer.publish(RoutingMode.TOPIC, "order.created", "Order#1001");
            assertTrue(syncLatch.await(5, TimeUnit.SECONDS), "Cluster sync delivery timed out");
            assertTrue(syncedPayloads.contains("Order#1001"), "Broker 2 consumer did not receive synced message");
            System.out.println("[PASS] testMultiBrokerClusterSync");

            // 2. Test Work Queue Round-Robin
            for (int i = 1; i <= 4; i++) {
                producer.publish(RoutingMode.QUEUE, "jobs", "Job-" + i);
            }
            assertTrue(queueLatch.await(5, TimeUnit.SECONDS), "Work queue delivery timed out");
            assertTrue(q1Msgs.size() == 2 && q2Msgs.size() == 2,
                    "Expected 2-2 Round-Robin split, got q1=" + q1Msgs.size() + " q2=" + q2Msgs.size());
            System.out.println("[PASS] testWorkQueueRoundRobin");
        } finally {
            producer.disconnect();
            topicSubOnB2.disconnect();
            queueWorker1.disconnect();
            queueWorker2.disconnect();
            broker1.stop();
            broker2.stop();
        }
    }

    private static void assertTrue(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Assertion failed: " + message);
        }
    }
}
