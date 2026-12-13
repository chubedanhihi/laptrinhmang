package com.messageflow.broker;

import com.messageflow.model.MessagePacket;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Bộ điều phối thông điệp trung tâm:
 * - TOPIC (Pub/Sub): phát tán đến mọi Consumer đã đăng ký Topic.
 * - QUEUE (Work Queue): lưu vào LinkedBlockingQueue và chia đều theo Round-Robin.
 */
public class MessageRouter {
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<ClientHandler>> topicSubs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<ClientHandler>> queueSubs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, LinkedBlockingQueue<MessagePacket>> queues = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> roundRobinIndex = new ConcurrentHashMap<>();

    private final AtomicLong publishedCount = new AtomicLong(0);
    private final AtomicLong deliveredCount = new AtomicLong(0);
    private final AtomicLong ackedCount = new AtomicLong(0);

    private Consumer<String> logger;

    public void setLogger(Consumer<String> logger) {
        this.logger = logger;
    }

    public void subscribe(MessagePacket.Mode mode, String key, ClientHandler client) {
        if (key == null || key.isEmpty()) {
            return;
        }
        if (mode == MessagePacket.Mode.QUEUE) {
            queueSubs.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).addIfAbsent(client);
            roundRobinIndex.putIfAbsent(key, new AtomicInteger(0));
            log(client.getClientId() + " đăng ký [QUEUE] " + key);
            drainQueue(key);
        } else {
            topicSubs.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).addIfAbsent(client);
            log(client.getClientId() + " đăng ký [TOPIC] " + key);
        }
    }

    public void removeClient(ClientHandler client) {
        for (CopyOnWriteArrayList<ClientHandler> list : topicSubs.values()) {
            list.remove(client);
        }
        for (CopyOnWriteArrayList<ClientHandler> list : queueSubs.values()) {
            list.remove(client);
        }
    }

    public void publish(MessagePacket packet) {
        publishedCount.incrementAndGet();
        if (packet.getMode() == MessagePacket.Mode.QUEUE) {
            LinkedBlockingQueue<MessagePacket> queue = queues.computeIfAbsent(
                    packet.getKey(), k -> new LinkedBlockingQueue<>());
            queue.offer(packet);
            log("[PUB][QUEUE] " + packet.getKey() + " (id=" + packet.getMessageId() + ")");
            drainQueue(packet.getKey());
        } else {
            CopyOnWriteArrayList<ClientHandler> subs = topicSubs.get(packet.getKey());
            int sent = 0;
            if (subs != null) {
                for (ClientHandler client : subs) {
                    if (client.isConnected()) {
                        client.send(packet.copyAsDeliver());
                        deliveredCount.incrementAndGet();
                        sent++;
                    }
                }
            }
            log("[PUB][TOPIC] " + packet.getKey() + " -> " + sent + " Consumer (id=" + packet.getMessageId() + ")");
        }
    }

    private void drainQueue(String queueName) {
        LinkedBlockingQueue<MessagePacket> queue = queues.get(queueName);
        CopyOnWriteArrayList<ClientHandler> consumers = queueSubs.get(queueName);
        if (queue == null || consumers == null || consumers.isEmpty()) {
            return;
        }
        AtomicInteger counter = roundRobinIndex.computeIfAbsent(queueName, k -> new AtomicInteger(0));
        while (!queue.isEmpty() && !consumers.isEmpty()) {
            int idx = Math.floorMod(counter.getAndIncrement(), consumers.size());
            ClientHandler target = consumers.get(idx);
            if (!target.isConnected()) {
                consumers.remove(target);
                continue;
            }
            MessagePacket msg = queue.poll();
            if (msg != null) {
                target.send(msg.copyAsDeliver());
                deliveredCount.incrementAndGet();
                log("[DELIVER][QUEUE] " + queueName + " -> " + target.getClientId() + " (id=" + msg.getMessageId() + ")");
            }
        }
    }

    public void handleAck(String messageId, String clientId) {
        ackedCount.incrementAndGet();
        log("[ACK] " + clientId + " xác nhận tin id=" + messageId);
    }

    public long getPublishedCount() {
        return publishedCount.get();
    }

    public long getDeliveredCount() {
        return deliveredCount.get();
    }

    public long getAckedCount() {
        return ackedCount.get();
    }

    public Map<String, String> getRoutingSummary() {
        Map<String, String> summary = new LinkedHashMap<>();
        for (Map.Entry<String, CopyOnWriteArrayList<ClientHandler>> e : topicSubs.entrySet()) {
            if (!e.getValue().isEmpty()) {
                summary.put("TOPIC: " + e.getKey(), e.getValue().size() + " subscribers");
            }
        }
        for (Map.Entry<String, CopyOnWriteArrayList<ClientHandler>> e : queueSubs.entrySet()) {
            int pending = queues.containsKey(e.getKey()) ? queues.get(e.getKey()).size() : 0;
            if (!e.getValue().isEmpty() || pending > 0) {
                summary.put("QUEUE: " + e.getKey(), e.getValue().size() + " workers, " + pending + " chờ");
            }
        }
        return summary;
    }

    private void log(String msg) {
        if (logger != null) {
            logger.accept(msg);
        }
    }
}
