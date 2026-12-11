package com.messageflow.broker.engine;

import com.messageflow.broker.server.ClientSession;
import com.messageflow.broker.storage.FileWalStorage;
import com.messageflow.common.model.LamportClock;
import com.messageflow.common.protocol.CommandType;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.RoutingMode;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Bộ điều phối thông điệp trung tâm (Routing Engine):
 * - Work Queue (LinkedBlockingQueue + Round-Robin)
 * - Pub/Sub (Topic wildcard * và #)
 * - Tích hợp LamportClock, FileWalStorage, AckRetryScheduler và đồng bộ Cluster
 */
public class MessageRouter {
    private final TopicRegistry registry;
    private final FileWalStorage walStorage;
    private final LamportClock lamportClock;
    private final AckRetryScheduler ackRetryScheduler;
    private final ConcurrentHashMap<String, LinkedBlockingQueue<MessagePacket>> workQueues = new ConcurrentHashMap<>();

    private final AtomicLong totalPublished = new AtomicLong(0);
    private final AtomicLong totalDelivered = new AtomicLong(0);
    private final AtomicLong totalAcked = new AtomicLong(0);
    private final AtomicLong totalSyncedOut = new AtomicLong(0);
    private final AtomicLong totalSyncedIn = new AtomicLong(0);

    private volatile Consumer<MessagePacket> clusterSyncBroadcaster;
    private volatile Consumer<String> eventLogger;

    public MessageRouter(TopicRegistry registry, FileWalStorage walStorage, LamportClock lamportClock) {
        this.registry = registry;
        this.walStorage = walStorage;
        this.lamportClock = lamportClock;
        this.ackRetryScheduler = new AckRetryScheduler(5000, 3, this::handleRetry);
    }

    public void start() {
        ackRetryScheduler.start();
        List<MessagePacket> unacked = walStorage.loadUnackedQueueMessages();
        for (MessagePacket packet : unacked) {
            LinkedBlockingQueue<MessagePacket> queue = workQueues.computeIfAbsent(
                    packet.getRoutingKey(), k -> new LinkedBlockingQueue<>());
            queue.offer(packet);
        }
        if (!unacked.isEmpty()) {
            log("Recovered " + unacked.size() + " unacked QUEUE messages from WAL.");
        }
    }

    public void stop() {
        ackRetryScheduler.stop();
    }

    public void setClusterSyncBroadcaster(Consumer<MessagePacket> clusterSyncBroadcaster) {
        this.clusterSyncBroadcaster = clusterSyncBroadcaster;
    }

    public void setEventLogger(Consumer<String> eventLogger) {
        this.eventLogger = eventLogger;
    }

    public void routeIncoming(MessagePacket packet, boolean fromClusterSync) {
        if (packet == null) {
            return;
        }
        long updatedClock = lamportClock.update(packet.getLamportClock());
        if (!fromClusterSync) {
            packet.setLamportClock(updatedClock);
            totalPublished.incrementAndGet();
        } else {
            totalSyncedIn.incrementAndGet();
        }

        walStorage.appendMessage(packet);

        if (packet.getRoutingMode() == RoutingMode.QUEUE) {
            LinkedBlockingQueue<MessagePacket> queue = workQueues.computeIfAbsent(
                    packet.getRoutingKey(), k -> new LinkedBlockingQueue<>());
            queue.offer(packet);
            drainQueue(packet.getRoutingKey());
        } else {
            List<ClientSession> subscribers = registry.getMatchingTopicSubscribers(packet.getRoutingKey());
            for (ClientSession session : subscribers) {
                deliverToConsumer(packet, session);
            }
            log(String.format("[%s] TOPIC '%s' -> %d subscriber(s) (clock=%d)",
                    fromClusterSync ? "SYNC-IN" : "PUB",
                    packet.getRoutingKey(), subscribers.size(), packet.getLamportClock()));
        }

        if (!fromClusterSync && clusterSyncBroadcaster != null) {
            totalSyncedOut.incrementAndGet();
            clusterSyncBroadcaster.accept(packet.copyWithCommand(CommandType.BROKER_SYNC));
        }
    }

    public void drainQueue(String queueName) {
        LinkedBlockingQueue<MessagePacket> queue = workQueues.get(queueName);
        if (queue == null) {
            return;
        }
        while (!queue.isEmpty()) {
            ClientSession consumer = registry.nextQueueConsumer(queueName, null);
            if (consumer == null) {
                break;
            }
            MessagePacket next = queue.poll();
            if (next == null) {
                break;
            }
            deliverToConsumer(next, consumer);
        }
    }

    public void handleAck(String messageId, String consumerId) {
        if (ackRetryScheduler.acknowledge(messageId, consumerId)) {
            totalAcked.incrementAndGet();
            walStorage.markAcked(messageId);
        }
    }

    private void deliverToConsumer(MessagePacket packet, ClientSession consumer) {
        if (consumer == null || !consumer.isConnected()) {
            return;
        }
        MessagePacket deliverPacket = packet.copyWithCommand(CommandType.DELIVER);
        ackRetryScheduler.track(deliverPacket, consumer);
        consumer.sendPacket(deliverPacket);
        totalDelivered.incrementAndGet();
    }

    private void handleRetry(AckRetryScheduler.PendingDelivery delivery) {
        MessagePacket packet = delivery.getPacket();
        ClientSession failedConsumer = delivery.getConsumer();
        log(String.format("[RETRY #%d] msg=%s mode=%s key=%s (prev=%s)",
                delivery.getRetryCount(), packet.getMessageId(), packet.getRoutingMode(),
                packet.getRoutingKey(), failedConsumer.getClientId()));

        if (packet.getRoutingMode() == RoutingMode.QUEUE) {
            ClientSession alternate = registry.nextQueueConsumer(packet.getRoutingKey(), failedConsumer);
            if (alternate != null) {
                deliverToConsumer(packet, alternate);
            } else if (failedConsumer.isConnected()) {
                deliverToConsumer(packet, failedConsumer);
            } else {
                workQueues.computeIfAbsent(packet.getRoutingKey(), k -> new LinkedBlockingQueue<>()).offer(packet);
            }
        } else if (failedConsumer.isConnected()) {
            deliverToConsumer(packet, failedConsumer);
        }
    }

    public Map<String, Integer> getQueueDepths() {
        Map<String, Integer> depths = new LinkedHashMap<>();
        for (Map.Entry<String, LinkedBlockingQueue<MessagePacket>> entry : workQueues.entrySet()) {
            depths.put(entry.getKey(), entry.getValue().size());
        }
        return depths;
    }

    public long getTotalPublished() {
        return totalPublished.get();
    }

    public long getTotalDelivered() {
        return totalDelivered.get();
    }

    public long getTotalAcked() {
        return totalAcked.get();
    }

    public long getTotalRetried() {
        return ackRetryScheduler.getTotalRetried();
    }

    public long getTotalSyncedOut() {
        return totalSyncedOut.get();
    }

    public long getTotalSyncedIn() {
        return totalSyncedIn.get();
    }

    public int getPendingAckCount() {
        return ackRetryScheduler.getPendingCount();
    }

    private void log(String msg) {
        if (eventLogger != null) {
            eventLogger.accept(msg);
        }
    }
}
