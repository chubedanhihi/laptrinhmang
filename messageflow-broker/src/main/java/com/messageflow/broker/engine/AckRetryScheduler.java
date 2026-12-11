package com.messageflow.broker.engine;

import com.messageflow.broker.server.ClientSession;
import com.messageflow.common.protocol.MessagePacket;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Cơ chế chống mất tin (ACK & Retry):
 * Theo dõi các gói tin đã đẩy cho Consumer nhưng chưa nhận được ACK.
 * Nếu quá thời gian ackTimeoutMs, tự động kích hoạt callback gửi lại cho Consumer khác.
 */
public class AckRetryScheduler {
    public interface RetryHandler {
        void onRetry(PendingDelivery delivery);
    }

    public static class PendingDelivery {
        private final String deliveryKey;
        private final MessagePacket packet;
        private ClientSession consumer;
        private long sentAtMillis;
        private int retryCount;

        public PendingDelivery(String deliveryKey, MessagePacket packet, ClientSession consumer) {
            this.deliveryKey = deliveryKey;
            this.packet = packet;
            this.consumer = consumer;
            this.sentAtMillis = System.currentTimeMillis();
            this.retryCount = 0;
        }

        public String getDeliveryKey() {
            return deliveryKey;
        }

        public MessagePacket getPacket() {
            return packet;
        }

        public ClientSession getConsumer() {
            return consumer;
        }

        public void setConsumer(ClientSession consumer) {
            this.consumer = consumer;
        }

        public long getSentAtMillis() {
            return sentAtMillis;
        }

        public void refreshSentTime() {
            this.sentAtMillis = System.currentTimeMillis();
        }

        public int getRetryCount() {
            return retryCount;
        }

        public void incrementRetry() {
            this.retryCount++;
        }
    }

    private final ConcurrentHashMap<String, PendingDelivery> unackedMap = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final long ackTimeoutMillis;
    private final int maxRetries;
    private final RetryHandler retryHandler;
    private final AtomicLong totalRetried = new AtomicLong(0);

    public AckRetryScheduler(long ackTimeoutMillis, int maxRetries, RetryHandler retryHandler) {
        this.ackTimeoutMillis = ackTimeoutMillis;
        this.maxRetries = maxRetries;
        this.retryHandler = retryHandler;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::scanTimeouts, 1, 1, TimeUnit.SECONDS);
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    public void track(MessagePacket packet, ClientSession consumer) {
        String key = buildKey(packet.getMessageId(), consumer.getClientId());
        unackedMap.put(key, new PendingDelivery(key, packet, consumer));
    }

    public boolean acknowledge(String messageId, String consumerId) {
        String key = buildKey(messageId, consumerId);
        return unackedMap.remove(key) != null;
    }

    public void remove(String deliveryKey) {
        unackedMap.remove(deliveryKey);
    }

    public int getPendingCount() {
        return unackedMap.size();
    }

    public long getTotalRetried() {
        return totalRetried.get();
    }

    private void scanTimeouts() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, PendingDelivery> entry : unackedMap.entrySet()) {
            PendingDelivery delivery = entry.getValue();
            if (now - delivery.getSentAtMillis() >= ackTimeoutMillis) {
                if (delivery.getRetryCount() >= maxRetries) {
                    unackedMap.remove(entry.getKey());
                    System.err.println("[ACK-RETRY] Dropped after max retries: " + delivery.getPacket().getMessageId());
                    continue;
                }
                delivery.incrementRetry();
                delivery.refreshSentTime();
                totalRetried.incrementAndGet();
                unackedMap.remove(entry.getKey());
                retryHandler.onRetry(delivery);
            }
        }
    }

    public static String buildKey(String messageId, String consumerId) {
        return messageId + "::" + consumerId;
    }
}
