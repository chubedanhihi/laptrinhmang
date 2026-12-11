package com.messageflow.broker.engine;

import com.messageflow.broker.server.ClientSession;
import com.messageflow.common.model.Topic;
import com.messageflow.common.protocol.RoutingMode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Quản lý đăng ký (Subscribe) cho cả 2 chế độ:
 * - TOPIC (Pub/Sub): hỗ trợ wildcard * và #
 * - QUEUE (Work Queue): chọn Consumer theo thuật toán Round-Robin
 */
public class TopicRegistry {
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<ClientSession>> topicSubscribers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<ClientSession>> queueConsumers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger> queueRoundRobin = new ConcurrentHashMap<>();

    public void subscribe(RoutingMode mode, String routingKey, ClientSession session) {
        if (routingKey == null || routingKey.isEmpty() || session == null) {
            return;
        }
        if (mode == RoutingMode.QUEUE) {
            CopyOnWriteArrayList<ClientSession> list = queueConsumers.computeIfAbsent(
                    routingKey, k -> new CopyOnWriteArrayList<>());
            list.addIfAbsent(session);
            queueRoundRobin.putIfAbsent(routingKey, new AtomicInteger(0));
        } else {
            CopyOnWriteArrayList<ClientSession> list = topicSubscribers.computeIfAbsent(
                    routingKey, k -> new CopyOnWriteArrayList<>());
            list.addIfAbsent(session);
        }
    }

    public void unsubscribe(RoutingMode mode, String routingKey, ClientSession session) {
        if (routingKey == null || session == null) {
            return;
        }
        Map<String, CopyOnWriteArrayList<ClientSession>> map =
                (mode == RoutingMode.QUEUE) ? queueConsumers : topicSubscribers;
        CopyOnWriteArrayList<ClientSession> list = map.get(routingKey);
        if (list != null) {
            list.remove(session);
        }
    }

    public void removeClient(ClientSession session) {
        if (session == null) {
            return;
        }
        for (CopyOnWriteArrayList<ClientSession> list : topicSubscribers.values()) {
            list.remove(session);
        }
        for (CopyOnWriteArrayList<ClientSession> list : queueConsumers.values()) {
            list.remove(session);
        }
    }

    public List<ClientSession> getMatchingTopicSubscribers(String routingKey) {
        List<ClientSession> matched = new ArrayList<>();
        for (Map.Entry<String, CopyOnWriteArrayList<ClientSession>> entry : topicSubscribers.entrySet()) {
            if (Topic.matches(entry.getKey(), routingKey)) {
                for (ClientSession session : entry.getValue()) {
                    if (session.isConnected() && !matched.contains(session)) {
                        matched.add(session);
                    }
                }
            }
        }
        return matched;
    }

    /**
     * Chọn Consumer tiếp theo cho hàng đợi theo thuật toán Round-Robin.
     */
    public ClientSession nextQueueConsumer(String queueName, ClientSession excludeSession) {
        CopyOnWriteArrayList<ClientSession> list = queueConsumers.get(queueName);
        if (list == null || list.isEmpty()) {
            return null;
        }
        List<ClientSession> active = new ArrayList<>();
        for (ClientSession s : list) {
            if (s.isConnected() && (excludeSession == null || !s.getClientId().equals(excludeSession.getClientId()))) {
                active.add(s);
            }
        }
        if (active.isEmpty()) {
            return null;
        }
        AtomicInteger counter = queueRoundRobin.computeIfAbsent(queueName, k -> new AtomicInteger(0));
        int idx = Math.floorMod(counter.getAndIncrement(), active.size());
        return active.get(idx);
    }

    public Map<String, Integer> getTopicSubscriberCounts() {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (Map.Entry<String, CopyOnWriteArrayList<ClientSession>> entry : topicSubscribers.entrySet()) {
            int active = 0;
            for (ClientSession s : entry.getValue()) {
                if (s.isConnected()) {
                    active++;
                }
            }
            if (active > 0) {
                counts.put(entry.getKey(), active);
            }
        }
        for (Map.Entry<String, CopyOnWriteArrayList<ClientSession>> entry : queueConsumers.entrySet()) {
            int active = 0;
            for (ClientSession s : entry.getValue()) {
                if (s.isConnected()) {
                    active++;
                }
            }
            if (active > 0) {
                counts.put("[Q] " + entry.getKey(), active);
            }
        }
        return counts;
    }
}
