package com.messageflow.common.model;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Đồng hồ logic Lamport đảm bảo thứ tự nhân quả (causal ordering) của thông điệp
 * trong hệ thống phân tán nhiều Producer và nhiều Broker.
 */
public class LamportClock {
    private final AtomicLong clock = new AtomicLong(0);

    public long tick() {
        return clock.incrementAndGet();
    }

    public long update(long remoteClock) {
        while (true) {
            long current = clock.get();
            long next = Math.max(current, remoteClock) + 1;
            if (clock.compareAndSet(current, next)) {
                return next;
            }
        }
    }

    public long current() {
        return clock.get();
    }
}
