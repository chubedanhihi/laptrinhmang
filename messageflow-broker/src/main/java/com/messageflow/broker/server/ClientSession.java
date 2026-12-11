package com.messageflow.broker.server;

import com.messageflow.common.protocol.MessagePacket;

/**
 * Giao diện trừu tượng đại diện cho một kết nối Client đang hoạt động trên Broker.
 */
public interface ClientSession {
    String getClientId();
    String getRemoteAddress();
    boolean isConnected();
    void sendPacket(MessagePacket packet);
    void close();
}
