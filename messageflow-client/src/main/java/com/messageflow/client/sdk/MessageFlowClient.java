package com.messageflow.client.sdk;

import com.messageflow.common.model.LamportClock;
import com.messageflow.common.protocol.CommandType;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.PacketCodec;
import com.messageflow.common.protocol.RoutingMode;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * SDK chính thức cho Producer và Consumer kết nối vào MessageFlow Broker qua TCP.
 * Hỗ trợ:
 * - Gửi tin (Publish) theo TOPIC hoặc QUEUE
 * - Đăng ký nhận tin (Subscribe) bất đồng bộ (Push callback)
 * - Tự động gửi ACK hoặc cho phép ACK thủ công
 * - Tự động kết nối lại (Auto-reconnect) và khôi phục các Subscribe khi rớt mạng
 */
public class MessageFlowClient {
    public interface MessageListener {
        void onMessage(MessagePacket packet);
    }

    private final String clientId;
    private final String host;
    private final int port;
    private final LamportClock lamportClock = new LamportClock();
    private final Map<String, SubscriptionEntry> subscriptions = new ConcurrentHashMap<>();

    private Socket socket;
    private DataInputStream in;
    private DataOutputStream out;
    private final Object writeLock = new Object();

    private Thread readerThread;
    private volatile boolean running = false;
    private volatile boolean connected = false;
    private volatile boolean autoAck = true;
    private volatile boolean autoReconnect = true;
    private volatile Consumer<String> statusListener;

    private static class SubscriptionEntry {
        final RoutingMode mode;
        final String key;
        final MessageListener listener;

        SubscriptionEntry(RoutingMode mode, String key, MessageListener listener) {
            this.mode = mode;
            this.key = key;
            this.listener = listener;
        }
    }

    public MessageFlowClient(String clientId, String host, int port) {
        this.clientId = clientId;
        this.host = host;
        this.port = port;
    }

    public void setAutoAck(boolean autoAck) {
        this.autoAck = autoAck;
    }

    public boolean isAutoAck() {
        return autoAck;
    }

    public void setAutoReconnect(boolean autoReconnect) {
        this.autoReconnect = autoReconnect;
    }

    public void setStatusListener(Consumer<String> statusListener) {
        this.statusListener = statusListener;
    }

    public void connect() throws IOException {
        running = true;
        openSocketAndHandshake();
        readerThread = new Thread(this::readLoop, "mf-client-reader-" + clientId);
        readerThread.setDaemon(true);
        readerThread.start();
    }

    private void openSocketAndHandshake() throws IOException {
        socket = new Socket();
        socket.connect(new InetSocketAddress(host, port), 3000);
        in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

        MessagePacket connectPkt = new MessagePacket(
                CommandType.CONNECT, RoutingMode.TOPIC, "", clientId, "HELLO");
        connectPkt.setLamportClock(lamportClock.tick());
        sendPacket(connectPkt);

        MessagePacket resp = PacketCodec.readPacket(in);
        if (resp.getCommand() != CommandType.CONNECT_ACK) {
            throw new IOException("Expected CONNECT_ACK, got: " + resp.getCommand());
        }
        connected = true;
        notifyStatus("Connected to " + host + ":" + port + " as " + clientId);

        for (SubscriptionEntry sub : subscriptions.values()) {
            sendSubscribePacket(sub.mode, sub.key);
        }
    }

    public void disconnect() {
        running = false;
        autoReconnect = false;
        connected = false;
        closeSocket();
        notifyStatus("Disconnected.");
    }

    public boolean isConnected() {
        return connected && socket != null && !socket.isClosed();
    }

    public MessagePacket publish(RoutingMode mode, String routingKey, String payload) throws IOException {
        if (!isConnected()) {
            throw new IOException("Client is not connected to Broker.");
        }
        MessagePacket packet = new MessagePacket(CommandType.PUBLISH, mode, routingKey, clientId, payload);
        packet.setLamportClock(lamportClock.tick());
        sendPacket(packet);
        return packet;
    }

    public void subscribe(RoutingMode mode, String routingKey, MessageListener listener) throws IOException {
        String subKey = mode.name() + ":" + routingKey;
        subscriptions.put(subKey, new SubscriptionEntry(mode, routingKey, listener));
        if (isConnected()) {
            sendSubscribePacket(mode, routingKey);
        }
    }

    public void unsubscribe(RoutingMode mode, String routingKey) throws IOException {
        String subKey = mode.name() + ":" + routingKey;
        subscriptions.remove(subKey);
        if (isConnected()) {
            MessagePacket unsub = new MessagePacket(CommandType.UNSUBSCRIBE, mode, routingKey, clientId, "");
            unsub.setLamportClock(lamportClock.tick());
            sendPacket(unsub);
        }
    }

    public void ack(String messageId) throws IOException {
        if (!isConnected()) {
            return;
        }
        MessagePacket ackPkt = new MessagePacket(CommandType.ACK, RoutingMode.TOPIC, "", clientId, "");
        ackPkt.setMessageId(messageId);
        ackPkt.setLamportClock(lamportClock.tick());
        sendPacket(ackPkt);
    }

    private void sendSubscribePacket(RoutingMode mode, String routingKey) throws IOException {
        MessagePacket subPkt = new MessagePacket(CommandType.SUBSCRIBE, mode, routingKey, clientId, "");
        subPkt.setLamportClock(lamportClock.tick());
        sendPacket(subPkt);
    }

    private void sendPacket(MessagePacket packet) throws IOException {
        synchronized (writeLock) {
            if (out == null) {
                throw new IOException("Output stream is closed");
            }
            PacketCodec.writePacket(out, packet);
        }
    }

    private void readLoop() {
        while (running) {
            try {
                if (!connected) {
                    if (!autoReconnect) {
                        break;
                    }
                    try {
                        Thread.sleep(2000);
                        notifyStatus("Reconnecting to " + host + ":" + port + "...");
                        openSocketAndHandshake();
                    } catch (Exception e) {
                        continue;
                    }
                }

                MessagePacket packet = PacketCodec.readPacket(in);
                lamportClock.update(packet.getLamportClock());

                if (packet.getCommand() == CommandType.DELIVER) {
                    dispatchToListeners(packet);
                    if (autoAck) {
                        ack(packet.getMessageId());
                    }
                }
            } catch (IOException e) {
                connected = false;
                closeSocket();
                if (running) {
                    notifyStatus("Connection lost: " + e.getMessage());
                }
            }
        }
    }

    private void dispatchToListeners(MessagePacket packet) {
        for (SubscriptionEntry entry : subscriptions.values()) {
            if (entry.mode == packet.getRoutingMode()) {
                if (entry.mode == RoutingMode.QUEUE && entry.key.equals(packet.getRoutingKey())) {
                    entry.listener.onMessage(packet);
                } else if (entry.mode == RoutingMode.TOPIC
                        && com.messageflow.common.model.Topic.matches(entry.key, packet.getRoutingKey())) {
                    entry.listener.onMessage(packet);
                }
            }
        }
    }

    private void closeSocket() {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    private void notifyStatus(String status) {
        if (statusListener != null) {
            statusListener.accept(status);
        }
    }

    public String getClientId() {
        return clientId;
    }

    public long getLamportClock() {
        return lamportClock.current();
    }
}
