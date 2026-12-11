package com.messageflow.broker.server;

import com.messageflow.broker.engine.MessageRouter;
import com.messageflow.broker.engine.TopicRegistry;
import com.messageflow.common.protocol.CommandType;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.PacketCodec;
import com.messageflow.common.protocol.RoutingMode;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Worker Thread xử lý từng kết nối TCP từ Producer, Consumer hoặc Broker khác.
 */
public class ClientHandler implements ClientSession, Runnable {
    private final Socket socket;
    private final TopicRegistry registry;
    private final MessageRouter router;
    private final Consumer<ClientHandler> onDisconnect;
    private final Consumer<String> logger;

    private DataInputStream in;
    private DataOutputStream out;
    private final Object writeLock = new Object();

    private volatile String clientId;
    private volatile boolean connected = true;

    public ClientHandler(Socket socket,
                         TopicRegistry registry,
                         MessageRouter router,
                         Consumer<ClientHandler> onDisconnect,
                         Consumer<String> logger) {
        this.socket = socket;
        this.registry = registry;
        this.router = router;
        this.onDisconnect = onDisconnect;
        this.logger = logger;
        this.clientId = "client-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Override
    public void run() {
        try {
            in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));

            while (connected && !socket.isClosed()) {
                MessagePacket packet = PacketCodec.readPacket(in);
                handlePacket(packet);
            }
        } catch (EOFException ignored) {
            // Client closed connection cleanly
        } catch (IOException e) {
            if (connected) {
                log("Connection lost with " + clientId + ": " + e.getMessage());
            }
        } finally {
            close();
        }
    }

    private void handlePacket(MessagePacket packet) {
        CommandType cmd = packet.getCommand();
        switch (cmd) {
            case CONNECT:
                if (packet.getSenderId() != null && !packet.getSenderId().isEmpty()) {
                    this.clientId = packet.getSenderId();
                }
                log("Client connected: " + clientId + " (" + getRemoteAddress() + ")");
                MessagePacket ack = new MessagePacket(
                        CommandType.CONNECT_ACK, RoutingMode.TOPIC, "", "broker", "CONNECTED:" + clientId);
                sendPacket(ack);
                break;

            case PUBLISH:
                router.routeIncoming(packet, false);
                break;

            case BROKER_SYNC:
                router.routeIncoming(packet, true);
                break;

            case SUBSCRIBE:
                registry.subscribe(packet.getRoutingMode(), packet.getRoutingKey(), this);
                log(String.format("Client %s subscribed [%s] %s",
                        clientId, packet.getRoutingMode(), packet.getRoutingKey()));
                if (packet.getRoutingMode() == RoutingMode.QUEUE) {
                    router.drainQueue(packet.getRoutingKey());
                }
                break;

            case UNSUBSCRIBE:
                registry.unsubscribe(packet.getRoutingMode(), packet.getRoutingKey(), this);
                log(String.format("Client %s unsubscribed [%s] %s",
                        clientId, packet.getRoutingMode(), packet.getRoutingKey()));
                break;

            case ACK:
                router.handleAck(packet.getMessageId(), clientId);
                break;

            case PING:
                sendPacket(new MessagePacket(CommandType.PONG, RoutingMode.TOPIC, "", "broker", "PONG"));
                break;

            default:
                log("Unsupported command from " + clientId + ": " + cmd);
                break;
        }
    }

    @Override
    public String getClientId() {
        return clientId;
    }

    @Override
    public String getRemoteAddress() {
        return socket.getRemoteSocketAddress() != null ? socket.getRemoteSocketAddress().toString() : "unknown";
    }

    @Override
    public boolean isConnected() {
        return connected && !socket.isClosed();
    }

    @Override
    public void sendPacket(MessagePacket packet) {
        if (!isConnected() || out == null) {
            return;
        }
        synchronized (writeLock) {
            try {
                PacketCodec.writePacket(out, packet);
            } catch (IOException e) {
                log("Failed to send packet to " + clientId + ": " + e.getMessage());
                close();
            }
        }
    }

    @Override
    public void close() {
        if (!connected) {
            return;
        }
        connected = false;
        registry.removeClient(this);
        onDisconnect.accept(this);
        try {
            socket.close();
        } catch (IOException ignored) {
        }
        log("Client disconnected: " + clientId);
    }

    private void log(String msg) {
        if (logger != null) {
            logger.accept(msg);
        }
    }
}
