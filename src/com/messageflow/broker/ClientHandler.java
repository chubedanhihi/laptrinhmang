package com.messageflow.broker;

import com.messageflow.model.MessagePacket;

import java.io.EOFException;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.Socket;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Worker Thread xử lý 1 kết nối TCP của Client (Producer hoặc Consumer).
 */
public class ClientHandler implements Runnable {
    private final Socket socket;
    private final MessageRouter router;
    private final Consumer<ClientHandler> onDisconnect;
    private final Consumer<String> logger;

    private ObjectOutputStream out;
    private ObjectInputStream in;
    private final Object writeLock = new Object();

    private String clientId = "client-" + UUID.randomUUID().toString().substring(0, 4);
    private volatile boolean connected = true;

    public ClientHandler(Socket socket, MessageRouter router,
                         Consumer<ClientHandler> onDisconnect, Consumer<String> logger) {
        this.socket = socket;
        this.router = router;
        this.onDisconnect = onDisconnect;
        this.logger = logger;
    }

    @Override
    public void run() {
        try {
            // Tạo ObjectOutputStream trước ObjectInputStream để tránh deadlock
            out = new ObjectOutputStream(socket.getOutputStream());
            out.flush();
            in = new ObjectInputStream(socket.getInputStream());

            while (connected && !socket.isClosed()) {
                MessagePacket packet = (MessagePacket) in.readObject();
                handlePacket(packet);
            }
        } catch (EOFException ignored) {
            // Client ngắt kết nối bình thường
        } catch (Exception e) {
            if (connected) {
                log("Mất kết nối với " + clientId + ": " + e.getMessage());
            }
        } finally {
            close();
        }
    }

    private void handlePacket(MessagePacket packet) {
        switch (packet.getCommand()) {
            case CONNECT:
                if (packet.getSender() != null && !packet.getSender().isEmpty()) {
                    this.clientId = packet.getSender();
                }
                log("Client kết nối: " + clientId);
                break;
            case SUBSCRIBE:
                router.subscribe(packet.getMode(), packet.getKey(), this);
                break;
            case PUBLISH:
                router.publish(packet);
                break;
            case ACK:
                router.handleAck(packet.getMessageId(), clientId);
                break;
            default:
                break;
        }
    }

    public void send(MessagePacket packet) {
        if (!isConnected() || out == null) {
            return;
        }
        synchronized (writeLock) {
            try {
                out.writeObject(packet);
                out.flush();
                out.reset();
            } catch (IOException e) {
                close();
            }
        }
    }

    public String getClientId() {
        return clientId;
    }

    public boolean isConnected() {
        return connected && !socket.isClosed();
    }

    public void close() {
        if (!connected) {
            return;
        }
        connected = false;
        router.removeClient(this);
        onDisconnect.accept(this);
        try {
            socket.close();
        } catch (IOException ignored) {
        }
        log("Client ngắt kết nối: " + clientId);
    }

    private void log(String msg) {
        if (logger != null) {
            logger.accept(msg);
        }
    }
}
