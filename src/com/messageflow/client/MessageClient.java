package com.messageflow.client;

import com.messageflow.model.MessagePacket;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.Socket;
import java.util.function.Consumer;

/**
 * Client SDK đơn giản kết nối tới Broker qua TCP + ObjectOutputStream / ObjectInputStream.
 */
public class MessageClient {
    private final String clientId;
    private final String host;
    private final int port;

    private Socket socket;
    private ObjectOutputStream out;
    private ObjectInputStream in;
    private final Object writeLock = new Object();

    private volatile boolean connected = false;
    private volatile boolean autoAck = true;
    private Consumer<MessagePacket> onMessage;
    private Consumer<String> onStatus;

    public MessageClient(String clientId, String host, int port) {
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

    public void setOnMessage(Consumer<MessagePacket> onMessage) {
        this.onMessage = onMessage;
    }

    public void setOnStatus(Consumer<String> onStatus) {
        this.onStatus = onStatus;
    }

    public void connect() throws IOException {
        socket = new Socket(host, port);
        out = new ObjectOutputStream(socket.getOutputStream());
        out.flush();
        in = new ObjectInputStream(socket.getInputStream());
        connected = true;

        send(new MessagePacket(MessagePacket.Command.CONNECT, MessagePacket.Mode.TOPIC, "", clientId, ""));
        notifyStatus("Đã kết nối tới " + host + ":" + port + " (" + clientId + ")");

        Thread reader = new Thread(this::readLoop, "client-reader-" + clientId);
        reader.setDaemon(true);
        reader.start();
    }

    public void disconnect() {
        connected = false;
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
        notifyStatus("Đã ngắt kết nối.");
    }

    public boolean isConnected() {
        return connected && socket != null && !socket.isClosed();
    }

    public MessagePacket publish(MessagePacket.Mode mode, String key, String payload) throws IOException {
        MessagePacket packet = new MessagePacket(MessagePacket.Command.PUBLISH, mode, key, clientId, payload);
        send(packet);
        return packet;
    }

    public void subscribe(MessagePacket.Mode mode, String key) throws IOException {
        send(new MessagePacket(MessagePacket.Command.SUBSCRIBE, mode, key, clientId, ""));
        notifyStatus("Đã đăng ký [" + mode + "] " + key);
    }

    public void ack(String messageId) throws IOException {
        MessagePacket ack = new MessagePacket(MessagePacket.Command.ACK, MessagePacket.Mode.TOPIC, "", clientId, "");
        ack.setMessageId(messageId);
        send(ack);
    }

    private void send(MessagePacket packet) throws IOException {
        if (!isConnected()) {
            throw new IOException("Chưa kết nối tới Broker");
        }
        synchronized (writeLock) {
            out.writeObject(packet);
            out.flush();
            out.reset();
        }
    }

    private void readLoop() {
        try {
            while (connected && !socket.isClosed()) {
                MessagePacket packet = (MessagePacket) in.readObject();
                if (packet.getCommand() == MessagePacket.Command.DELIVER) {
                    if (onMessage != null) {
                        onMessage.accept(packet);
                    }
                    if (autoAck) {
                        ack(packet.getMessageId());
                    }
                }
            }
        } catch (Exception e) {
            if (connected) {
                connected = false;
                notifyStatus("Mất kết nối với Broker: " + e.getMessage());
            }
        }
    }

    private void notifyStatus(String status) {
        if (onStatus != null) {
            onStatus.accept(status);
        }
    }
}
