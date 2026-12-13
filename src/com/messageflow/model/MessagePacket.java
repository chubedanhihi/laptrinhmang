package com.messageflow.model;

import java.io.Serializable;
import java.util.UUID;

/**
 * Gói tin giao tiếp giữa Client và Broker qua ObjectOutputStream / ObjectInputStream.
 */
public class MessagePacket implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Command {
        CONNECT,
        PUBLISH,
        SUBSCRIBE,
        DELIVER,
        ACK
    }

    public enum Mode {
        TOPIC, // Pub/Sub: gửi bản sao cho tất cả Consumer cùng Topic
        QUEUE  // Work Queue: chia tải Round-Robin cho 1 Consumer
    }

    private Command command;
    private Mode mode;
    private String key;
    private String sender;
    private String messageId;
    private String payload;
    private long timestamp;

    public MessagePacket(Command command, Mode mode, String key, String sender, String payload) {
        this.command = command;
        this.mode = mode != null ? mode : Mode.TOPIC;
        this.key = key != null ? key.trim() : "";
        this.sender = sender != null ? sender : "";
        this.payload = payload != null ? payload : "";
        this.messageId = UUID.randomUUID().toString().substring(0, 8);
        this.timestamp = System.currentTimeMillis();
    }

    public MessagePacket copyAsDeliver() {
        MessagePacket copy = new MessagePacket(Command.DELIVER, mode, key, sender, payload);
        copy.messageId = this.messageId;
        copy.timestamp = this.timestamp;
        return copy;
    }

    public Command getCommand() {
        return command;
    }

    public Mode getMode() {
        return mode;
    }

    public String getKey() {
        return key;
    }

    public String getSender() {
        return sender;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId;
    }

    public String getPayload() {
        return payload;
    }

    public long getTimestamp() {
        return timestamp;
    }
}
