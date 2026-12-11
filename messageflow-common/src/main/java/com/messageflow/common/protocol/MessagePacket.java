package com.messageflow.common.protocol;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Gói tin chuẩn của giao thức MessageFlow.
 * Hỗ trợ cả truyền nhị phân qua PacketCodec (DataInputStream/DataOutputStream) và Serializable.
 */
public class MessagePacket implements Serializable {
    private static final long serialVersionUID = 1L;

    private CommandType command;
    private String messageId;
    private long lamportClock;
    private RoutingMode routingMode;
    private String routingKey;
    private String senderId;
    private long timestamp;
    private byte[] payload;

    public MessagePacket() {
        this.messageId = UUID.randomUUID().toString();
        this.timestamp = System.currentTimeMillis();
        this.routingMode = RoutingMode.TOPIC;
        this.routingKey = "";
        this.senderId = "";
        this.payload = new byte[0];
    }

    public MessagePacket(CommandType command, RoutingMode routingMode, String routingKey, String senderId, String payloadText) {
        this();
        this.command = command;
        this.routingMode = routingMode != null ? routingMode : RoutingMode.TOPIC;
        this.routingKey = routingKey != null ? routingKey : "";
        this.senderId = senderId != null ? senderId : "";
        this.payload = payloadText != null ? payloadText.getBytes(StandardCharsets.UTF_8) : new byte[0];
    }

    public MessagePacket copyWithCommand(CommandType newCommand) {
        MessagePacket copy = new MessagePacket();
        copy.command = newCommand;
        copy.messageId = this.messageId;
        copy.lamportClock = this.lamportClock;
        copy.routingMode = this.routingMode;
        copy.routingKey = this.routingKey;
        copy.senderId = this.senderId;
        copy.timestamp = this.timestamp;
        copy.payload = this.payload != null ? this.payload.clone() : new byte[0];
        return copy;
    }

    public CommandType getCommand() {
        return command;
    }

    public void setCommand(CommandType command) {
        this.command = command;
    }

    public String getMessageId() {
        return messageId;
    }

    public void setMessageId(String messageId) {
        this.messageId = messageId != null ? messageId : "";
    }

    public long getLamportClock() {
        return lamportClock;
    }

    public void setLamportClock(long lamportClock) {
        this.lamportClock = lamportClock;
    }

    public RoutingMode getRoutingMode() {
        return routingMode;
    }

    public void setRoutingMode(RoutingMode routingMode) {
        this.routingMode = routingMode != null ? routingMode : RoutingMode.TOPIC;
    }

    public String getRoutingKey() {
        return routingKey;
    }

    public void setRoutingKey(String routingKey) {
        this.routingKey = routingKey != null ? routingKey : "";
    }

    public String getSenderId() {
        return senderId;
    }

    public void setSenderId(String senderId) {
        this.senderId = senderId != null ? senderId : "";
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public byte[] getPayload() {
        return payload;
    }

    public void setPayload(byte[] payload) {
        this.payload = payload != null ? payload : new byte[0];
    }

    public void setPayloadText(String text) {
        this.payload = text != null ? text.getBytes(StandardCharsets.UTF_8) : new byte[0];
    }

    public String getPayloadAsString() {
        if (payload == null || payload.length == 0) {
            return "";
        }
        return new String(payload, StandardCharsets.UTF_8);
    }

    @Override
    public String toString() {
        return String.format("MessagePacket[cmd=%s, id=%s, clock=%d, mode=%s, key=%s, sender=%s, bytes=%d]",
                command, messageId, lamportClock, routingMode, routingKey, senderId,
                payload != null ? payload.length : 0);
    }
}
