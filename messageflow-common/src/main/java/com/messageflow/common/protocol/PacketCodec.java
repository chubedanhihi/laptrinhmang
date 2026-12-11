package com.messageflow.common.protocol;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

/**
 * Bộ mã hóa / giải mã nhị phân cho giao thức MessageFlow.
 * Khung gói tin: [MAGIC:2B][VERSION:1B][CMD:1B][MODE:1B][CLOCK:8B][TS:8B][MSG_ID][KEY][SENDER][LEN:4B][PAYLOAD]
 */
public final class PacketCodec {
    public static final short MAGIC = 0x4D46; // 'M''F'
    public static final byte PROTOCOL_VERSION = 0x01;
    public static final int MAX_PAYLOAD_SIZE = 16 * 1024 * 1024; // 16 MB

    private PacketCodec() {
    }

    public static void writePacket(DataOutputStream out, MessagePacket packet) throws IOException {
        if (packet == null || packet.getCommand() == null) {
            throw new IllegalArgumentException("Packet and command must not be null");
        }
        byte[] payload = packet.getPayload() != null ? packet.getPayload() : new byte[0];
        if (payload.length > MAX_PAYLOAD_SIZE) {
            throw new IOException("Payload too large: " + payload.length);
        }

        out.writeShort(MAGIC);
        out.writeByte(PROTOCOL_VERSION);
        out.writeByte(packet.getCommand().getCode());
        out.writeByte(packet.getRoutingMode() != null ? packet.getRoutingMode().getCode() : RoutingMode.TOPIC.getCode());
        out.writeLong(packet.getLamportClock());
        out.writeLong(packet.getTimestamp());
        out.writeUTF(packet.getMessageId() != null ? packet.getMessageId() : "");
        out.writeUTF(packet.getRoutingKey() != null ? packet.getRoutingKey() : "");
        out.writeUTF(packet.getSenderId() != null ? packet.getSenderId() : "");
        out.writeInt(payload.length);
        if (payload.length > 0) {
            out.write(payload);
        }
        out.flush();
    }

    public static MessagePacket readPacket(DataInputStream in) throws IOException {
        short magic = in.readShort();
        if (magic != MAGIC) {
            throw new IOException(String.format("Invalid protocol magic: 0x%04X", magic));
        }

        byte version = in.readByte();
        if (version != PROTOCOL_VERSION) {
            throw new IOException("Unsupported protocol version: " + version);
        }

        CommandType command = CommandType.fromCode(in.readByte());
        RoutingMode mode = RoutingMode.fromCode(in.readByte());
        long lamportClock = in.readLong();
        long timestamp = in.readLong();
        String messageId = in.readUTF();
        String routingKey = in.readUTF();
        String senderId = in.readUTF();
        int payloadLen = in.readInt();

        if (payloadLen < 0 || payloadLen > MAX_PAYLOAD_SIZE) {
            throw new IOException("Invalid payload length: " + payloadLen);
        }

        byte[] payload = new byte[payloadLen];
        if (payloadLen > 0) {
            in.readFully(payload);
        }

        MessagePacket packet = new MessagePacket();
        packet.setCommand(command);
        packet.setRoutingMode(mode);
        packet.setLamportClock(lamportClock);
        packet.setTimestamp(timestamp);
        packet.setMessageId(messageId);
        packet.setRoutingKey(routingKey);
        packet.setSenderId(senderId);
        packet.setPayload(payload);
        return packet;
    }
}
