package com.messageflow.common.protocol;

/**
 * Các loại lệnh trong giao thức tự định nghĩa của MessageFlow.
 */
public enum CommandType {
    CONNECT((byte) 0x01),
    CONNECT_ACK((byte) 0x02),
    PUBLISH((byte) 0x03),
    SUBSCRIBE((byte) 0x04),
    UNSUBSCRIBE((byte) 0x05),
    DELIVER((byte) 0x06),
    ACK((byte) 0x07),
    BROKER_SYNC((byte) 0x08),
    PING((byte) 0x09),
    PONG((byte) 0x0A),
    ERROR((byte) 0xFF);

    private final byte code;

    CommandType(byte code) {
        this.code = code;
    }

    public byte getCode() {
        return code;
    }

    public static CommandType fromCode(byte code) {
        for (CommandType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown CommandType code: " + code);
    }
}
