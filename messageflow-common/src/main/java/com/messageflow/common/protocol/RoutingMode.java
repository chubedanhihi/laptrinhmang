package com.messageflow.common.protocol;

/**
 * Chế độ định tuyến thông điệp trong MessageFlow.
 */
public enum RoutingMode {
    /**
     * Work Queue (Point-to-Point): Mỗi tin nhắn chỉ giao cho 1 Consumer (Round-Robin).
     */
    QUEUE((byte) 0x01),

    /**
     * Pub/Sub (Topic Routing): Phát tán bản sao tin nhắn tới tất cả Consumer khớp Topic (hỗ trợ wildcard * và #).
     */
    TOPIC((byte) 0x02);

    private final byte code;

    RoutingMode(byte code) {
        this.code = code;
    }

    public byte getCode() {
        return code;
    }

    public static RoutingMode fromCode(byte code) {
        for (RoutingMode mode : values()) {
            if (mode.code == code) {
                return mode;
            }
        }
        throw new IllegalArgumentException("Unknown RoutingMode code: " + code);
    }
}
