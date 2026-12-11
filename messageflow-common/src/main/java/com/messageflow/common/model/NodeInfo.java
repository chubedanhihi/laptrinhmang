package com.messageflow.common.model;

import java.io.Serializable;

/**
 * Thông tin một Node Broker trong cụm phân tán (Cluster).
 * Dùng cho cơ chế khám phá qua UDP Multicast (Heartbeat mỗi 3 giây) và đồng bộ TCP.
 */
public class NodeInfo implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Status {
        ALIVE, SUSPECT, DEAD
    }

    private String nodeId;
    private String host;
    private int tcpPort;
    private Status status;
    private long lastHeartbeatMillis;
    private int activeClients;
    private long totalMessagesRouted;
    private long lamportClock;

    public NodeInfo() {
        this.status = Status.ALIVE;
        this.lastHeartbeatMillis = System.currentTimeMillis();
    }

    public NodeInfo(String nodeId, String host, int tcpPort) {
        this();
        this.nodeId = nodeId;
        this.host = host;
        this.tcpPort = tcpPort;
    }

    public String toHeartbeatPayload() {
        return String.join("|",
                "MF_HB",
                safe(nodeId),
                safe(host),
                String.valueOf(tcpPort),
                String.valueOf(activeClients),
                String.valueOf(totalMessagesRouted),
                String.valueOf(lamportClock));
    }

    public static NodeInfo fromHeartbeatPayload(String payload, String sourceAddress) {
        if (payload == null) {
            return null;
        }
        String[] parts = payload.trim().split("\\|");
        if (parts.length < 7 || !"MF_HB".equals(parts[0])) {
            return null;
        }
        try {
            NodeInfo info = new NodeInfo();
            info.setNodeId(parts[1]);
            String host = parts[2].isEmpty() ? sourceAddress : parts[2];
            info.setHost(host);
            info.setTcpPort(Integer.parseInt(parts[3]));
            info.setActiveClients(Integer.parseInt(parts[4]));
            info.setTotalMessagesRouted(Long.parseLong(parts[5]));
            info.setLamportClock(Long.parseLong(parts[6]));
            info.setStatus(Status.ALIVE);
            info.setLastHeartbeatMillis(System.currentTimeMillis());
            return info;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String safe(String s) {
        return s == null ? "" : s.replace("|", "_");
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getTcpPort() {
        return tcpPort;
    }

    public void setTcpPort(int tcpPort) {
        this.tcpPort = tcpPort;
    }

    public Status getStatus() {
        return status;
    }

    public void setStatus(Status status) {
        this.status = status;
    }

    public long getLastHeartbeatMillis() {
        return lastHeartbeatMillis;
    }

    public void setLastHeartbeatMillis(long lastHeartbeatMillis) {
        this.lastHeartbeatMillis = lastHeartbeatMillis;
    }

    public int getActiveClients() {
        return activeClients;
    }

    public void setActiveClients(int activeClients) {
        this.activeClients = activeClients;
    }

    public long getTotalMessagesRouted() {
        return totalMessagesRouted;
    }

    public void setTotalMessagesRouted(long totalMessagesRouted) {
        this.totalMessagesRouted = totalMessagesRouted;
    }

    public long getLamportClock() {
        return lamportClock;
    }

    public void setLamportClock(long lamportClock) {
        this.lamportClock = lamportClock;
    }

    public String getAddressKey() {
        return host + ":" + tcpPort;
    }

    @Override
    public String toString() {
        return String.format("%s (%s:%d) [%s] clients=%d routed=%d clock=%d",
                nodeId, host, tcpPort, status, activeClients, totalMessagesRouted, lamportClock);
    }
}
