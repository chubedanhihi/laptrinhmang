package com.messageflow.common.model;

import java.io.Serializable;
import java.util.Collections;
import java.util.Map;

/**
 * Thống kê trạng thái hoạt động của Broker phục vụ Monitoring Dashboard.
 */
public class BrokerStats implements Serializable {
    private static final long serialVersionUID = 1L;

    private String nodeId;
    private int tcpPort;
    private long lamportClock;
    private long totalPublished;
    private long totalDelivered;
    private long totalAcked;
    private long totalRetried;
    private long totalSyncedOut;
    private long totalSyncedIn;
    private int pendingAckCount;
    private int connectedClients;
    private Map<String, Integer> queueDepths = Collections.emptyMap();
    private Map<String, Integer> topicSubscriberCounts = Collections.emptyMap();

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public int getTcpPort() {
        return tcpPort;
    }

    public void setTcpPort(int tcpPort) {
        this.tcpPort = tcpPort;
    }

    public long getLamportClock() {
        return lamportClock;
    }

    public void setLamportClock(long lamportClock) {
        this.lamportClock = lamportClock;
    }

    public long getTotalPublished() {
        return totalPublished;
    }

    public void setTotalPublished(long totalPublished) {
        this.totalPublished = totalPublished;
    }

    public long getTotalDelivered() {
        return totalDelivered;
    }

    public void setTotalDelivered(long totalDelivered) {
        this.totalDelivered = totalDelivered;
    }

    public long getTotalAcked() {
        return totalAcked;
    }

    public void setTotalAcked(long totalAcked) {
        this.totalAcked = totalAcked;
    }

    public long getTotalRetried() {
        return totalRetried;
    }

    public void setTotalRetried(long totalRetried) {
        this.totalRetried = totalRetried;
    }

    public long getTotalSyncedOut() {
        return totalSyncedOut;
    }

    public void setTotalSyncedOut(long totalSyncedOut) {
        this.totalSyncedOut = totalSyncedOut;
    }

    public long getTotalSyncedIn() {
        return totalSyncedIn;
    }

    public void setTotalSyncedIn(long totalSyncedIn) {
        this.totalSyncedIn = totalSyncedIn;
    }

    public int getPendingAckCount() {
        return pendingAckCount;
    }

    public void setPendingAckCount(int pendingAckCount) {
        this.pendingAckCount = pendingAckCount;
    }

    public int getConnectedClients() {
        return connectedClients;
    }

    public void setConnectedClients(int connectedClients) {
        this.connectedClients = connectedClients;
    }

    public Map<String, Integer> getQueueDepths() {
        return queueDepths;
    }

    public void setQueueDepths(Map<String, Integer> queueDepths) {
        this.queueDepths = queueDepths != null ? queueDepths : Collections.emptyMap();
    }

    public Map<String, Integer> getTopicSubscriberCounts() {
        return topicSubscriberCounts;
    }

    public void setTopicSubscriberCounts(Map<String, Integer> topicSubscriberCounts) {
        this.topicSubscriberCounts = topicSubscriberCounts != null ? topicSubscriberCounts : Collections.emptyMap();
    }
}
