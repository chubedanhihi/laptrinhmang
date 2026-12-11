package com.messageflow.broker.cluster;

import com.messageflow.common.model.LamportClock;
import com.messageflow.common.model.NodeInfo;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.MulticastSocket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

/**
 * Dịch vụ khám phá Node tự động qua UDP Multicast (230.0.0.1:4446).
 * Mỗi Broker gửi gói tin Heartbeat định kỳ 3 giây/lần để phát hiện nhau trong mạng LAN
 * và giám sát trạng thái ALIVE / SUSPECT / DEAD.
 */
public class UdpHeartbeatService {
    public static final String MULTICAST_GROUP = "230.0.0.1";
    public static final int MULTICAST_PORT = 4446;
    private static final long HEARTBEAT_INTERVAL_SEC = 3;
    private static final long SUSPECT_TIMEOUT_MS = 7000;
    private static final long DEAD_TIMEOUT_MS = 15000;

    private final String nodeId;
    private final String host;
    private final int tcpPort;
    private final IntSupplier activeClientsSupplier;
    private final LongSupplier totalRoutedSupplier;
    private final LamportClock lamportClock;
    private final Consumer<String> logger;

    private final ConcurrentHashMap<String, NodeInfo> clusterNodes = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private MulticastSocket multicastSocket;
    private InetAddress groupAddress;
    private Thread listenerThread;
    private volatile boolean running = false;

    public UdpHeartbeatService(String nodeId,
                               String host,
                               int tcpPort,
                               IntSupplier activeClientsSupplier,
                               LongSupplier totalRoutedSupplier,
                               LamportClock lamportClock,
                               Consumer<String> logger) {
        this.nodeId = nodeId;
        this.host = host;
        this.tcpPort = tcpPort;
        this.activeClientsSupplier = activeClientsSupplier;
        this.totalRoutedSupplier = totalRoutedSupplier;
        this.lamportClock = lamportClock;
        this.logger = logger;
    }

    @SuppressWarnings("deprecation")
    public void start() throws IOException {
        running = true;
        groupAddress = InetAddress.getByName(MULTICAST_GROUP);
        multicastSocket = new MulticastSocket(MULTICAST_PORT);
        multicastSocket.setReuseAddress(true);
        multicastSocket.setLoopbackMode(false); // Cho phép nhận multicast trên cùng máy (localhost)
        multicastSocket.joinGroup(groupAddress);

        listenerThread = new Thread(this::listenLoop, "udp-heartbeat-listener-" + tcpPort);
        listenerThread.setDaemon(true);
        listenerThread.start();

        scheduler.scheduleAtFixedRate(this::sendHeartbeat, 0, HEARTBEAT_INTERVAL_SEC, TimeUnit.SECONDS);
        scheduler.scheduleAtFixedRate(this::checkNodeHealth, 2, 2, TimeUnit.SECONDS);
        log("UDP Multicast Heartbeat started on " + MULTICAST_GROUP + ":" + MULTICAST_PORT);
    }

    @SuppressWarnings("deprecation")
    public void stop() {
        running = false;
        scheduler.shutdownNow();
        if (multicastSocket != null) {
            try {
                multicastSocket.leaveGroup(groupAddress);
            } catch (IOException ignored) {
            }
            multicastSocket.close();
        }
    }

    public List<NodeInfo> getClusterNodes() {
        return new ArrayList<>(clusterNodes.values());
    }

    public List<NodeInfo> getAlivePeers() {
        List<NodeInfo> peers = new ArrayList<>();
        for (NodeInfo node : clusterNodes.values()) {
            if (!node.getNodeId().equals(nodeId) && node.getStatus() == NodeInfo.Status.ALIVE) {
                peers.add(node);
            }
        }
        return peers;
    }

    private void sendHeartbeat() {
        if (!running || multicastSocket == null || multicastSocket.isClosed()) {
            return;
        }
        try {
            NodeInfo self = new NodeInfo(nodeId, host, tcpPort);
            self.setActiveClients(activeClientsSupplier.getAsInt());
            self.setTotalMessagesRouted(totalRoutedSupplier.getAsLong());
            self.setLamportClock(lamportClock.current());
            self.setStatus(NodeInfo.Status.ALIVE);
            self.setLastHeartbeatMillis(System.currentTimeMillis());
            clusterNodes.put(nodeId, self);

            byte[] data = self.toHeartbeatPayload().getBytes(StandardCharsets.UTF_8);
            DatagramPacket packet = new DatagramPacket(data, data.length, groupAddress, MULTICAST_PORT);
            multicastSocket.send(packet);
        } catch (IOException e) {
            if (running) {
                log("Failed to send UDP heartbeat: " + e.getMessage());
            }
        }
    }

    private void listenLoop() {
        byte[] buffer = new byte[1024];
        while (running && !multicastSocket.isClosed()) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                multicastSocket.receive(packet);
                String payload = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
                NodeInfo info = NodeInfo.fromHeartbeatPayload(payload, packet.getAddress().getHostAddress());
                if (info != null && !info.getNodeId().equals(nodeId)) {
                    NodeInfo existing = clusterNodes.put(info.getNodeId(), info);
                    if (existing == null || existing.getStatus() != NodeInfo.Status.ALIVE) {
                        log("Discovered peer broker: " + info.getNodeId() + " at " + info.getAddressKey());
                    }
                }
            } catch (IOException e) {
                if (running) {
                    log("UDP listener error: " + e.getMessage());
                }
            }
        }
    }

    private void checkNodeHealth() {
        long now = System.currentTimeMillis();
        for (Map.Entry<String, NodeInfo> entry : clusterNodes.entrySet()) {
            NodeInfo node = entry.getValue();
            if (node.getNodeId().equals(nodeId)) {
                continue;
            }
            long elapsed = now - node.getLastHeartbeatMillis();
            if (elapsed >= DEAD_TIMEOUT_MS && node.getStatus() != NodeInfo.Status.DEAD) {
                node.setStatus(NodeInfo.Status.DEAD);
                log("Peer broker marked DEAD: " + node.getNodeId());
            } else if (elapsed >= SUSPECT_TIMEOUT_MS && elapsed < DEAD_TIMEOUT_MS
                    && node.getStatus() == NodeInfo.Status.ALIVE) {
                node.setStatus(NodeInfo.Status.SUSPECT);
                log("Peer broker marked SUSPECT: " + node.getNodeId());
            }
        }
    }

    private void log(String msg) {
        if (logger != null) {
            logger.accept(msg);
        }
    }
}
