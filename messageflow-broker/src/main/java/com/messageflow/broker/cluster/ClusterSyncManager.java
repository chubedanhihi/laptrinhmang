package com.messageflow.broker.cluster;

import com.messageflow.common.model.NodeInfo;
import com.messageflow.common.protocol.CommandType;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.PacketCodec;
import com.messageflow.common.protocol.RoutingMode;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * Quản lý đồng bộ thông điệp liên-Broker (Multi-Broker Cluster) qua TCP.
 * Khi Broker hiện tại nhận PUBLISH, nó chuyển tiếp gói BROKER_SYNC tới tất cả Peer đang ALIVE.
 */
public class ClusterSyncManager {
    private final String selfNodeId;
    private final UdpHeartbeatService heartbeatService;
    private final Consumer<String> logger;
    private final ExecutorService syncExecutor = Executors.newCachedThreadPool();
    private final ConcurrentHashMap<String, PeerConnection> peerConnections = new ConcurrentHashMap<>();

    private static class PeerConnection {
        final String addressKey;
        Socket socket;
        DataOutputStream out;

        PeerConnection(String addressKey) {
            this.addressKey = addressKey;
        }

        synchronized void send(MessagePacket packet, String selfNodeId) throws IOException {
            if (socket == null || socket.isClosed() || out == null) {
                String[] parts = addressKey.split(":");
                String host = parts[0];
                int port = Integer.parseInt(parts[1]);
                socket = new Socket();
                socket.connect(new InetSocketAddress(host, port), 2000);
                out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
                MessagePacket handshake = new MessagePacket(
                        CommandType.CONNECT, RoutingMode.TOPIC, "", "sync-" + selfNodeId, "CLUSTER_SYNC");
                PacketCodec.writePacket(out, handshake);
            }
            PacketCodec.writePacket(out, packet);
        }

        synchronized void close() {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignored) {
                }
                socket = null;
                out = null;
            }
        }
    }

    public ClusterSyncManager(String selfNodeId, UdpHeartbeatService heartbeatService, Consumer<String> logger) {
        this.selfNodeId = selfNodeId;
        this.heartbeatService = heartbeatService;
        this.logger = logger;
    }

    public void broadcastSync(MessagePacket syncPacket) {
        List<NodeInfo> peers = heartbeatService.getAlivePeers();
        for (NodeInfo peer : peers) {
            String key = peer.getAddressKey();
            syncExecutor.submit(() -> {
                PeerConnection conn = peerConnections.computeIfAbsent(key, PeerConnection::new);
                try {
                    conn.send(syncPacket, selfNodeId);
                } catch (IOException e) {
                    conn.close();
                    peerConnections.remove(key);
                    log("Cluster sync failed to " + peer.getNodeId() + " (" + key + "): " + e.getMessage());
                }
            });
        }
    }

    public void stop() {
        syncExecutor.shutdownNow();
        for (Map.Entry<String, PeerConnection> entry : peerConnections.entrySet()) {
            entry.getValue().close();
        }
        peerConnections.clear();
    }

    private void log(String msg) {
        if (logger != null) {
            logger.accept(msg);
        }
    }
}
