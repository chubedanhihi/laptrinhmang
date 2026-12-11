package com.messageflow.broker.server;

import com.messageflow.broker.cluster.ClusterSyncManager;
import com.messageflow.broker.cluster.UdpHeartbeatService;
import com.messageflow.broker.engine.MessageRouter;
import com.messageflow.broker.engine.TopicRegistry;
import com.messageflow.broker.storage.FileWalStorage;
import com.messageflow.broker.ui.MonitoringDashboard;
import com.messageflow.common.model.BrokerStats;
import com.messageflow.common.model.LamportClock;
import com.messageflow.common.model.NodeInfo;

import javax.swing.SwingUtilities;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * MessageFlow Broker Server (Dispatcher + Worker Pool).
 * Kết hợp TCP ServerSocket, ExecutorService, UDP Multicast Heartbeat,
 * TCP Cluster Sync, Write-Ahead Log và Monitoring Dashboard.
 */
public class TcpBrokerServer {
    private final String nodeId;
    private final String host;
    private final int port;

    private final LamportClock lamportClock = new LamportClock();
    private final TopicRegistry topicRegistry = new TopicRegistry();
    private final FileWalStorage walStorage;
    private final MessageRouter router;
    private final UdpHeartbeatService heartbeatService;
    private final ClusterSyncManager clusterSyncManager;

    private final ExecutorService workerPool = Executors.newCachedThreadPool();
    private final CopyOnWriteArrayList<ClientHandler> activeClients = new CopyOnWriteArrayList<>();

    private ServerSocket serverSocket;
    private Thread acceptThread;
    private volatile boolean running = false;
    private volatile Consumer<String> uiLogger;

    public TcpBrokerServer(String nodeId, String host, int port) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.walStorage = new FileWalStorage("data/broker-" + port);
        this.router = new MessageRouter(topicRegistry, walStorage, lamportClock);
        this.heartbeatService = new UdpHeartbeatService(
                nodeId, host, port,
                this::getConnectedClientCount,
                router::getTotalDelivered,
                lamportClock,
                this::log);
        this.clusterSyncManager = new ClusterSyncManager(nodeId, heartbeatService, this::log);

        this.router.setEventLogger(this::log);
        this.router.setClusterSyncBroadcaster(clusterSyncManager::broadcastSync);
    }

    public void setUiLogger(Consumer<String> uiLogger) {
        this.uiLogger = uiLogger;
    }

    public void start() throws IOException {
        if (running) {
            return;
        }
        running = true;
        serverSocket = new ServerSocket(port);
        router.start();
        heartbeatService.start();

        acceptThread = new Thread(this::acceptLoop, "broker-dispatcher-" + port);
        acceptThread.start();
        log("MessageFlow Broker [" + nodeId + "] listening on TCP " + host + ":" + port);
    }

    private void acceptLoop() {
        while (running && !serverSocket.isClosed()) {
            try {
                Socket clientSocket = serverSocket.accept();
                ClientHandler handler = new ClientHandler(
                        clientSocket,
                        topicRegistry,
                        router,
                        activeClients::remove,
                        this::log);
                activeClients.add(handler);
                workerPool.submit(handler);
            } catch (IOException e) {
                if (running) {
                    log("Accept error: " + e.getMessage());
                }
            }
        }
    }

    public void stop() {
        running = false;
        heartbeatService.stop();
        clusterSyncManager.stop();
        router.stop();
        for (ClientHandler client : activeClients) {
            client.close();
        }
        activeClients.clear();
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }
        workerPool.shutdownNow();
        log("Broker [" + nodeId + "] stopped.");
    }

    public int getConnectedClientCount() {
        int count = 0;
        for (ClientHandler client : activeClients) {
            if (client.isConnected()) {
                count++;
            }
        }
        return count;
    }

    public BrokerStats getStats() {
        BrokerStats stats = new BrokerStats();
        stats.setNodeId(nodeId);
        stats.setTcpPort(port);
        stats.setLamportClock(lamportClock.current());
        stats.setTotalPublished(router.getTotalPublished());
        stats.setTotalDelivered(router.getTotalDelivered());
        stats.setTotalAcked(router.getTotalAcked());
        stats.setTotalRetried(router.getTotalRetried());
        stats.setTotalSyncedOut(router.getTotalSyncedOut());
        stats.setTotalSyncedIn(router.getTotalSyncedIn());
        stats.setPendingAckCount(router.getPendingAckCount());
        stats.setConnectedClients(getConnectedClientCount());
        stats.setQueueDepths(router.getQueueDepths());
        stats.setTopicSubscriberCounts(topicRegistry.getTopicSubscriberCounts());
        return stats;
    }

    public List<NodeInfo> getClusterNodes() {
        return heartbeatService.getClusterNodes();
    }

    public boolean isRunning() {
        return running;
    }

    private void log(String message) {
        String formatted = String.format("[%s] %s", nodeId, message);
        System.out.println(formatted);
        if (uiLogger != null) {
            uiLogger.accept(formatted);
        }
    }

    public static void main(String[] args) throws Exception {
        int port = args.length >= 1 ? Integer.parseInt(args[0]) : 9001;
        String nodeId = args.length >= 2 ? args[1] : "broker-" + port;
        String host = args.length >= 3 ? args[2] : "127.0.0.1";
        boolean headless = args.length >= 4 && "--headless".equalsIgnoreCase(args[3]);

        TcpBrokerServer server = new TcpBrokerServer(nodeId, host, port);
        if (headless) {
            server.start();
            Runtime.getRuntime().addShutdownHook(new Thread(server::stop));
        } else {
            SwingUtilities.invokeLater(() -> {
                MonitoringDashboard dashboard = new MonitoringDashboard(server);
                dashboard.setVisible(true);
                try {
                    server.start();
                } catch (IOException e) {
                    dashboard.appendLog("ERROR starting broker: " + e.getMessage());
                }
            });
        }
    }
}
