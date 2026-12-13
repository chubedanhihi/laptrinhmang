package com.messageflow.broker;

import javax.swing.SwingUtilities;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * Broker Server TCP đa luồng (Dispatcher Thread + Thread Pool).
 */
public class BrokerServer {
    public static final int DEFAULT_PORT = 9101;

    private final int port;
    private final MessageRouter router = new MessageRouter();
    private final CopyOnWriteArrayList<ClientHandler> clients = new CopyOnWriteArrayList<>();

    private ServerSocket serverSocket;
    private ExecutorService pool;
    private volatile boolean running = false;
    private Consumer<String> uiLogger;

    public BrokerServer(int port) {
        this.port = port;
        this.router.setLogger(this::log);
    }

    public void setUiLogger(Consumer<String> uiLogger) {
        this.uiLogger = uiLogger;
    }

    public void start() throws IOException {
        if (running) {
            return;
        }
        running = true;
        pool = Executors.newCachedThreadPool();
        serverSocket = new ServerSocket(port);

        Thread acceptThread = new Thread(() -> {
            log("MessageFlow Broker đang chạy tại TCP port " + port);
            while (running && !serverSocket.isClosed()) {
                try {
                    Socket socket = serverSocket.accept();
                    ClientHandler handler = new ClientHandler(socket, router, clients::remove, this::log);
                    clients.add(handler);
                    pool.submit(handler);
                } catch (IOException e) {
                    if (running) {
                        log("Lỗi accept: " + e.getMessage());
                    }
                }
            }
        }, "broker-accept");
        acceptThread.start();
    }

    public void stop() {
        running = false;
        for (ClientHandler c : clients) {
            c.close();
        }
        clients.clear();
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }
        if (pool != null) {
            pool.shutdownNow();
        }
        log("Broker đã dừng.");
    }

    public boolean isRunning() {
        return running;
    }

    public int getPort() {
        return port;
    }

    public int getClientCount() {
        return clients.size();
    }

    public MessageRouter getRouter() {
        return router;
    }

    private void log(String msg) {
        System.out.println("[BROKER] " + msg);
        if (uiLogger != null) {
            uiLogger.accept(msg);
        }
    }

    public static void main(String[] args) {
        int port = args.length >= 1 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        BrokerServer server = new BrokerServer(port);
        SwingUtilities.invokeLater(() -> {
            BrokerUI ui = new BrokerUI(server);
            ui.setVisible(true);
            try {
                server.start();
            } catch (IOException e) {
                ui.appendLog("LỖI khởi động Broker: " + e.getMessage());
            }
        });
    }
}
