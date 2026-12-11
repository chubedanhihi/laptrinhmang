package com.messageflow.broker.ui;

import com.messageflow.broker.server.TcpBrokerServer;
import com.messageflow.common.model.BrokerStats;
import com.messageflow.common.model.NodeInfo;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSplitPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.SwingConstants;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Font;
import java.awt.GridLayout;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * Giao diện giám sát thời gian thực (Monitoring Dashboard) của MessageFlow Broker.
 */
public class MonitoringDashboard extends JFrame {
    private final TcpBrokerServer server;
    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");

    private final JLabel statusLabel = new JLabel("RUNNING");
    private final JLabel clockLabel = new JLabel("Lamport Clock: 0");
    private final JLabel clientsLabel = new JLabel("Clients: 0");
    private final JButton toggleButton = new JButton("Stop Broker");

    private final JLabel publishedVal = createMetricValueLabel();
    private final JLabel deliveredVal = createMetricValueLabel();
    private final JLabel ackedVal = createMetricValueLabel();
    private final JLabel retriedVal = createMetricValueLabel();
    private final JLabel pendingAckVal = createMetricValueLabel();
    private final JLabel syncVal = createMetricValueLabel();

    private final DefaultTableModel clusterModel = new DefaultTableModel(
            new String[]{"Node ID", "Address", "Status", "Clients", "Routed", "Clock"}, 0);
    private final DefaultTableModel routingModel = new DefaultTableModel(
            new String[]{"Key / Pattern", "Type", "Depth / Subscribers"}, 0);
    private final JTextArea logArea = new JTextArea();
    private final Timer refreshTimer;

    public MonitoringDashboard(TcpBrokerServer server) {
        this.server = server;
        BrokerStats initial = server.getStats();
        setTitle("MessageFlow Broker Monitor - " + initial.getNodeId() + " (:" + initial.getTcpPort() + ")");
        setSize(980, 680);
        setLocationRelativeTo(null);
        setDefaultCloseOperation(JFrame.DISPOSE_ON_CLOSE);

        initUI(initial);

        server.setUiLogger(this::appendLog);
        refreshTimer = new Timer(1000, e -> refreshStats());
        refreshTimer.start();

        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                refreshTimer.stop();
                server.stop();
            }
        });
    }

    private void initUI(BrokerStats initial) {
        setLayout(new BorderLayout(10, 10));

        // Top Header
        JPanel topPanel = new JPanel(new BorderLayout(10, 5));
        topPanel.setBorder(BorderFactory.createEmptyBorder(10, 12, 5, 12));

        JLabel titleLabel = new JLabel("MessageFlow Broker: " + initial.getNodeId() + " (TCP :" + initial.getTcpPort() + ")");
        titleLabel.setFont(new Font("SansSerif", Font.BOLD, 16));

        JPanel rightHeader = new JPanel();
        statusLabel.setOpaque(true);
        statusLabel.setBackground(new Color(46, 125, 50));
        statusLabel.setForeground(Color.WHITE);
        statusLabel.setBorder(BorderFactory.createEmptyBorder(4, 10, 4, 10));
        clockLabel.setFont(new Font("Monospaced", Font.BOLD, 13));
        clientsLabel.setFont(new Font("SansSerif", Font.BOLD, 13));

        toggleButton.addActionListener(e -> toggleServer());

        rightHeader.add(clockLabel);
        rightHeader.add(clientsLabel);
        rightHeader.add(statusLabel);
        rightHeader.add(toggleButton);

        topPanel.add(titleLabel, BorderLayout.WEST);
        topPanel.add(rightHeader, BorderLayout.EAST);

        // Metrics Grid
        JPanel metricsPanel = new JPanel(new GridLayout(1, 6, 8, 8));
        metricsPanel.setBorder(BorderFactory.createEmptyBorder(0, 12, 6, 12));
        metricsPanel.add(createMetricCard("Published", publishedVal));
        metricsPanel.add(createMetricCard("Delivered", deliveredVal));
        metricsPanel.add(createMetricCard("ACKed", ackedVal));
        metricsPanel.add(createMetricCard("Retried", retriedVal));
        metricsPanel.add(createMetricCard("Pending ACK", pendingAckVal));
        metricsPanel.add(createMetricCard("Sync Out / In", syncVal));

        JPanel northContainer = new JPanel(new BorderLayout());
        northContainer.add(topPanel, BorderLayout.NORTH);
        northContainer.add(metricsPanel, BorderLayout.CENTER);
        add(northContainer, BorderLayout.NORTH);

        // Center Tables
        JTable clusterTable = new JTable(clusterModel);
        JScrollPane clusterScroll = new JScrollPane(clusterTable);
        clusterScroll.setBorder(BorderFactory.createTitledBorder("Multi-Broker Cluster Topology (UDP Multicast 230.0.0.1:4446)"));

        JTable routingTable = new JTable(routingModel);
        JScrollPane routingScroll = new JScrollPane(routingTable);
        routingScroll.setBorder(BorderFactory.createTitledBorder("Active Queues & Topic Subscriptions"));

        JSplitPane tablesSplit = new JSplitPane(JSplitPane.HORIZONTAL_SPLIT, clusterScroll, routingScroll);
        tablesSplit.setResizeWeight(0.58);

        // Log Panel
        logArea.setEditable(false);
        logArea.setFont(new Font("Monospaced", Font.PLAIN, 12));
        JScrollPane logScroll = new JScrollPane(logArea);
        logScroll.setBorder(BorderFactory.createTitledBorder("Broker Event Log"));

        JSplitPane mainSplit = new JSplitPane(JSplitPane.VERTICAL_SPLIT, tablesSplit, logScroll);
        mainSplit.setResizeWeight(0.52);
        mainSplit.setBorder(BorderFactory.createEmptyBorder(0, 12, 12, 12));
        add(mainSplit, BorderLayout.CENTER);
    }

    private JPanel createMetricCard(String title, JLabel valueLabel) {
        JPanel card = new JPanel(new BorderLayout());
        card.setBorder(BorderFactory.createCompoundBorder(
                BorderFactory.createLineBorder(new Color(200, 200, 200)),
                BorderFactory.createEmptyBorder(6, 8, 6, 8)));
        JLabel titleLbl = new JLabel(title, SwingConstants.CENTER);
        titleLbl.setFont(new Font("SansSerif", Font.PLAIN, 11));
        titleLbl.setForeground(Color.DARK_GRAY);
        card.add(titleLbl, BorderLayout.NORTH);
        card.add(valueLabel, BorderLayout.CENTER);
        return card;
    }

    private static JLabel createMetricValueLabel() {
        JLabel lbl = new JLabel("0", SwingConstants.CENTER);
        lbl.setFont(new Font("SansSerif", Font.BOLD, 18));
        return lbl;
    }

    private void toggleServer() {
        if (server.isRunning()) {
            server.stop();
            statusLabel.setText("STOPPED");
            statusLabel.setBackground(new Color(198, 40, 40));
            toggleButton.setText("Start Broker");
        } else {
            try {
                server.start();
                statusLabel.setText("RUNNING");
                statusLabel.setBackground(new Color(46, 125, 50));
                toggleButton.setText("Stop Broker");
            } catch (IOException ex) {
                appendLog("Failed to restart broker: " + ex.getMessage());
            }
        }
    }

    private void refreshStats() {
        BrokerStats stats = server.getStats();
        clockLabel.setText("Lamport Clock: " + stats.getLamportClock());
        clientsLabel.setText("Clients: " + stats.getConnectedClients());

        publishedVal.setText(String.valueOf(stats.getTotalPublished()));
        deliveredVal.setText(String.valueOf(stats.getTotalDelivered()));
        ackedVal.setText(String.valueOf(stats.getTotalAcked()));
        retriedVal.setText(String.valueOf(stats.getTotalRetried()));
        pendingAckVal.setText(String.valueOf(stats.getPendingAckCount()));
        syncVal.setText(stats.getTotalSyncedOut() + " / " + stats.getTotalSyncedIn());

        clusterModel.setRowCount(0);
        List<NodeInfo> nodes = server.getClusterNodes();
        for (NodeInfo n : nodes) {
            clusterModel.addRow(new Object[]{
                    n.getNodeId(),
                    n.getAddressKey(),
                    n.getStatus().name(),
                    n.getActiveClients(),
                    n.getTotalMessagesRouted(),
                    n.getLamportClock()
            });
        }

        routingModel.setRowCount(0);
        for (Map.Entry<String, Integer> q : stats.getQueueDepths().entrySet()) {
            routingModel.addRow(new Object[]{q.getKey(), "QUEUE (Pending)", q.getValue()});
        }
        for (Map.Entry<String, Integer> sub : stats.getTopicSubscriberCounts().entrySet()) {
            String key = sub.getKey();
            String type = key.startsWith("[Q] ") ? "QUEUE (Consumers)" : "TOPIC (Subscribers)";
            String cleanKey = key.startsWith("[Q] ") ? key.substring(4) : key;
            routingModel.addRow(new Object[]{cleanKey, type, sub.getValue()});
        }
    }

    public void appendLog(String msg) {
        SwingUtilities.invokeLater(() -> {
            String line = "[" + timeFormat.format(new Date()) + "] " + msg + "\n";
            logArea.append(line);
            logArea.setCaretPosition(logArea.getDocument().getLength());
        });
    }
}
