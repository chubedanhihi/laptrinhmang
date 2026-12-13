package com.messageflow.broker;

import com.messageflow.ui.UiTheme;

import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSplitPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.border.EmptyBorder;
import javax.swing.border.LineBorder;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.FlowLayout;
import java.awt.GridLayout;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Map;

/**
 * Giao diện Java Swing hiện đại giám sát hoạt động của Broker theo thời gian thực.
 */
public class BrokerUI extends JFrame {
    private final BrokerServer server;
    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");

    private final JLabel statusBadge = UiTheme.createStatusBadge("● RUNNING", UiTheme.SUCCESS);
    private final JButton toggleBtn = UiTheme.createButton("Stop Broker", UiTheme.DANGER, UiTheme.DANGER_DARK);

    private final JLabel clientsVal = new JLabel("0");
    private final JLabel publishedVal = new JLabel("0");
    private final JLabel deliveredVal = new JLabel("0");
    private final JLabel ackedVal = new JLabel("0");

    private final DefaultTableModel routingModel = new DefaultTableModel(
            new String[]{"Topic / Queue", "Trạng thái hoạt động"}, 0) {
        @Override
        public boolean isCellEditable(int row, int column) {
            return false;
        }
    };
    private final JTextArea logArea = new JTextArea();
    private final Timer refreshTimer;

    public BrokerUI(BrokerServer server) {
        UiTheme.init();
        this.server = server;
        setTitle("MessageFlow Broker Monitor (Port " + server.getPort() + ")");
        setSize(820, 580);
        setLocationRelativeTo(null);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);

        initUI();
        server.setUiLogger(this::appendLog);

        refreshTimer = new Timer(800, e -> refreshStats());
        refreshTimer.start();

        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosing(WindowEvent e) {
                refreshTimer.stop();
                server.stop();
            }
        });
    }

    private void initUI() {
        JPanel root = new JPanel(new BorderLayout(0, 0));
        root.setBackground(UiTheme.BG_CANVAS);
        setContentPane(root);

        // Header Banner
        JPanel headerRight = new JPanel(new FlowLayout(FlowLayout.RIGHT, 10, 0));
        toggleBtn.addActionListener(e -> toggleServer());
        headerRight.add(statusBadge);
        headerRight.add(toggleBtn);

        JPanel header = UiTheme.createHeader(
                "MessageFlow Broker",
                "TCP Multi-threaded Server  •  Port " + server.getPort(),
                headerRight);
        root.add(header, BorderLayout.NORTH);

        // Main Content
        JPanel content = new JPanel(new BorderLayout(0, 12));
        content.setBackground(UiTheme.BG_CANVAS);
        content.setBorder(new EmptyBorder(14, 16, 16, 16));

        // 4 KPI Cards
        JPanel statsPanel = new JPanel(new GridLayout(1, 4, 12, 0));
        statsPanel.setOpaque(false);
        statsPanel.add(UiTheme.createStatCard("CLIENTS", clientsVal, UiTheme.PRIMARY));
        statsPanel.add(UiTheme.createStatCard("PUBLISHED", publishedVal, UiTheme.INDIGO));
        statsPanel.add(UiTheme.createStatCard("DELIVERED", deliveredVal, UiTheme.AMBER));
        statsPanel.add(UiTheme.createStatCard("ACKED", ackedVal, UiTheme.SUCCESS));
        content.add(statsPanel, BorderLayout.NORTH);

        // Active Topics & Queues Card
        JTable routingTable = new JTable(routingModel);
        UiTheme.styleTable(routingTable);
        JScrollPane tableScroll = new JScrollPane(routingTable);
        tableScroll.setBorder(new LineBorder(UiTheme.BORDER_LIGHT, 1));
        tableScroll.getViewport().setBackground(Color.WHITE);
        JPanel routingCard = UiTheme.createCard("Active Topics & Queues", tableScroll);

        // Dark Console Event Log Card
        JPanel logHeader = new JPanel(new BorderLayout());
        logHeader.setOpaque(false);
        JLabel logTitle = new JLabel("Broker Event Log");
        logTitle.setFont(UiTheme.FONT_SECTION);
        logTitle.setForeground(UiTheme.TEXT_PRIMARY);
        JButton clearLogBtn = UiTheme.createButton("Clear Log", UiTheme.SLATE, UiTheme.BG_HEADER);
        clearLogBtn.addActionListener(e -> logArea.setText(""));
        logHeader.add(logTitle, BorderLayout.WEST);
        logHeader.add(clearLogBtn, BorderLayout.EAST);

        JPanel logWrapper = new JPanel(new BorderLayout(0, 8));
        logWrapper.setBackground(UiTheme.BG_CARD);
        logWrapper.setBorder(new javax.swing.border.CompoundBorder(
                new LineBorder(UiTheme.BORDER_LIGHT, 1),
                new EmptyBorder(10, 12, 10, 12)));
        logWrapper.add(logHeader, BorderLayout.NORTH);
        logWrapper.add(UiTheme.styleConsoleArea(logArea), BorderLayout.CENTER);

        JSplitPane split = new JSplitPane(JSplitPane.VERTICAL_SPLIT, routingCard, logWrapper);
        split.setResizeWeight(0.42);
        split.setBorder(null);
        split.setOpaque(false);
        split.setDividerSize(8);
        content.add(split, BorderLayout.CENTER);

        root.add(content, BorderLayout.CENTER);
    }

    private void toggleServer() {
        if (server.isRunning()) {
            server.stop();
            statusBadge.setText("● STOPPED");
            statusBadge.setBackground(UiTheme.DANGER);
            toggleBtn.setText("Start Broker");
            toggleBtn.setBackground(UiTheme.SUCCESS);
        } else {
            try {
                server.start();
                statusBadge.setText("● RUNNING");
                statusBadge.setBackground(UiTheme.SUCCESS);
                toggleBtn.setText("Stop Broker");
                toggleBtn.setBackground(UiTheme.DANGER);
            } catch (IOException ex) {
                appendLog("Lỗi khởi động lại: " + ex.getMessage());
            }
        }
    }

    private void refreshStats() {
        MessageRouter r = server.getRouter();
        clientsVal.setText(String.valueOf(server.getClientCount()));
        publishedVal.setText(String.valueOf(r.getPublishedCount()));
        deliveredVal.setText(String.valueOf(r.getDeliveredCount()));
        ackedVal.setText(String.valueOf(r.getAckedCount()));

        routingModel.setRowCount(0);
        for (Map.Entry<String, String> entry : r.getRoutingSummary().entrySet()) {
            routingModel.addRow(new Object[]{entry.getKey(), entry.getValue()});
        }
    }

    public void appendLog(String msg) {
        SwingUtilities.invokeLater(() -> {
            logArea.append("[" + timeFormat.format(new Date()) + "] " + msg + "\n");
            logArea.setCaretPosition(logArea.getDocument().getLength());
        });
    }
}
