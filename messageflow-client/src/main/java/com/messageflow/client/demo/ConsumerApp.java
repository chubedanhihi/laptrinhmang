package com.messageflow.client.demo;

import com.messageflow.client.sdk.MessageFlowClient;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.RoutingMode;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTable;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.UUID;

/**
 * Ứng dụng Demo Consumer (Java Swing) dùng để đăng ký nhận tin theo Topic/Queue.
 * Cho phép bật/tắt Auto-ACK để trình diễn cơ chế Retry khi Consumer chậm/treo.
 */
public class ConsumerApp extends JFrame {
    private final JTextField hostField = new JTextField("127.0.0.1", 10);
    private final JTextField portField = new JTextField("9001", 5);
    private final JTextField clientIdField = new JTextField("consumer-" + UUID.randomUUID().toString().substring(0, 4), 10);
    private final JButton connectBtn = new JButton("Connect");

    private final JComboBox<RoutingMode> modeCombo = new JComboBox<>(RoutingMode.values());
    private final JTextField routingKeyField = new JTextField("order.*", 16);
    private final JButton subBtn = new JButton("Subscribe");
    private final JCheckBox autoAckCheck = new JCheckBox("Auto-ACK", true);
    private final JButton manualAckBtn = new JButton("Send Manual ACK");

    private final DefaultTableModel msgModel = new DefaultTableModel(
            new String[]{"Time", "Mode", "Key", "Clock", "Message ID", "Payload", "ACK Status"}, 0);
    private final JTable msgTable = new JTable(msgModel);
    private final JLabel statusLabel = new JLabel("Disconnected");
    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");

    private MessageFlowClient client;

    public ConsumerApp(String defaultHost, int defaultPort) {
        hostField.setText(defaultHost);
        portField.setText(String.valueOf(defaultPort));
        setTitle("MessageFlow Consumer App");
        setSize(820, 520);
        setLocationRelativeTo(null);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        initUI();
    }

    private void initUI() {
        setLayout(new BorderLayout(8, 8));

        JPanel connPanel = new JPanel(new FlowLayout(FlowLayout.LEFT));
        connPanel.setBorder(BorderFactory.createTitledBorder("Broker Connection"));
        connPanel.add(new JLabel("Host:"));
        connPanel.add(hostField);
        connPanel.add(new JLabel("Port:"));
        connPanel.add(portField);
        connPanel.add(new JLabel("Consumer ID:"));
        connPanel.add(clientIdField);
        connPanel.add(connectBtn);
        connectBtn.addActionListener(e -> toggleConnect());

        JPanel subPanel = new JPanel(new FlowLayout(FlowLayout.LEFT));
        subPanel.setBorder(BorderFactory.createTitledBorder("Subscription & ACK Control"));
        subPanel.add(new JLabel("Mode:"));
        subPanel.add(modeCombo);
        subPanel.add(new JLabel("Topic / Queue:"));
        subPanel.add(routingKeyField);
        subBtn.setEnabled(false);
        subBtn.addActionListener(e -> subscribe());
        subPanel.add(subBtn);

        autoAckCheck.addActionListener(e -> {
            if (client != null) {
                client.setAutoAck(autoAckCheck.isSelected());
            }
        });
        subPanel.add(autoAckCheck);

        manualAckBtn.setEnabled(false);
        manualAckBtn.addActionListener(e -> sendManualAck());
        subPanel.add(manualAckBtn);

        JPanel northPanel = new JPanel(new BorderLayout());
        northPanel.setBorder(BorderFactory.createEmptyBorder(8, 10, 0, 10));
        northPanel.add(connPanel, BorderLayout.NORTH);
        northPanel.add(subPanel, BorderLayout.CENTER);
        add(northPanel, BorderLayout.NORTH);

        JScrollPane tableScroll = new JScrollPane(msgTable);
        tableScroll.setBorder(BorderFactory.createTitledBorder("Received Messages (Push)"));
        add(tableScroll, BorderLayout.CENTER);

        statusLabel.setBorder(BorderFactory.createEmptyBorder(4, 12, 8, 12));
        add(statusLabel, BorderLayout.SOUTH);
    }

    private void toggleConnect() {
        if (client != null && client.isConnected()) {
            client.disconnect();
            connectBtn.setText("Connect");
            subBtn.setEnabled(false);
            manualAckBtn.setEnabled(false);
            return;
        }
        try {
            String host = hostField.getText().trim();
            int port = Integer.parseInt(portField.getText().trim());
            String id = clientIdField.getText().trim();
            client = new MessageFlowClient(id, host, port);
            client.setAutoAck(autoAckCheck.isSelected());
            client.setStatusListener(status -> SwingUtilities.invokeLater(() -> statusLabel.setText(status)));
            client.connect();
            connectBtn.setText("Disconnect");
            subBtn.setEnabled(true);
            manualAckBtn.setEnabled(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Connection failed: " + ex.getMessage(),
                    "Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void subscribe() {
        try {
            RoutingMode mode = (RoutingMode) modeCombo.getSelectedItem();
            String key = routingKeyField.getText().trim();
            client.subscribe(mode, key, this::onMessageReceived);
            statusLabel.setText("Subscribed to [" + mode + "] " + key);
        } catch (IOException ex) {
            JOptionPane.showMessageDialog(this, "Subscribe error: " + ex.getMessage(),
                    "Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void onMessageReceived(MessagePacket packet) {
        boolean isAuto = client != null && client.isAutoAck();
        SwingUtilities.invokeLater(() -> msgModel.addRow(new Object[]{
                timeFormat.format(new Date(packet.getTimestamp())),
                packet.getRoutingMode().name(),
                packet.getRoutingKey(),
                packet.getLamportClock(),
                packet.getMessageId(),
                packet.getPayloadAsString(),
                isAuto ? "AUTO_ACKED" : "PENDING_ACK"
        }));
    }

    private void sendManualAck() {
        int row = msgTable.getSelectedRow();
        if (row < 0 && msgModel.getRowCount() > 0) {
            row = msgModel.getRowCount() - 1;
        }
        if (row < 0) {
            return;
        }
        String msgId = (String) msgModel.getValueAt(row, 4);
        try {
            client.ack(msgId);
            msgModel.setValueAt("MANUAL_ACKED", row, 6);
        } catch (IOException ex) {
            statusLabel.setText("ACK failed: " + ex.getMessage());
        }
    }

    public static void main(String[] args) {
        String host = args.length >= 1 ? args[0] : "127.0.0.1";
        int port = args.length >= 2 ? Integer.parseInt(args[1]) : 9001;
        SwingUtilities.invokeLater(() -> new ConsumerApp(host, port).setVisible(true));
    }
}
