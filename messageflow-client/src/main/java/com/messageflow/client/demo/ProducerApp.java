package com.messageflow.client.demo;

import com.messageflow.client.sdk.MessageFlowClient;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.RoutingMode;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import java.io.IOException;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.UUID;

/**
 * Ứng dụng Demo Producer (Java Swing) dùng để gửi thông điệp lên Broker.
 */
public class ProducerApp extends JFrame {
    private final JTextField hostField = new JTextField("127.0.0.1", 10);
    private final JTextField portField = new JTextField("9001", 5);
    private final JTextField clientIdField = new JTextField("producer-" + UUID.randomUUID().toString().substring(0, 4), 10);
    private final JButton connectBtn = new JButton("Connect");

    private final JComboBox<RoutingMode> modeCombo = new JComboBox<>(RoutingMode.values());
    private final JTextField routingKeyField = new JTextField("order.created", 18);
    private final JTextArea payloadArea = new JTextArea("{\"orderId\": 101, \"amount\": 250000}", 4, 30);
    private final JButton sendBtn = new JButton("Publish Message");
    private final JButton burstBtn = new JButton("Burst 10 Messages");

    private final JTextArea logArea = new JTextArea();
    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");
    private MessageFlowClient client;

    public ProducerApp(String defaultHost, int defaultPort) {
        hostField.setText(defaultHost);
        portField.setText(String.valueOf(defaultPort));
        setTitle("MessageFlow Producer App");
        setSize(680, 520);
        setLocationRelativeTo(null);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        initUI();
    }

    private void initUI() {
        setLayout(new BorderLayout(10, 10));

        // Connection bar
        JPanel connPanel = new JPanel(new FlowLayout(FlowLayout.LEFT));
        connPanel.setBorder(BorderFactory.createTitledBorder("Broker Connection"));
        connPanel.add(new JLabel("Host:"));
        connPanel.add(hostField);
        connPanel.add(new JLabel("Port:"));
        connPanel.add(portField);
        connPanel.add(new JLabel("Client ID:"));
        connPanel.add(clientIdField);
        connPanel.add(connectBtn);

        connectBtn.addActionListener(e -> toggleConnect());

        // Publish form
        JPanel formPanel = new JPanel(new GridBagLayout());
        formPanel.setBorder(BorderFactory.createTitledBorder("Publish Message"));
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(4, 6, 4, 6);
        gbc.fill = GridBagConstraints.HORIZONTAL;

        gbc.gridx = 0; gbc.gridy = 0;
        formPanel.add(new JLabel("Routing Mode:"), gbc);
        gbc.gridx = 1;
        formPanel.add(modeCombo, gbc);

        gbc.gridx = 0; gbc.gridy = 1;
        formPanel.add(new JLabel("Topic / Queue Key:"), gbc);
        gbc.gridx = 1;
        formPanel.add(routingKeyField, gbc);

        gbc.gridx = 0; gbc.gridy = 2;
        gbc.anchor = GridBagConstraints.NORTHWEST;
        formPanel.add(new JLabel("Payload:"), gbc);
        gbc.gridx = 1;
        gbc.weightx = 1.0;
        formPanel.add(new JScrollPane(payloadArea), gbc);

        JPanel btnRow = new JPanel(new FlowLayout(FlowLayout.RIGHT));
        sendBtn.setEnabled(false);
        burstBtn.setEnabled(false);
        sendBtn.addActionListener(e -> publishSingle());
        burstBtn.addActionListener(e -> publishBurst());
        btnRow.add(burstBtn);
        btnRow.add(sendBtn);

        gbc.gridx = 1; gbc.gridy = 3;
        formPanel.add(btnRow, gbc);

        JPanel topContainer = new JPanel(new BorderLayout(6, 6));
        topContainer.setBorder(BorderFactory.createEmptyBorder(8, 10, 0, 10));
        topContainer.add(connPanel, BorderLayout.NORTH);
        topContainer.add(formPanel, BorderLayout.CENTER);
        add(topContainer, BorderLayout.NORTH);

        // Log area
        logArea.setEditable(false);
        logArea.setFont(new Font("Monospaced", Font.PLAIN, 12));
        JScrollPane logScroll = new JScrollPane(logArea);
        logScroll.setBorder(BorderFactory.createTitledBorder("Publish Log"));
        add(logScroll, BorderLayout.CENTER);
    }

    private void toggleConnect() {
        if (client != null && client.isConnected()) {
            client.disconnect();
            connectBtn.setText("Connect");
            sendBtn.setEnabled(false);
            burstBtn.setEnabled(false);
            return;
        }
        try {
            String host = hostField.getText().trim();
            int port = Integer.parseInt(portField.getText().trim());
            String id = clientIdField.getText().trim();
            client = new MessageFlowClient(id, host, port);
            client.setStatusListener(this::appendLog);
            client.connect();
            connectBtn.setText("Disconnect");
            sendBtn.setEnabled(true);
            burstBtn.setEnabled(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Connection failed: " + ex.getMessage(),
                    "Error", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void publishSingle() {
        try {
            RoutingMode mode = (RoutingMode) modeCombo.getSelectedItem();
            String key = routingKeyField.getText().trim();
            String payload = payloadArea.getText();
            MessagePacket pkt = client.publish(mode, key, payload);
            appendLog(String.format("SENT [%s] key=%s id=%s clock=%d",
                    mode, key, pkt.getMessageId().substring(0, 8), pkt.getLamportClock()));
        } catch (IOException ex) {
            appendLog("Publish error: " + ex.getMessage());
        }
    }

    private void publishBurst() {
        RoutingMode mode = (RoutingMode) modeCombo.getSelectedItem();
        String key = routingKeyField.getText().trim();
        String basePayload = payloadArea.getText().trim();
        new Thread(() -> {
            for (int i = 1; i <= 10; i++) {
                try {
                    String payload = basePayload + " [#" + i + "]";
                    MessagePacket pkt = client.publish(mode, key, payload);
                    appendLog(String.format("BURST #%d [%s] key=%s clock=%d",
                            i, mode, key, pkt.getLamportClock()));
                    Thread.sleep(150);
                } catch (Exception ex) {
                    appendLog("Burst error: " + ex.getMessage());
                    break;
                }
            }
        }).start();
    }

    private void appendLog(String msg) {
        SwingUtilities.invokeLater(() -> {
            logArea.append("[" + timeFormat.format(new Date()) + "] " + msg + "\n");
            logArea.setCaretPosition(logArea.getDocument().getLength());
        });
    }

    public static void main(String[] args) {
        String host = args.length >= 1 ? args[0] : "127.0.0.1";
        int port = args.length >= 2 ? Integer.parseInt(args[1]) : 9001;
        SwingUtilities.invokeLater(() -> new ProducerApp(host, port).setVisible(true));
    }
}
