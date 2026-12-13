package com.messageflow.client;

import com.messageflow.broker.BrokerServer;
import com.messageflow.model.MessagePacket;
import com.messageflow.ui.UiTheme;

import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import javax.swing.border.CompoundBorder;
import javax.swing.border.EmptyBorder;
import javax.swing.border.LineBorder;
import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.awt.GridBagConstraints;
import java.awt.GridBagLayout;
import java.awt.Insets;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.UUID;

/**
 * Giao diện Java Swing hiện đại cho Producer (bên gửi tin nhắn).
 */
public class ProducerUI extends JFrame {
    private final JLabel statusBadge = UiTheme.createStatusBadge("● DISCONNECTED", UiTheme.SLATE);
    private final JTextField hostField = new JTextField("127.0.0.1", 8);
    private final JTextField portField = new JTextField(String.valueOf(BrokerServer.DEFAULT_PORT), 5);
    private final JTextField idField = new JTextField("producer-" + UUID.randomUUID().toString().substring(0, 4), 10);
    private final JButton connectBtn = UiTheme.createButton("Connect", UiTheme.PRIMARY, UiTheme.PRIMARY_HOVER);

    private final JComboBox<MessagePacket.Mode> modeCombo = new JComboBox<>(MessagePacket.Mode.values());
    private final JTextField keyField = new JTextField("news", 16);
    private final JTextField payloadField = new JTextField("Xin chao MessageFlow!", 28);
    private final JButton sendBtn = UiTheme.createButton("Publish Message", UiTheme.PRIMARY, UiTheme.PRIMARY_HOVER);
    private final JButton burstBtn = UiTheme.createButton("Gửi nhanh 6 tin", UiTheme.INDIGO, new java.awt.Color(79, 70, 229));

    private final JTextArea logArea = new JTextArea();
    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");
    private MessageClient client;

    public ProducerUI() {
        UiTheme.init();
        setTitle("MessageFlow - Producer");
        setSize(760, 540);
        setLocationRelativeTo(null);
        setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        initUI();
    }

    private void initUI() {
        JPanel root = new JPanel(new BorderLayout(0, 0));
        root.setBackground(UiTheme.BG_CANVAS);
        setContentPane(root);

        // Header
        root.add(UiTheme.createHeader(
                "MessageFlow Producer",
                "Gửi thông điệp tới Broker theo chế độ TOPIC hoặc QUEUE",
                statusBadge), BorderLayout.NORTH);

        // Main Content
        JPanel content = new JPanel(new BorderLayout(0, 12));
        content.setBackground(UiTheme.BG_CANVAS);
        content.setBorder(new EmptyBorder(14, 16, 16, 16));

        // Connection Card
        UiTheme.styleTextField(hostField);
        UiTheme.styleTextField(portField);
        UiTheme.styleTextField(idField);

        JPanel connFields = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 2));
        connFields.setOpaque(false);
        connFields.add(createLabel("Host:"));
        connFields.add(hostField);
        connFields.add(createLabel("Port:"));
        connFields.add(portField);
        connFields.add(createLabel("Client ID:"));
        connFields.add(idField);

        JPanel connRow = new JPanel(new BorderLayout(8, 0));
        connRow.setOpaque(false);
        connRow.add(connFields, BorderLayout.CENTER);
        connRow.add(connectBtn, BorderLayout.EAST);
        connectBtn.addActionListener(e -> toggleConnect());

        JPanel connCard = UiTheme.createCard("Kết nối Broker", connRow);

        // Publish Card
        modeCombo.setFont(UiTheme.FONT_REGULAR);
        UiTheme.styleTextField(keyField);
        UiTheme.styleTextField(payloadField);

        JPanel formGrid = new JPanel(new GridBagLayout());
        formGrid.setOpaque(false);
        GridBagConstraints gbc = new GridBagConstraints();
        gbc.insets = new Insets(5, 4, 5, 8);
        gbc.anchor = GridBagConstraints.WEST;
        gbc.fill = GridBagConstraints.HORIZONTAL;

        gbc.gridx = 0; gbc.gridy = 0; gbc.weightx = 0;
        formGrid.add(createLabel("Chế độ:"), gbc);
        gbc.gridx = 1; gbc.weightx = 0.25;
        formGrid.add(modeCombo, gbc);
        gbc.gridx = 2; gbc.weightx = 0;
        formGrid.add(createLabel("Topic / Queue:"), gbc);
        gbc.gridx = 3; gbc.weightx = 0.75;
        formGrid.add(keyField, gbc);

        gbc.gridx = 0; gbc.gridy = 1; gbc.weightx = 0;
        formGrid.add(createLabel("Nội dung:"), gbc);
        gbc.gridx = 1; gbc.gridwidth = 3; gbc.weightx = 1.0;
        formGrid.add(payloadField, gbc);

        JPanel btnRow = new JPanel(new FlowLayout(FlowLayout.RIGHT, 8, 2));
        btnRow.setOpaque(false);
        sendBtn.setEnabled(false);
        burstBtn.setEnabled(false);
        sendBtn.addActionListener(e -> publishOne());
        burstBtn.addActionListener(e -> publishBurst());
        btnRow.add(burstBtn);
        btnRow.add(sendBtn);

        gbc.gridx = 0; gbc.gridy = 2; gbc.gridwidth = 4;
        formGrid.add(btnRow, gbc);

        JPanel publishCard = UiTheme.createCard("Gửi thông điệp", formGrid);

        JPanel topStack = new JPanel(new BorderLayout(0, 12));
        topStack.setOpaque(false);
        topStack.add(connCard, BorderLayout.NORTH);
        topStack.add(publishCard, BorderLayout.CENTER);
        content.add(topStack, BorderLayout.NORTH);

        // Dark Console Log Card
        JPanel logHeader = new JPanel(new BorderLayout());
        logHeader.setOpaque(false);
        JLabel logTitle = new JLabel("Lịch sử gửi tin");
        logTitle.setFont(UiTheme.FONT_SECTION);
        logTitle.setForeground(UiTheme.TEXT_PRIMARY);
        JButton clearBtn = UiTheme.createButton("Clear", UiTheme.SLATE, UiTheme.BG_HEADER);
        clearBtn.addActionListener(e -> logArea.setText(""));
        logHeader.add(logTitle, BorderLayout.WEST);
        logHeader.add(clearBtn, BorderLayout.EAST);

        JPanel logCard = new JPanel(new BorderLayout(0, 8));
        logCard.setBackground(UiTheme.BG_CARD);
        logCard.setBorder(new CompoundBorder(
                new LineBorder(UiTheme.BORDER_LIGHT, 1),
                new EmptyBorder(10, 12, 10, 12)));
        logCard.add(logHeader, BorderLayout.NORTH);
        logCard.add(UiTheme.styleConsoleArea(logArea), BorderLayout.CENTER);

        content.add(logCard, BorderLayout.CENTER);
        root.add(content, BorderLayout.CENTER);
    }

    private JLabel createLabel(String text) {
        JLabel lbl = new JLabel(text);
        lbl.setFont(UiTheme.FONT_BOLD);
        lbl.setForeground(UiTheme.SLATE);
        return lbl;
    }

    private void toggleConnect() {
        if (client != null && client.isConnected()) {
            client.disconnect();
            connectBtn.setText("Connect");
            connectBtn.setBackground(UiTheme.PRIMARY);
            statusBadge.setText("● DISCONNECTED");
            statusBadge.setBackground(UiTheme.SLATE);
            sendBtn.setEnabled(false);
            burstBtn.setEnabled(false);
            return;
        }
        try {
            client = new MessageClient(
                    idField.getText().trim(),
                    hostField.getText().trim(),
                    Integer.parseInt(portField.getText().trim()));
            client.setOnStatus(this::appendLog);
            client.connect();

            connectBtn.setText("Disconnect");
            connectBtn.setBackground(UiTheme.DANGER);
            statusBadge.setText("● CONNECTED");
            statusBadge.setBackground(UiTheme.SUCCESS);
            sendBtn.setEnabled(true);
            burstBtn.setEnabled(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Không thể kết nối: " + ex.getMessage(),
                    "Lỗi", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void publishOne() {
        try {
            MessagePacket.Mode mode = (MessagePacket.Mode) modeCombo.getSelectedItem();
            String key = keyField.getText().trim();
            String payload = payloadField.getText();
            MessagePacket pkt = client.publish(mode, key, payload);
            appendLog("SENT [" + mode + "] " + key + " (id=" + pkt.getMessageId() + ") -> " + payload);
        } catch (Exception ex) {
            appendLog("Lỗi gửi: " + ex.getMessage());
        }
    }

    private void publishBurst() {
        MessagePacket.Mode mode = (MessagePacket.Mode) modeCombo.getSelectedItem();
        String key = keyField.getText().trim();
        String base = payloadField.getText().trim();
        new Thread(() -> {
            for (int i = 1; i <= 6; i++) {
                try {
                    String content = base + " #" + i;
                    MessagePacket pkt = client.publish(mode, key, content);
                    appendLog("BURST #" + i + " [" + mode + "] " + key + " (id=" + pkt.getMessageId() + ")");
                    Thread.sleep(150);
                } catch (Exception ex) {
                    appendLog("Lỗi gửi: " + ex.getMessage());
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
        SwingUtilities.invokeLater(() -> new ProducerUI().setVisible(true));
    }
}
