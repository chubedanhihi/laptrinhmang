package com.messageflow.client;

import com.messageflow.broker.BrokerServer;
import com.messageflow.model.MessagePacket;
import com.messageflow.ui.UiTheme;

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
import javax.swing.border.CompoundBorder;
import javax.swing.border.EmptyBorder;
import javax.swing.border.LineBorder;
import javax.swing.border.MatteBorder;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.FlowLayout;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.UUID;

/**
 * Giao diện Java Swing hiện đại cho Consumer (bên đăng ký & nhận tin nhắn Push).
 */
public class ConsumerUI extends JFrame {
    private final JLabel statusBadge = UiTheme.createStatusBadge("● DISCONNECTED", UiTheme.SLATE);
    private final JTextField hostField = new JTextField("127.0.0.1", 8);
    private final JTextField portField = new JTextField(String.valueOf(BrokerServer.DEFAULT_PORT), 5);
    private final JTextField idField = new JTextField("consumer-" + UUID.randomUUID().toString().substring(0, 4), 10);
    private final JButton connectBtn = UiTheme.createButton("Connect", UiTheme.PRIMARY, UiTheme.PRIMARY_HOVER);

    private final JComboBox<MessagePacket.Mode> modeCombo = new JComboBox<>(MessagePacket.Mode.values());
    private final JTextField keyField = new JTextField("news", 14);
    private final JButton subBtn = UiTheme.createButton("Subscribe", UiTheme.SUCCESS, UiTheme.SUCCESS_DARK);
    private final JCheckBox autoAckCheck = new JCheckBox("Auto-ACK", true);
    private final JButton manualAckBtn = UiTheme.createButton("Gửi ACK thủ công", UiTheme.AMBER, new Color(217, 119, 6));

    private final DefaultTableModel msgModel = new DefaultTableModel(
            new String[]{"Thời gian", "Chế độ", "Topic / Queue", "ID", "Nội dung", "Trạng thái ACK"}, 0) {
        @Override
        public boolean isCellEditable(int row, int column) {
            return false;
        }
    };
    private final JTable msgTable = new JTable(msgModel);
    private final JLabel footerStatus = new JLabel("Sẵn sàng kết nối tới Broker...");
    private final SimpleDateFormat timeFormat = new SimpleDateFormat("HH:mm:ss");

    private MessageClient client;

    public ConsumerUI() {
        UiTheme.init();
        setTitle("MessageFlow - Consumer");
        setSize(860, 560);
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
                "MessageFlow Consumer",
                "Đăng ký nhận tin Push thời gian thực & kiểm soát ACK",
                statusBadge), BorderLayout.NORTH);

        // Content
        JPanel content = new JPanel(new BorderLayout(0, 12));
        content.setBackground(UiTheme.BG_CANVAS);
        content.setBorder(new EmptyBorder(14, 16, 12, 16));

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

        // Subscription & ACK Card
        modeCombo.setFont(UiTheme.FONT_REGULAR);
        UiTheme.styleTextField(keyField);
        autoAckCheck.setFont(UiTheme.FONT_BOLD);
        autoAckCheck.setForeground(UiTheme.TEXT_PRIMARY);
        autoAckCheck.setOpaque(false);

        JPanel subLeft = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 2));
        subLeft.setOpaque(false);
        subLeft.add(createLabel("Chế độ:"));
        subLeft.add(modeCombo);
        subLeft.add(createLabel("Topic / Queue:"));
        subLeft.add(keyField);
        subBtn.setEnabled(false);
        subBtn.addActionListener(e -> subscribe());
        subLeft.add(subBtn);

        JPanel subRight = new JPanel(new FlowLayout(FlowLayout.RIGHT, 8, 2));
        subRight.setOpaque(false);
        autoAckCheck.addActionListener(e -> {
            if (client != null) {
                client.setAutoAck(autoAckCheck.isSelected());
            }
        });
        subRight.add(autoAckCheck);
        manualAckBtn.setEnabled(false);
        manualAckBtn.addActionListener(e -> sendManualAck());
        subRight.add(manualAckBtn);

        JPanel subRow = new JPanel(new BorderLayout(8, 0));
        subRow.setOpaque(false);
        subRow.add(subLeft, BorderLayout.CENTER);
        subRow.add(subRight, BorderLayout.EAST);

        JPanel subCard = UiTheme.createCard("Đăng ký nhận tin & Điều khiển ACK", subRow);

        JPanel topStack = new JPanel(new BorderLayout(0, 12));
        topStack.setOpaque(false);
        topStack.add(connCard, BorderLayout.NORTH);
        topStack.add(subCard, BorderLayout.CENTER);
        content.add(topStack, BorderLayout.NORTH);

        // Messages Table Card
        UiTheme.styleTable(msgTable);
        msgTable.getColumnModel().getColumn(5).setCellRenderer(new DefaultTableCellRenderer() {
            @Override
            public Component getTableCellRendererComponent(
                    JTable tbl, Object value, boolean isSelected, boolean hasFocus, int row, int col) {
                Component c = super.getTableCellRendererComponent(tbl, value, isSelected, hasFocus, row, col);
                String text = value != null ? value.toString() : "";
                setFont(UiTheme.FONT_BOLD);
                setBorder(new EmptyBorder(0, 8, 0, 8));
                if (!isSelected) {
                    c.setBackground(row % 2 == 0 ? Color.WHITE : new Color(248, 250, 252));
                    if ("AUTO_ACK".equals(text)) {
                        c.setForeground(UiTheme.SUCCESS_DARK);
                    } else if ("CHỜ_ACK".equals(text)) {
                        c.setForeground(new Color(217, 119, 6));
                    } else {
                        c.setForeground(UiTheme.PRIMARY);
                    }
                }
                return c;
            }
        });

        JPanel tableHeader = new JPanel(new BorderLayout());
        tableHeader.setOpaque(false);
        JLabel tableTitle = new JLabel("Danh sách tin nhắn nhận được (Push)");
        tableTitle.setFont(UiTheme.FONT_SECTION);
        tableTitle.setForeground(UiTheme.TEXT_PRIMARY);
        JButton clearTableBtn = UiTheme.createButton("Clear Table", UiTheme.SLATE, UiTheme.BG_HEADER);
        clearTableBtn.addActionListener(e -> msgModel.setRowCount(0));
        tableHeader.add(tableTitle, BorderLayout.WEST);
        tableHeader.add(clearTableBtn, BorderLayout.EAST);

        JScrollPane tableScroll = new JScrollPane(msgTable);
        tableScroll.setBorder(new LineBorder(UiTheme.BORDER_LIGHT, 1));
        tableScroll.getViewport().setBackground(Color.WHITE);

        JPanel tableCard = new JPanel(new BorderLayout(0, 8));
        tableCard.setBackground(UiTheme.BG_CARD);
        tableCard.setBorder(new CompoundBorder(
                new LineBorder(UiTheme.BORDER_LIGHT, 1),
                new EmptyBorder(10, 12, 10, 12)));
        tableCard.add(tableHeader, BorderLayout.NORTH);
        tableCard.add(tableScroll, BorderLayout.CENTER);
        content.add(tableCard, BorderLayout.CENTER);

        root.add(content, BorderLayout.CENTER);

        // Footer status bar
        JPanel footer = new JPanel(new BorderLayout());
        footer.setBackground(Color.WHITE);
        footer.setBorder(new CompoundBorder(
                new MatteBorder(1, 0, 0, 0, UiTheme.BORDER_LIGHT),
                new EmptyBorder(6, 16, 6, 16)));
        footerStatus.setFont(UiTheme.FONT_SUBTITLE);
        footerStatus.setForeground(UiTheme.TEXT_MUTED);
        footer.add(footerStatus, BorderLayout.WEST);
        root.add(footer, BorderLayout.SOUTH);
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
            subBtn.setEnabled(false);
            manualAckBtn.setEnabled(false);
            return;
        }
        try {
            client = new MessageClient(
                    idField.getText().trim(),
                    hostField.getText().trim(),
                    Integer.parseInt(portField.getText().trim()));
            client.setAutoAck(autoAckCheck.isSelected());
            client.setOnStatus(s -> SwingUtilities.invokeLater(() -> footerStatus.setText(s)));
            client.setOnMessage(this::onMessageReceived);
            client.connect();

            connectBtn.setText("Disconnect");
            connectBtn.setBackground(UiTheme.DANGER);
            statusBadge.setText("● CONNECTED");
            statusBadge.setBackground(UiTheme.SUCCESS);
            subBtn.setEnabled(true);
            manualAckBtn.setEnabled(true);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Không thể kết nối: " + ex.getMessage(),
                    "Lỗi", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void subscribe() {
        try {
            MessagePacket.Mode mode = (MessagePacket.Mode) modeCombo.getSelectedItem();
            String key = keyField.getText().trim();
            client.subscribe(mode, key);
        } catch (Exception ex) {
            JOptionPane.showMessageDialog(this, "Lỗi đăng ký: " + ex.getMessage(),
                    "Lỗi", JOptionPane.ERROR_MESSAGE);
        }
    }

    private void onMessageReceived(MessagePacket pkt) {
        boolean isAuto = client != null && client.isAutoAck();
        SwingUtilities.invokeLater(() -> msgModel.addRow(new Object[]{
                timeFormat.format(new Date(pkt.getTimestamp())),
                pkt.getMode().name(),
                pkt.getKey(),
                pkt.getMessageId(),
                pkt.getPayload(),
                isAuto ? "AUTO_ACK" : "CHỜ_ACK"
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
        String msgId = (String) msgModel.getValueAt(row, 3);
        try {
            client.ack(msgId);
            msgModel.setValueAt("ĐÃ_ACK", row, 5);
        } catch (Exception ex) {
            footerStatus.setText("Lỗi gửi ACK: " + ex.getMessage());
        }
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> new ConsumerUI().setVisible(true));
    }
}
