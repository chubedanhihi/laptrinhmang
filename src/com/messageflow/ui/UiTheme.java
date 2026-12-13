package com.messageflow.ui;

import javax.swing.BorderFactory;
import javax.swing.JButton;
import javax.swing.JComponent;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTable;
import javax.swing.JTextArea;
import javax.swing.JTextField;
import javax.swing.SwingConstants;
import javax.swing.UIManager;
import javax.swing.border.CompoundBorder;
import javax.swing.border.EmptyBorder;
import javax.swing.border.LineBorder;
import javax.swing.border.MatteBorder;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.JTableHeader;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Cursor;
import java.awt.Dimension;
import java.awt.Font;
import java.awt.event.MouseAdapter;
import java.awt.event.MouseEvent;

/**
 * Bộ giao diện hiện đại (Modern Flat Theme) dùng chung cho BrokerUI, ProducerUI và ConsumerUI.
 */
public final class UiTheme {
    public static final Color BG_CANVAS = new Color(241, 245, 249);       // #F1F5F9
    public static final Color BG_CARD = Color.WHITE;
    public static final Color BG_HEADER = new Color(15, 23, 42);          // #0F172A
    public static final Color BG_CONSOLE = new Color(15, 23, 42);         // #0F172A
    public static final Color BORDER_LIGHT = new Color(226, 232, 240);    // #E2E8F0

    public static final Color TEXT_PRIMARY = new Color(15, 23, 42);
    public static final Color TEXT_MUTED = new Color(100, 116, 139);
    public static final Color TEXT_CONSOLE = new Color(226, 232, 240);

    public static final Color PRIMARY = new Color(37, 99, 235);           // #2563EB
    public static final Color PRIMARY_HOVER = new Color(29, 78, 216);
    public static final Color SUCCESS = new Color(16, 185, 129);          // #10B981
    public static final Color SUCCESS_DARK = new Color(5, 150, 105);
    public static final Color DANGER = new Color(239, 68, 68);            // #EF4444
    public static final Color DANGER_DARK = new Color(220, 38, 38);
    public static final Color INDIGO = new Color(99, 102, 241);           // #6366F1
    public static final Color AMBER = new Color(245, 158, 11);            // #F59E0B
    public static final Color SLATE = new Color(71, 85, 105);             // #475569

    public static final Font FONT_TITLE = new Font("Segoe UI", Font.BOLD, 18);
    public static final Font FONT_SUBTITLE = new Font("Segoe UI", Font.PLAIN, 12);
    public static final Font FONT_SECTION = new Font("Segoe UI", Font.BOLD, 13);
    public static final Font FONT_REGULAR = new Font("Segoe UI", Font.PLAIN, 13);
    public static final Font FONT_BOLD = new Font("Segoe UI", Font.BOLD, 13);
    public static final Font FONT_STAT_VALUE = new Font("Segoe UI", Font.BOLD, 24);
    public static final Font FONT_MONO = new Font("Consolas", Font.PLAIN, 12);

    private UiTheme() {
    }

    public static void init() {
        try {
            UIManager.setLookAndFeel(UIManager.getCrossPlatformLookAndFeelClassName());
        } catch (Exception ignored) {
        }
    }

    public static JPanel createHeader(String title, String subtitle, JComponent rightComponent) {
        JPanel header = new JPanel(new BorderLayout(12, 0));
        header.setBackground(BG_HEADER);
        header.setBorder(new EmptyBorder(14, 18, 14, 18));

        JPanel left = new JPanel(new BorderLayout(0, 2));
        left.setOpaque(false);

        JLabel titleLbl = new JLabel(title);
        titleLbl.setFont(FONT_TITLE);
        titleLbl.setForeground(Color.WHITE);

        JLabel subLbl = new JLabel(subtitle);
        subLbl.setFont(FONT_SUBTITLE);
        subLbl.setForeground(new Color(148, 163, 184));

        left.add(titleLbl, BorderLayout.NORTH);
        left.add(subLbl, BorderLayout.SOUTH);

        header.add(left, BorderLayout.WEST);
        if (rightComponent != null) {
            rightComponent.setOpaque(false);
            header.add(rightComponent, BorderLayout.EAST);
        }
        return header;
    }

    public static JLabel createStatusBadge(String text, Color bgColor) {
        JLabel badge = new JLabel(text);
        badge.setFont(new Font("Segoe UI", Font.BOLD, 12));
        badge.setForeground(Color.WHITE);
        badge.setBackground(bgColor);
        badge.setOpaque(true);
        badge.setBorder(new EmptyBorder(5, 12, 5, 12));
        return badge;
    }

    public static JButton createButton(String text, Color bg, Color hoverBg) {
        JButton btn = new JButton(text);
        btn.setFont(FONT_BOLD);
        btn.setForeground(Color.WHITE);
        btn.setBackground(bg);
        btn.setOpaque(true);
        btn.setBorderPainted(false);
        btn.setFocusPainted(false);
        btn.setCursor(Cursor.getPredefinedCursor(Cursor.HAND_CURSOR));
        btn.setBorder(new EmptyBorder(7, 14, 7, 14));

        btn.addMouseListener(new MouseAdapter() {
            @Override
            public void mouseEntered(MouseEvent e) {
                if (btn.isEnabled()) {
                    btn.setBackground(hoverBg);
                }
            }

            @Override
            public void mouseExited(MouseEvent e) {
                btn.setBackground(bg);
            }
        });
        return btn;
    }

    public static JPanel createCard(String title, JComponent content) {
        JPanel card = new JPanel(new BorderLayout(0, 8));
        card.setBackground(BG_CARD);
        card.setBorder(new CompoundBorder(
                new LineBorder(BORDER_LIGHT, 1),
                new EmptyBorder(10, 12, 10, 12)));

        if (title != null && !title.isEmpty()) {
            JLabel lbl = new JLabel(title);
            lbl.setFont(FONT_SECTION);
            lbl.setForeground(TEXT_PRIMARY);
            card.add(lbl, BorderLayout.NORTH);
        }
        card.add(content, BorderLayout.CENTER);
        return card;
    }

    public static JPanel createStatCard(String label, JLabel valueLabel, Color accentColor) {
        JPanel card = new JPanel(new BorderLayout(0, 4));
        card.setBackground(BG_CARD);
        card.setBorder(new CompoundBorder(
                new CompoundBorder(
                        new LineBorder(BORDER_LIGHT, 1),
                        new MatteBorder(4, 0, 0, 0, accentColor)),
                new EmptyBorder(10, 12, 10, 12)));

        JLabel title = new JLabel(label, SwingConstants.LEFT);
        title.setFont(new Font("Segoe UI", Font.BOLD, 11));
        title.setForeground(TEXT_MUTED);

        valueLabel.setFont(FONT_STAT_VALUE);
        valueLabel.setForeground(TEXT_PRIMARY);
        valueLabel.setHorizontalAlignment(SwingConstants.LEFT);

        card.add(title, BorderLayout.NORTH);
        card.add(valueLabel, BorderLayout.CENTER);
        return card;
    }

    public static void styleTextField(JTextField field) {
        field.setFont(FONT_REGULAR);
        field.setForeground(TEXT_PRIMARY);
        field.setBackground(Color.WHITE);
        field.setBorder(new CompoundBorder(
                new LineBorder(new Color(203, 213, 225), 1),
                new EmptyBorder(5, 8, 5, 8)));
    }

    public static void styleTable(JTable table) {
        table.setFont(FONT_REGULAR);
        table.setRowHeight(28);
        table.setShowVerticalLines(false);
        table.setGridColor(BORDER_LIGHT);
        table.setSelectionBackground(new Color(219, 234, 254));
        table.setSelectionForeground(TEXT_PRIMARY);
        table.setIntercellSpacing(new Dimension(0, 1));

        JTableHeader header = table.getTableHeader();
        header.setFont(FONT_BOLD);
        header.setBackground(new Color(248, 250, 252));
        header.setForeground(SLATE);
        header.setPreferredSize(new Dimension(0, 32));
        header.setBorder(new MatteBorder(0, 0, 1, 0, BORDER_LIGHT));

        table.setDefaultRenderer(Object.class, new DefaultTableCellRenderer() {
            @Override
            public Component getTableCellRendererComponent(
                    JTable tbl, Object value, boolean isSelected, boolean hasFocus, int row, int col) {
                Component c = super.getTableCellRendererComponent(tbl, value, isSelected, hasFocus, row, col);
                if (!isSelected) {
                    c.setBackground(row % 2 == 0 ? Color.WHITE : new Color(248, 250, 252));
                    c.setForeground(TEXT_PRIMARY);
                }
                setBorder(new EmptyBorder(0, 8, 0, 8));
                return c;
            }
        });
    }

    public static JScrollPane styleConsoleArea(JTextArea area) {
        area.setEditable(false);
        area.setFont(FONT_MONO);
        area.setBackground(BG_CONSOLE);
        area.setForeground(TEXT_CONSOLE);
        area.setCaretColor(Color.WHITE);
        area.setBorder(new EmptyBorder(8, 10, 8, 10));
        JScrollPane scroll = new JScrollPane(area);
        scroll.setBorder(new LineBorder(BORDER_LIGHT, 1));
        return scroll;
    }
}
