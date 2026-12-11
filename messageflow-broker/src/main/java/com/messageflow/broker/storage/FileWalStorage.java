package com.messageflow.broker.storage;

import com.messageflow.common.protocol.CommandType;
import com.messageflow.common.protocol.MessagePacket;
import com.messageflow.common.protocol.RoutingMode;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Write-Ahead Log (WAL) lưu trữ thông điệp ra file trên đĩa cứng.
 * Giúp khôi phục các thông điệp chưa được ACK khi Broker khởi động lại.
 */
public class FileWalStorage {
    private final File walFile;
    private final File ackFile;
    private final Object lock = new Object();

    public FileWalStorage(String dataDir) {
        File dir = new File(dataDir);
        if (!dir.exists()) {
            dir.mkdirs();
        }
        this.walFile = new File(dir, "messages.wal");
        this.ackFile = new File(dir, "acked.wal");
    }

    public void appendMessage(MessagePacket packet) {
        if (packet == null) {
            return;
        }
        String encodedPayload = Base64.getEncoder().encodeToString(
                packet.getPayload() != null ? packet.getPayload() : new byte[0]);
        String line = String.join("|",
                safe(packet.getMessageId()),
                String.valueOf(packet.getLamportClock()),
                String.valueOf(packet.getTimestamp()),
                packet.getRoutingMode().name(),
                safe(packet.getRoutingKey()),
                safe(packet.getSenderId()),
                encodedPayload);

        synchronized (lock) {
            try (BufferedWriter writer = new BufferedWriter(
                    new OutputStreamWriter(new FileOutputStream(walFile, true), StandardCharsets.UTF_8))) {
                writer.write(line);
                writer.newLine();
                writer.flush();
            } catch (IOException e) {
                System.err.println("[WAL] Error writing message: " + e.getMessage());
            }
        }
    }

    public void markAcked(String messageId) {
        if (messageId == null || messageId.isEmpty()) {
            return;
        }
        synchronized (lock) {
            try (BufferedWriter writer = new BufferedWriter(
                    new OutputStreamWriter(new FileOutputStream(ackFile, true), StandardCharsets.UTF_8))) {
                writer.write(messageId);
                writer.newLine();
                writer.flush();
            } catch (IOException e) {
                System.err.println("[WAL] Error writing ACK: " + e.getMessage());
            }
        }
    }

    public List<MessagePacket> loadUnackedQueueMessages() {
        List<MessagePacket> result = new ArrayList<>();
        synchronized (lock) {
            Set<String> ackedIds = loadAckedIds();
            if (!walFile.exists()) {
                return result;
            }
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(new FileInputStream(walFile), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    MessagePacket packet = parseLine(line);
                    if (packet != null
                            && packet.getRoutingMode() == RoutingMode.QUEUE
                            && !ackedIds.contains(packet.getMessageId())) {
                        result.add(packet);
                    }
                }
            } catch (IOException e) {
                System.err.println("[WAL] Error loading WAL: " + e.getMessage());
            }
        }
        return result;
    }

    private Set<String> loadAckedIds() {
        Set<String> acked = new HashSet<>();
        if (!ackFile.exists()) {
            return acked;
        }
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(new FileInputStream(ackFile), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                String trimmed = line.trim();
                if (!trimmed.isEmpty()) {
                    acked.add(trimmed);
                }
            }
        } catch (IOException e) {
            System.err.println("[WAL] Error loading acked IDs: " + e.getMessage());
        }
        return acked;
    }

    private MessagePacket parseLine(String line) {
        String[] parts = line.split("\\|", -1);
        if (parts.length < 7) {
            return null;
        }
        try {
            MessagePacket packet = new MessagePacket();
            packet.setCommand(CommandType.PUBLISH);
            packet.setMessageId(parts[0]);
            packet.setLamportClock(Long.parseLong(parts[1]));
            packet.setTimestamp(Long.parseLong(parts[2]));
            packet.setRoutingMode(RoutingMode.valueOf(parts[3]));
            packet.setRoutingKey(parts[4]);
            packet.setSenderId(parts[5]);
            packet.setPayload(Base64.getDecoder().decode(parts[6]));
            return packet;
        } catch (Exception e) {
            return null;
        }
    }

    private static String safe(String s) {
        return s == null ? "" : s.replace("|", "_").replace("\n", "").replace("\r", "");
    }
}
