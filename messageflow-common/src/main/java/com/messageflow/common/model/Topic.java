package com.messageflow.common.model;

import java.io.Serializable;
import java.util.regex.Pattern;

/**
 * Mô hình Topic hỗ trợ định tuyến phân cấp và ký tự đại diện (* và #).
 * - '*' khớp đúng 1 phân đoạn (ví dụ: order.* khớp order.created, không khớp order.item.added)
 * - '#' khớp 0 hoặc nhiều phân đoạn (ví dụ: order.# khớp order.created và order.item.added)
 */
public class Topic implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String pattern;
    private final Pattern compiledRegex;

    public Topic(String pattern) {
        this.pattern = pattern != null ? pattern.trim() : "";
        this.compiledRegex = compilePattern(this.pattern);
    }

    public String getPattern() {
        return pattern;
    }

    public boolean matches(String routingKey) {
        if (routingKey == null) {
            return false;
        }
        if (pattern.equals(routingKey)) {
            return true;
        }
        return compiledRegex.matcher(routingKey).matches();
    }

    public static boolean matches(String pattern, String routingKey) {
        return new Topic(pattern).matches(routingKey);
    }

    private static Pattern compilePattern(String pattern) {
        if (pattern.isEmpty()) {
            return Pattern.compile("^$");
        }
        String[] segments = pattern.split("\\.", -1);
        StringBuilder regex = new StringBuilder("^");
        for (int i = 0; i < segments.length; i++) {
            String seg = segments[i];
            if (i > 0) {
                if ("#".equals(seg)) {
                    regex.append("(?:\\..*)?");
                    continue;
                }
                regex.append("\\.");
            }
            if ("*".equals(seg)) {
                regex.append("[^.]+");
            } else if ("#".equals(seg)) {
                regex.append(".*");
            } else {
                regex.append(Pattern.quote(seg));
            }
        }
        regex.append("$");
        return Pattern.compile(regex.toString());
    }

    @Override
    public String toString() {
        return pattern;
    }
}
