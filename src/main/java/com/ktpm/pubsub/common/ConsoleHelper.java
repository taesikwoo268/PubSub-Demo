package com.ktpm.pubsub.common;

import java.io.PrintStream;
import java.nio.charset.StandardCharsets;

/**
 * Tiện ích cấu hình console UTF-8 (hiển thị tiếng Việt chuẩn trên Windows)
 * và thiết lập mức log gọn gàng cho SLF4J Simple.
 */
public final class ConsoleHelper {
    private ConsoleHelper() {
    }

    public static void init() {
        // Giảm bớt log thừa của thư viện bên thứ ba để output dễ đọc
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "warn");
        try {
            System.setOut(new PrintStream(System.out, true, StandardCharsets.UTF_8));
            System.setErr(new PrintStream(System.err, true, StandardCharsets.UTF_8));
        } catch (Exception ignored) {
            // Giữ nguyên stream mặc định nếu không đổi được
        }
    }
}
