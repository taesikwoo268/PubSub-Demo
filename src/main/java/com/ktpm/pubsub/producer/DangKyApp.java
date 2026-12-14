package com.ktpm.pubsub.producer;

import com.ktpm.pubsub.common.ConsoleHelper;
import com.ktpm.pubsub.common.RabbitConfig;
import com.ktpm.pubsub.common.RegistrationMessage;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Scanner;

/**
 * Chương trình 1: Đăng ký môn học (Publisher).
 * - Gửi thông báo lên Fanout Exchange (ex.course.registration) ở chế độ persistent (deliveryMode = 2).
 * - Lưu lịch sử các thông báo đã gửi để có thể gửi lại thông báo cũ (giữ nguyên messageId) phục vụ kiểm thử Câu 5.
 *
 * Chế độ chạy:
 *   - Không tham số: Mở menu tương tác CLI.
 *   - --send <maSV> <maMon> <soTinChi> [messageId] : Gửi 1 thông báo đăng ký.
 *   - --send-batch-5 <maSV>                        : Gửi nhanh 5 môn mẫu cho 1 sinh viên (test Câu 3).
 *   - --resend <messageId>                         : Gửi lại thông báo cũ theo messageId (test Câu 5).
 *   - --resend-last                                : Gửi lại thông báo gần nhất (test Câu 5).
 *   - --list                                       : In danh sách thông báo đã gửi.
 *   - --clear-history                              : Xóa lịch sử thông báo đã gửi.
 */
public class DangKyApp {
    private static final Path HISTORY_FILE = Paths.get("data", "sent_messages.jsonl");

    public static void main(String[] args) throws Exception {
        ConsoleHelper.init();

        if (args.length > 0 && "--clear-history".equals(args[0])) {
            Files.deleteIfExists(HISTORY_FILE);
            System.out.println("[ĐĂNG KÝ] Đã xóa lịch sử thông báo cũ.");
            return;
        }

        List<RegistrationMessage> history = loadHistory();

        if (args.length > 0 && "--list".equals(args[0])) {
            printHistory(history);
            return;
        }

        try (Connection connection = RabbitConfig.createConnectionFactory().newConnection();
             Channel channel = connection.createChannel()) {

            // Khai báo Fanout Exchange durable
            RabbitConfig.declareExchange(channel);

            if (args.length > 0) {
                handleCliArgs(args, channel, history);
            } else {
                runInteractiveMenu(channel, history);
            }
        }
    }

    private static void handleCliArgs(String[] args, Channel channel, List<RegistrationMessage> history) throws IOException {
        String cmd = args[0];
        switch (cmd) {
            case "--send": {
                if (args.length < 4) {
                    System.err.println("Cú pháp: --send <maSV> <maMon> <soTinChi> [messageId]");
                    return;
                }
                String studentId = args[1];
                String courseId = args[2];
                int credits = Integer.parseInt(args[3]);
                RegistrationMessage msg = (args.length >= 5)
                        ? new RegistrationMessage(args[4], studentId, courseId, credits)
                        : RegistrationMessage.createNew(studentId, courseId, credits);
                publishMessage(channel, msg, history, false);
                break;
            }
            case "--send-batch-5": {
                String studentId = (args.length >= 2) ? args[1] : "SV001";
                sendFiveSampleCourses(channel, studentId, history);
                break;
            }
            case "--resend": {
                if (args.length < 2) {
                    System.err.println("Cú pháp: --resend <messageId>");
                    return;
                }
                String targetId = args[1];
                Optional<RegistrationMessage> found = history.stream()
                        .filter(m -> m.getMessageId().equalsIgnoreCase(targetId))
                        .findFirst();
                if (found.isEmpty()) {
                    System.err.println("[ĐĂNG KÝ] Không tìm thấy thông báo có messageId = " + targetId);
                    return;
                }
                publishMessage(channel, found.get(), history, true);
                break;
            }
            case "--resend-last": {
                if (history.isEmpty()) {
                    System.err.println("[ĐĂNG KÝ] Chưa có thông báo nào trong lịch sử để gửi lại.");
                    return;
                }
                RegistrationMessage last = history.get(history.size() - 1);
                publishMessage(channel, last, history, true);
                break;
            }
            default:
                System.err.println("Tham số không hợp lệ: " + cmd);
                break;
        }
    }

    private static void runInteractiveMenu(Channel channel, List<RegistrationMessage> history) throws IOException {
        Scanner scanner = new Scanner(System.in, StandardCharsets.UTF_8);
        System.out.println("============================================================");
        System.out.println("  CHƯƠNG TRÌNH ĐĂNG KÝ MÔN HỌC (RabbitMQ Publisher)");
        System.out.println("  Exchange: " + RabbitConfig.EXCHANGE_NAME + " (type=fanout, durable=true)");
        System.out.println("============================================================");

        while (true) {
            System.out.println();
            System.out.println("Chọn chức năng:");
            System.out.println("  1. Đăng ký 1 môn học mới");
            System.out.println("  2. Đăng ký nhanh 5 môn mẫu cho 1 sinh viên (test Câu 3)");
            System.out.println("  3. Xem danh sách thông báo đã gửi");
            System.out.println("  4. Gửi lại một thông báo cũ (giữ nguyên messageId - test Câu 5)");
            System.out.println("  0. Thoát");
            System.out.print("Lựa chọn của bạn: ");

            if (!scanner.hasNextLine()) {
                break;
            }
            String choice = scanner.nextLine().trim();

            switch (choice) {
                case "1": {
                    System.out.print("  Nhập mã sinh viên (vd SV001): ");
                    String studentId = scanner.nextLine().trim();
                    System.out.print("  Nhập mã môn (vd INT3306): ");
                    String courseId = scanner.nextLine().trim();
                    System.out.print("  Nhập số tín chỉ (vd 3): ");
                    int credits;
                    try {
                        credits = Integer.parseInt(scanner.nextLine().trim());
                    } catch (NumberFormatException e) {
                        System.out.println("  Số tín chỉ không hợp lệ!");
                        break;
                    }
                    RegistrationMessage msg = RegistrationMessage.createNew(studentId, courseId, credits);
                    publishMessage(channel, msg, history, false);
                    break;
                }
                case "2": {
                    System.out.print("  Nhập mã sinh viên (mặc định SV001): ");
                    String studentId = scanner.nextLine().trim();
                    if (studentId.isEmpty()) {
                        studentId = "SV001";
                    }
                    sendFiveSampleCourses(channel, studentId, history);
                    break;
                }
                case "3":
                    printHistory(history);
                    break;
                case "4": {
                    if (history.isEmpty()) {
                        System.out.println("  Chưa có thông báo nào để gửi lại.");
                        break;
                    }
                    printHistory(history);
                    System.out.print("  Nhập số thứ tự (1-" + history.size() + ") hoặc messageId cần gửi lại: ");
                    String input = scanner.nextLine().trim();
                    RegistrationMessage target = null;
                    try {
                        int idx = Integer.parseInt(input) - 1;
                        if (idx >= 0 && idx < history.size()) {
                            target = history.get(idx);
                        }
                    } catch (NumberFormatException ignored) {
                        for (RegistrationMessage m : history) {
                            if (m.getMessageId().equalsIgnoreCase(input)) {
                                target = m;
                                break;
                            }
                        }
                    }
                    if (target == null) {
                        System.out.println("  Không tìm thấy thông báo tương ứng.");
                    } else {
                        publishMessage(channel, target, history, true);
                    }
                    break;
                }
                case "0":
                    System.out.println("Đã thoát chương trình Đăng ký.");
                    return;
                default:
                    System.out.println("Lựa chọn không hợp lệ.");
                    break;
            }
        }
    }

    private static void sendFiveSampleCourses(Channel channel, String studentId, List<RegistrationMessage> history) throws IOException {
        String[][] sampleCourses = {
                {"INT2204", "3"},
                {"INT2210", "4"},
                {"INT3103", "3"},
                {"INT3306", "3"},
                {"INT3401", "2"}
        };
        System.out.println("[ĐĂNG KÝ] Bắt đầu gửi 5 thông báo đăng ký môn cho SV " + studentId + "...");
        for (String[] course : sampleCourses) {
            RegistrationMessage msg = RegistrationMessage.createNew(
                    studentId, course[0], Integer.parseInt(course[1]));
            publishMessage(channel, msg, history, false);
        }
        System.out.println("[ĐĂNG KÝ] Hoàn tất gửi 5 môn cho SV " + studentId + ".");
    }

    private static void publishMessage(
            Channel channel,
            RegistrationMessage msg,
            List<RegistrationMessage> history,
            boolean isResend) throws IOException {

        // Persistent message (deliveryMode = 2) giúp không mất tin nhắn khi broker restart
        AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                .contentType("application/json")
                .contentEncoding("UTF-8")
                .deliveryMode(2)
                .messageId(msg.getMessageId())
                .build();

        byte[] body = msg.toJson().getBytes(StandardCharsets.UTF_8);
        channel.basicPublish(RabbitConfig.EXCHANGE_NAME, "", props, body);

        if (!isResend) {
            history.add(msg);
            appendHistory(msg);
            System.out.printf("[ĐĂNG KÝ] Đã gửi thông báo MỚI  : SV=%s | Môn=%s (%d TC) | messageId=%s%n",
                    msg.getStudentId(), msg.getCourseId(), msg.getCredits(), msg.getMessageId());
        } else {
            System.out.printf("[ĐĂNG KÝ] Đã GỬI LẠI thông báo CŨ: SV=%s | Môn=%s (%d TC) | messageId=%s%n",
                    msg.getStudentId(), msg.getCourseId(), msg.getCredits(), msg.getMessageId());
        }
    }

    private static List<RegistrationMessage> loadHistory() {
        List<RegistrationMessage> list = new ArrayList<>();
        if (!Files.exists(HISTORY_FILE)) {
            return list;
        }
        try {
            for (String line : Files.readAllLines(HISTORY_FILE, StandardCharsets.UTF_8)) {
                String trimmed = line.trim();
                if (!trimmed.isEmpty()) {
                    list.add(RegistrationMessage.fromJson(trimmed));
                }
            }
        } catch (Exception e) {
            System.err.println("[ĐĂNG KÝ] Không đọc được lịch sử cũ: " + e.getMessage());
        }
        return list;
    }

    private static void appendHistory(RegistrationMessage msg) throws IOException {
        Files.createDirectories(HISTORY_FILE.getParent());
        Files.writeString(
                HISTORY_FILE,
                msg.toJson() + System.lineSeparator(),
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        );
    }

    private static void printHistory(List<RegistrationMessage> history) {
        if (history.isEmpty()) {
            System.out.println("[ĐĂNG KÝ] Lịch sử trống.");
            return;
        }
        System.out.println("--- Danh sách thông báo đã gửi (" + history.size() + ") ---");
        for (int i = 0; i < history.size(); i++) {
            RegistrationMessage m = history.get(i);
            System.out.printf("  %d. [%s] SV=%s | Môn=%s | %d tín chỉ%n",
                    i + 1, m.getMessageId(), m.getStudentId(), m.getCourseId(), m.getCredits());
        }
    }
}
