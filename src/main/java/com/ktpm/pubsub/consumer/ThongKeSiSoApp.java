package com.ktpm.pubsub.consumer;

import com.ktpm.pubsub.common.ConsoleHelper;
import com.ktpm.pubsub.common.RabbitConfig;
import com.ktpm.pubsub.common.RegistrationMessage;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;

/**
 * Chương trình mở rộng (Câu hỏi 4): Dịch vụ Thống kê sĩ số từng môn.
 * - Chỉ cần tạo queue riêng (q.stats) và bind vào Fanout Exchange (ex.course.registration).
 * - KHÔNG cần sửa bất kỳ dòng code nào của chương trình Đăng ký (DangKyApp).
 */
public class ThongKeSiSoApp {
    public static void main(String[] args) throws Exception {
        ConsoleHelper.init();

        Map<String, Set<String>> studentsByCourse = new TreeMap<>();
        Set<String> processedMessageIds = new HashSet<>();

        Connection connection = RabbitConfig.createConnectionFactory().newConnection();
        Channel channel = connection.createChannel();
        RabbitConfig.declareAndBindDurableQueue(channel, RabbitConfig.QUEUE_STATS);
        channel.basicQos(1);

        System.out.printf("[THỐNG KÊ SĨ SỐ] Đang lắng nghe trên queue '%s' (exchange='%s', manualAck=true)...%n",
                RabbitConfig.QUEUE_STATS, RabbitConfig.EXCHANGE_NAME);

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                RegistrationMessage msg = RegistrationMessage.fromJson(json);

                synchronized (studentsByCourse) {
                    if (!processedMessageIds.add(msg.getMessageId())) {
                        System.out.printf("[THỐNG KÊ SĨ SỐ] [TRÙNG LẶP - BỎ QUA] messageId=%s%n", msg.getMessageId());
                        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                        return;
                    }

                    studentsByCourse
                            .computeIfAbsent(msg.getCourseId(), k -> new HashSet<>())
                            .add(msg.getStudentId());

                    String summary = studentsByCourse.entrySet().stream()
                            .map(e -> e.getKey() + ": " + e.getValue().size() + " SV")
                            .collect(Collectors.joining(" | "));

                    System.out.printf(
                            "[THỐNG KÊ SĨ SỐ] Nhận ĐK: SV %s -> môn %s | Sĩ số hiện tại: { %s } [messageId=%s]%n",
                            msg.getStudentId(), msg.getCourseId(), summary, msg.getMessageId());
                }

                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            } catch (Exception e) {
                System.err.println("[THỐNG KÊ SĨ SỐ] Lỗi xử lý thông báo: " + e.getMessage());
                channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
            }
        };

        channel.basicConsume(RabbitConfig.QUEUE_STATS, false, deliverCallback, consumerTag -> {});

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                channel.close();
                connection.close();
            } catch (Exception ignored) {
            }
            latch.countDown();
        }));
        latch.await();
    }
}
