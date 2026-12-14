package com.ktpm.pubsub.consumer;

import com.ktpm.pubsub.common.ConsoleHelper;
import com.ktpm.pubsub.common.RabbitConfig;
import com.ktpm.pubsub.common.RegistrationMessage;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

/**
 * Chương trình 4: Dịch vụ Thời khóa biểu (Subscriber).
 * - Lắng nghe trên queue riêng durable (q.schedule) bind vào ex.course.registration.
 * - Thêm môn vào thời khóa biểu của sinh viên và in danh sách môn hiện tại.
 *
 * Tham số tùy chọn:
 *   --shared-queue : Đọc chung queue q.shared (minh họa Câu 2).
 */
public class ThoiKhoaBieuApp {
    public static void main(String[] args) throws Exception {
        ConsoleHelper.init();
        Set<String> flags = new HashSet<>(Arrays.asList(args));
        boolean useSharedQueue = flags.contains("--shared-queue");

        String queueName = useSharedQueue ? RabbitConfig.QUEUE_SHARED : RabbitConfig.QUEUE_SCHEDULE;

        Map<String, Set<String>> scheduleByStudent = new HashMap<>();
        Set<String> processedMessageIds = new HashSet<>();

        Connection connection = RabbitConfig.createConnectionFactory().newConnection();
        Channel channel = connection.createChannel();
        RabbitConfig.declareAndBindDurableQueue(channel, queueName);
        channel.basicQos(1);

        System.out.printf("[THỜI KHÓA BIỂU] Đang lắng nghe trên queue '%s' (exchange='%s', manualAck=true)...%n",
                queueName, RabbitConfig.EXCHANGE_NAME);

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                RegistrationMessage msg = RegistrationMessage.fromJson(json);

                synchronized (scheduleByStudent) {
                    if (!processedMessageIds.add(msg.getMessageId())) {
                        System.out.printf("[THỜI KHÓA BIỂU] [TRÙNG LẶP - BỎ QUA] messageId=%s%n", msg.getMessageId());
                        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                        return;
                    }

                    Set<String> courses = scheduleByStudent.computeIfAbsent(
                            msg.getStudentId(), k -> new LinkedHashSet<>());
                    courses.add(msg.getCourseId() + " (" + msg.getCredits() + " TC)");

                    List<String> courseList = new ArrayList<>(courses);
                    System.out.printf(
                            "[THỜI KHÓA BIỂU] SV %s thêm môn %s (%d TC) | Danh sách môn (%d): %s [messageId=%s]%n",
                            msg.getStudentId(),
                            msg.getCourseId(),
                            msg.getCredits(),
                            courseList.size(),
                            courseList,
                            msg.getMessageId());
                }

                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            } catch (Exception e) {
                System.err.println("[THỜI KHÓA BIỂU] Lỗi xử lý thông báo: " + e.getMessage());
                channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
            }
        };

        channel.basicConsume(queueName, false, deliverCallback, consumerTag -> {});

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
