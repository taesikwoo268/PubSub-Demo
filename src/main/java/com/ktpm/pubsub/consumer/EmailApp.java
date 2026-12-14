package com.ktpm.pubsub.consumer;

import com.ktpm.pubsub.common.ConsoleHelper;
import com.ktpm.pubsub.common.RabbitConfig;
import com.ktpm.pubsub.common.RegistrationMessage;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

/**
 * Chương trình 2: Dịch vụ Email (Subscriber).
 * - Mặc định lắng nghe trên queue riêng durable (q.email) bind vào ex.course.registration.
 * - Khi nhận thông báo, in "Đã gửi email cho SV..." và gửi Manual Ack.
 *
 * Tham số tùy chọn:
 *   --shared-queue : Đọc chung hàng đợi q.shared với các service khác (dùng chứng minh Câu 2).
 */
public class EmailApp {
    public static void main(String[] args) throws Exception {
        ConsoleHelper.init();
        Set<String> flags = new HashSet<>(Arrays.asList(args));
        boolean useSharedQueue = flags.contains("--shared-queue");

        String queueName = useSharedQueue ? RabbitConfig.QUEUE_SHARED : RabbitConfig.QUEUE_EMAIL;

        Connection connection = RabbitConfig.createConnectionFactory().newConnection();
        Channel channel = connection.createChannel();
        RabbitConfig.declareAndBindDurableQueue(channel, queueName);
        channel.basicQos(1);

        System.out.printf("[EMAIL] Đang lắng nghe trên queue '%s' (exchange='%s', manualAck=true)...%n",
                queueName, RabbitConfig.EXCHANGE_NAME);

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                RegistrationMessage msg = RegistrationMessage.fromJson(json);
                System.out.printf("[EMAIL] Đã gửi email cho SV %s xác nhận đăng ký môn %s (%d tín chỉ) [messageId=%s]%n",
                        msg.getStudentId(), msg.getCourseId(), msg.getCredits(), msg.getMessageId());
                // Xác nhận thủ công (Manual Ack) sau khi xử lý xong
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            } catch (Exception e) {
                System.err.println("[EMAIL] Lỗi xử lý thông báo: " + e.getMessage());
                channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, false);
            }
        };

        // autoAck = false (bật Manual Ack)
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
