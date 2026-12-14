package com.ktpm.pubsub.common;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConnectionFactory;

import java.io.IOException;

/**
 * Cấu hình dùng chung cho kết nối RabbitMQ, tên Exchange và các Queue.
 */
public final class RabbitConfig {
    public static final String HOST = System.getenv().getOrDefault("RABBITMQ_HOST", "localhost");
    public static final int PORT = Integer.parseInt(System.getenv().getOrDefault("RABBITMQ_PORT", "5672"));
    public static final String USERNAME = System.getenv().getOrDefault("RABBITMQ_USER", "guest");
    public static final String PASSWORD = System.getenv().getOrDefault("RABBITMQ_PASS", "guest");

    // Fanout exchange bền vững dùng cho mô hình Publish/Subscribe
    public static final String EXCHANGE_NAME = "ex.course.registration";

    // Queue riêng (durable) cho từng dịch vụ
    public static final String QUEUE_EMAIL = "q.email";
    public static final String QUEUE_TUITION = "q.tuition";
    public static final String QUEUE_SCHEDULE = "q.schedule";
    public static final String QUEUE_STATS = "q.stats";

    // Queue dùng chung (chỉ dùng để thử nghiệm chứng minh Câu hỏi 2)
    public static final String QUEUE_SHARED = "q.shared";

    private RabbitConfig() {
    }

    public static ConnectionFactory createConnectionFactory() {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setAutomaticRecoveryEnabled(true);
        return factory;
    }

    /**
     * Khai báo Fanout Exchange ở chế độ durable = true.
     */
    public static void declareExchange(Channel channel) throws IOException {
        channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.FANOUT, true);
    }

    /**
     * Khai báo Queue durable (bền vững, không tự xóa khi consumer tắt) và bind vào Exchange.
     */
    public static void declareAndBindDurableQueue(Channel channel, String queueName) throws IOException {
        declareExchange(channel);
        // durable = true, exclusive = false, autoDelete = false
        channel.queueDeclare(queueName, true, false, false, null);
        channel.queueBind(queueName, EXCHANGE_NAME, "");
    }

    /**
     * Khai báo Queue tạm (non-durable, exclusive = true, autoDelete = true) để minh họa lỗi mất tin ở Câu 3.
     */
    public static String declareAndBindTemporaryQueue(Channel channel) throws IOException {
        declareExchange(channel);
        String tempQueueName = channel.queueDeclare("", false, true, true, null).getQueue();
        channel.queueBind(tempQueueName, EXCHANGE_NAME, "");
        return tempQueueName;
    }
}
