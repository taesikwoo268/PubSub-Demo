package com.ktpm.pubsub.consumer;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.ktpm.pubsub.common.ConsoleHelper;
import com.ktpm.pubsub.common.RabbitConfig;
import com.ktpm.pubsub.common.RegistrationMessage;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.DeliverCallback;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.text.NumberFormat;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;

/**
 * Chương trình 3: Dịch vụ Học phí (Subscriber).
 * - Cộng (số tín chỉ × đơn giá tự chọn) và in tổng tiền học phí của sinh viên.
 * - Mặc định:
 *   + Dùng queue riêng durable (q.tuition), manual ack -> không mất tin khi tắt service (Câu 3).
 *   + Chống cộng trùng theo messageId (Idempotent Consumer) -> gửi lại thông báo cũ không bị cộng 2 lần (Câu 5).
 *
 * Tham số tùy chọn để thí nghiệm các câu hỏi:
 *   --price <số tiền> : Đơn giá mỗi tín chỉ (mặc định 500,000 VND).
 *   --shared-queue    : Đọc chung queue q.shared (minh họa Câu 2).
 *   --non-durable     : Dùng queue tạm exclusive/autoDelete (minh họa MẤT 5 tin ở Câu 3 trước khi sửa).
 *   --no-dedup        : Tắt kiểm tra trùng messageId (minh họa BỊ CỘNG 2 LẦN ở Câu 5 trước khi sửa).
 *   --fresh           : Xóa trạng thái học phí đã lưu trước khi khởi động.
 */
public class HocPhiApp {
    private static final long DEFAULT_PRICE_PER_CREDIT = 500_000L;
    private static final Path STATE_FILE = Paths.get("data", "hocphi_state.json");
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

    private static class TuitionState {
        Map<String, Long> tuitionByStudent = new HashMap<>();
        Set<String> processedMessageIds = new HashSet<>();
    }

    public static void main(String[] args) throws Exception {
        ConsoleHelper.init();

        long pricePerCredit = DEFAULT_PRICE_PER_CREDIT;
        boolean useSharedQueue = false;
        boolean useNonDurableQueue = false;
        boolean enableDedup = true;
        boolean freshStart = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--shared-queue":
                    useSharedQueue = true;
                    break;
                case "--non-durable":
                    useNonDurableQueue = true;
                    break;
                case "--no-dedup":
                    enableDedup = false;
                    break;
                case "--fresh":
                    freshStart = true;
                    break;
                case "--price":
                    if (i + 1 < args.length) {
                        pricePerCredit = Long.parseLong(args[++i]);
                    }
                    break;
                default:
                    break;
            }
        }

        if (freshStart) {
            Files.deleteIfExists(STATE_FILE);
        }

        final boolean dedupEnabled = enableDedup;
        final long unitPrice = pricePerCredit;
        final boolean persistState = enableDedup && !useSharedQueue && !useNonDurableQueue;
        final TuitionState state = persistState ? loadState() : new TuitionState();

        Connection connection = RabbitConfig.createConnectionFactory().newConnection();
        Channel channel = connection.createChannel();

        String queueName;
        if (useSharedQueue) {
            queueName = RabbitConfig.QUEUE_SHARED;
            RabbitConfig.declareAndBindDurableQueue(channel, queueName);
        } else if (useNonDurableQueue) {
            queueName = RabbitConfig.declareAndBindTemporaryQueue(channel);
        } else {
            queueName = RabbitConfig.QUEUE_TUITION;
            RabbitConfig.declareAndBindDurableQueue(channel, queueName);
        }
        channel.basicQos(1);

        NumberFormat fmt = NumberFormat.getInstance(Locale.US);
        System.out.printf("[HỌC PHÍ] Đang lắng nghe trên queue '%s' (durable=%s, dedup=%s, đơn giá=%s VND/TC)...%n",
                queueName, !useNonDurableQueue, dedupEnabled, fmt.format(unitPrice));

        DeliverCallback deliverCallback = (consumerTag, delivery) -> {
            String json = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                RegistrationMessage msg = RegistrationMessage.fromJson(json);

                synchronized (state) {
                    if (dedupEnabled && state.processedMessageIds.contains(msg.getMessageId())) {
                        long currentTotal = state.tuitionByStudent.getOrDefault(msg.getStudentId(), 0L);
                        System.out.printf(
                                "[HỌC PHÍ] [TRÙNG LẶP - BỎ QUA] messageId=%s đã được xử lý trước đó! Tổng tiền SV %s giữ nguyên: %s VND%n",
                                msg.getMessageId(), msg.getStudentId(), fmt.format(currentTotal));
                        channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                        return;
                    }

                    long addedFee = msg.getCredits() * unitPrice;
                    long newTotal = state.tuitionByStudent.getOrDefault(msg.getStudentId(), 0L) + addedFee;
                    state.tuitionByStudent.put(msg.getStudentId(), newTotal);
                    state.processedMessageIds.add(msg.getMessageId());

                    if (persistState) {
                        saveState(state);
                    }

                    System.out.printf(
                            "[HỌC PHÍ] SV %s + môn %s (%d TC × %s = %s VND) | Tổng tiền SV %s: %s VND [messageId=%s]%n",
                            msg.getStudentId(),
                            msg.getCourseId(),
                            msg.getCredits(),
                            fmt.format(unitPrice),
                            fmt.format(addedFee),
                            msg.getStudentId(),
                            fmt.format(newTotal),
                            msg.getMessageId());
                }

                // Manual Ack sau khi tính và lưu học phí thành công
                channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
            } catch (Exception e) {
                System.err.println("[HỌC PHÍ] Lỗi xử lý thông báo: " + e.getMessage());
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

    private static TuitionState loadState() {
        if (!Files.exists(STATE_FILE)) {
            return new TuitionState();
        }
        try {
            String json = Files.readString(STATE_FILE, StandardCharsets.UTF_8);
            TuitionState loaded = GSON.fromJson(json, TuitionState.class);
            if (loaded != null) {
                if (loaded.tuitionByStudent == null) loaded.tuitionByStudent = new HashMap<>();
                if (loaded.processedMessageIds == null) loaded.processedMessageIds = new HashSet<>();
                return loaded;
            }
        } catch (Exception e) {
            System.err.println("[HỌC PHÍ] Không đọc được file trạng thái cũ: " + e.getMessage());
        }
        return new TuitionState();
    }

    private static void saveState(TuitionState state) throws IOException {
        Files.createDirectories(STATE_FILE.getParent());
        Files.writeString(STATE_FILE, GSON.toJson(state), StandardCharsets.UTF_8);
    }
}
