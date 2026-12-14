package com.ktpm.pubsub.common;

import com.google.gson.Gson;

import java.util.UUID;

/**
 * Cấu trúc thông báo đăng ký môn học gửi qua RabbitMQ.
 * Mỗi thông báo gồm:
 * - messageId : mã riêng của thông báo (dùng để nhận diện & chống xử lý trùng lặp)
 * - studentId : mã sinh viên
 * - courseId  : mã môn học
 * - credits   : số tín chỉ
 */
public class RegistrationMessage {
    private static final Gson GSON = new Gson();

    private String messageId;
    private String studentId;
    private String courseId;
    private int credits;

    public RegistrationMessage() {
    }

    public RegistrationMessage(String messageId, String studentId, String courseId, int credits) {
        this.messageId = messageId;
        this.studentId = studentId;
        this.courseId = courseId;
        this.credits = credits;
    }

    public static RegistrationMessage createNew(String studentId, String courseId, int credits) {
        String id = "MSG-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        return new RegistrationMessage(id, studentId, courseId, credits);
    }

    public String getMessageId() {
        return messageId;
    }

    public String getStudentId() {
        return studentId;
    }

    public String getCourseId() {
        return courseId;
    }

    public int getCredits() {
        return credits;
    }

    public String toJson() {
        return GSON.toJson(this);
    }

    public static RegistrationMessage fromJson(String json) {
        return GSON.fromJson(json, RegistrationMessage.class);
    }

    @Override
    public String toString() {
        return String.format("{messageId='%s', studentId='%s', courseId='%s', credits=%d}",
                messageId, studentId, courseId, credits);
    }
}
