package com.smartnotify.dto;

import com.smartnotify.enums.NotificationChannel;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationEvent {
    private Long notificationId;
    private String idempotencyKey;
    private NotificationChannel channel;
    private String recipient;
    private String subject;
    private String body;
    private int retryCount;
}
