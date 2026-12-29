package com.smartnotify.dto;

import com.smartnotify.enums.NotificationChannel;
import com.smartnotify.enums.NotificationStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationResponse {
    private Long id;
    private String idempotencyKey;
    private NotificationChannel channel;
    private NotificationStatus status;
    private String recipient;
    private String subject;
    private int retryCount;
    private String errorMessage;
    private LocalDateTime createdAt;
    private LocalDateTime deliveredAt;
}
