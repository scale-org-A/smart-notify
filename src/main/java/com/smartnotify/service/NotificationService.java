package com.smartnotify.service;

import com.smartnotify.dto.NotificationRequest;
import com.smartnotify.dto.NotificationResponse;
import com.smartnotify.dto.NotificationEvent;

import java.util.List;
import java.util.Map;

public interface NotificationService {

    NotificationResponse sendNotification(NotificationRequest request);

    NotificationResponse getNotification(Long id);

    List<NotificationResponse> getAllNotifications();

    Map<String, Object> getDashboardStats();

    void processEvent(NotificationEvent event, org.springframework.kafka.support.Acknowledgment ack);

    void processRetryEvent(NotificationEvent event, org.springframework.kafka.support.Acknowledgment ack);
}
