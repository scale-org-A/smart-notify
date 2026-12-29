package com.smartnotify.controller;

import com.smartnotify.dto.NotificationRequest;
import com.smartnotify.dto.NotificationResponse;
import com.smartnotify.service.NotificationService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/notifications")
@RequiredArgsConstructor
@Slf4j
public class NotificationController {

    private final NotificationService notificationService;

    /**
     * POST /api/v1/notifications
     * Send a new notification event to Kafka.
     */
    @PostMapping
    public ResponseEntity<NotificationResponse> send(@Valid @RequestBody NotificationRequest request) {
        log.info("Incoming notification request | channel={} recipient={}", request.getChannel(), request.getRecipient());
        NotificationResponse response = notificationService.sendNotification(request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    /**
     * GET /api/v1/notifications/{id}
     * Fetch the status of a single notification.
     */
    @GetMapping("/{id}")
    public ResponseEntity<NotificationResponse> get(@PathVariable Long id) {
        return ResponseEntity.ok(notificationService.getNotification(id));
    }

    /**
     * GET /api/v1/notifications
     * List all notifications (pageable in a real prod system).
     */
    @GetMapping
    public ResponseEntity<List<NotificationResponse>> getAll() {
        return ResponseEntity.ok(notificationService.getAllNotifications());
    }

    /**
     * GET /api/v1/notifications/stats
     * Dashboard statistics: totals, delivery rate, per-channel breakdown.
     */
    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> stats() {
        return ResponseEntity.ok(notificationService.getDashboardStats());
    }
}
