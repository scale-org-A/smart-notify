package com.smartnotify.service.impl;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.dto.NotificationRequest;
import com.smartnotify.dto.NotificationResponse;
import com.smartnotify.entity.Notification;
import com.smartnotify.enums.NotificationStatus;
import com.smartnotify.exception.DuplicateNotificationException;
import com.smartnotify.exception.NotificationNotFoundException;
import com.smartnotify.repository.NotificationRepository;
import com.smartnotify.service.ChannelDispatcher;
import com.smartnotify.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationServiceImpl implements NotificationService {

    private final NotificationRepository repository;
    private final KafkaTemplate<String, NotificationEvent> kafkaTemplate;
    private final List<ChannelDispatcher> dispatchers;

    @Value("${kafka.topics.notifications}")
    private String notificationsTopic;

    @Value("${kafka.topics.notifications-retry}")
    private String retryTopic;

    @Value("${kafka.topics.notifications-dlq}")
    private String dlqTopic;

    @Value("${kafka.retry.max-attempts}")
    private int maxRetryAttempts;

    // ── Public API ────────────────────────────────────────────────────────────

    @Override
    @Transactional
    public NotificationResponse sendNotification(NotificationRequest request) {
        String key = request.getIdempotencyKey() != null
                ? request.getIdempotencyKey()
                : UUID.randomUUID().toString();

        // Idempotency guard
        if (repository.findByIdempotencyKey(key).isPresent()) {
            log.warn("Duplicate notification detected for idempotencyKey={}", key);
            throw new DuplicateNotificationException("Notification with key " + key + " already exists.");
        }

        Notification notification = Notification.builder()
                .idempotencyKey(key)
                .channel(request.getChannel())
                .status(NotificationStatus.PENDING)
                .recipient(request.getRecipient())
                .subject(request.getSubject())
                .body(request.getBody())
                .retryCount(0)
                .build();
        notification = repository.save(notification);

        NotificationEvent event = toEvent(notification);
        kafkaTemplate.send(notificationsTopic, key, event);
        log.info("Notification queued | id={} channel={} key={}", notification.getId(), notification.getChannel(), key);

        return toResponse(notification);
    }

    @Override
    public NotificationResponse getNotification(Long id) {
        return repository.findById(id)
                .map(this::toResponse)
                .orElseThrow(() -> new NotificationNotFoundException("Notification not found: " + id));
    }

    @Override
    public List<NotificationResponse> getAllNotifications() {
        return repository.findAll().stream()
                .map(this::toResponse)
                .collect(Collectors.toList());
    }

    @Override
    public Map<String, Object> getDashboardStats() {
        Map<String, Object> stats = new HashMap<>();
        long total = repository.count();
        long delivered = repository.countDelivered();
        long failed = repository.countFailed();
        long pending = repository.countByStatus(NotificationStatus.PENDING);

        stats.put("total", total);
        stats.put("delivered", delivered);
        stats.put("failed", failed);
        stats.put("pending", pending);
        stats.put("deliveryRate", total > 0 ? (double) delivered / total * 100 : 0);

        // Per-channel stats
        List<Map<String, Object>> channelStats = repository.getDeliveryStatsByChannel().stream()
                .map(row -> {
                    Map<String, Object> cs = new HashMap<>();
                    cs.put("channel", row[0].toString());
                    cs.put("total", row[1]);
                    cs.put("delivered", row[2]);
                    return cs;
                }).collect(Collectors.toList());
        stats.put("channelStats", channelStats);

        return stats;
    }

    // ── Kafka Consumers ───────────────────────────────────────────────────────

    @Override
    @Transactional
    public void processEvent(NotificationEvent event, Acknowledgment ack) {
        log.info("Processing notification | id={} channel={} attempt={}", event.getNotificationId(), event.getChannel(), event.getRetryCount());

        try {
            markProcessing(event.getNotificationId());
            dispatch(event);
            markDelivered(event.getNotificationId());
            ack.acknowledge();
        } catch (Exception ex) {
            log.error("Dispatch failed | id={} error={}", event.getNotificationId(), ex.getMessage());
            handleFailure(event, ex, ack);
        }
    }

    @Override
    @Transactional
    public void processRetryEvent(NotificationEvent event, Acknowledgment ack) {
        log.info("Processing RETRY | id={} attempt={}/{}", event.getNotificationId(), event.getRetryCount(), maxRetryAttempts);

        try {
            dispatch(event);
            markDelivered(event.getNotificationId());
            ack.acknowledge();
        } catch (Exception ex) {
            log.error("Retry dispatch failed | id={} attempt={} error={}", event.getNotificationId(), event.getRetryCount(), ex.getMessage());
            handleFailure(event, ex, ack);
        }
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private void dispatch(NotificationEvent event) {
        dispatchers.stream()
                .filter(d -> d.supportedChannel() == event.getChannel())
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("No dispatcher for channel: " + event.getChannel()))
                .dispatch(event);
    }

    private void handleFailure(NotificationEvent event, Exception ex, Acknowledgment ack) {
        int nextRetry = event.getRetryCount() + 1;

        if (nextRetry <= maxRetryAttempts) {
            log.info("Scheduling retry #{} for id={}", nextRetry, event.getNotificationId());
            NotificationEvent retryEvent = clone(event, nextRetry);
            kafkaTemplate.send(retryTopic, event.getIdempotencyKey(), retryEvent);
            markRetrying(event.getNotificationId(), nextRetry, ex.getMessage());
        } else {
            log.warn("Max retries exhausted. Sending to DLQ | id={}", event.getNotificationId());
            kafkaTemplate.send(dlqTopic, event.getIdempotencyKey(), event);
            markDeadLettered(event.getNotificationId(), ex.getMessage());
        }
        ack.acknowledge();
    }

    private void markProcessing(Long id) {
        repository.findById(id).ifPresent(n -> {
            n.setStatus(NotificationStatus.PROCESSING);
            repository.save(n);
        });
    }

    private void markDelivered(Long id) {
        repository.findById(id).ifPresent(n -> {
            n.setStatus(NotificationStatus.DELIVERED);
            n.setDeliveredAt(LocalDateTime.now());
            repository.save(n);
        });
    }

    private void markRetrying(Long id, int retryCount, String error) {
        repository.findById(id).ifPresent(n -> {
            n.setStatus(NotificationStatus.FAILED);
            n.setRetryCount(retryCount);
            n.setErrorMessage(error);
            repository.save(n);
        });
    }

    private void markDeadLettered(Long id, String error) {
        repository.findById(id).ifPresent(n -> {
            n.setStatus(NotificationStatus.DEAD_LETTERED);
            n.setErrorMessage(error);
            repository.save(n);
        });
    }

    private NotificationEvent toEvent(Notification n) {
        return NotificationEvent.builder()
                .notificationId(n.getId())
                .idempotencyKey(n.getIdempotencyKey())
                .channel(n.getChannel())
                .recipient(n.getRecipient())
                .subject(n.getSubject())
                .body(n.getBody())
                .retryCount(0)
                .build();
    }

    private NotificationEvent clone(NotificationEvent e, int retryCount) {
        return NotificationEvent.builder()
                .notificationId(e.getNotificationId())
                .idempotencyKey(e.getIdempotencyKey())
                .channel(e.getChannel())
                .recipient(e.getRecipient())
                .subject(e.getSubject())
                .body(e.getBody())
                .retryCount(retryCount)
                .build();
    }

    private NotificationResponse toResponse(Notification n) {
        return NotificationResponse.builder()
                .id(n.getId())
                .idempotencyKey(n.getIdempotencyKey())
                .channel(n.getChannel())
                .status(n.getStatus())
                .recipient(n.getRecipient())
                .subject(n.getSubject())
                .retryCount(n.getRetryCount())
                .errorMessage(n.getErrorMessage())
                .createdAt(n.getCreatedAt())
                .deliveredAt(n.getDeliveredAt())
                .build();
    }
}
