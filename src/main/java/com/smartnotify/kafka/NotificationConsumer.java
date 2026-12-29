package com.smartnotify.kafka;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class NotificationConsumer {

    private final NotificationService notificationService;

    /**
     * Primary consumer — processes new notification events.
     */
    @KafkaListener(
            topics = "${kafka.topics.notifications}",
            groupId = "smart-notify-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeNotification(@Payload NotificationEvent event, Acknowledgment ack) {
        log.debug("Received notification event: id={}", event.getNotificationId());
        notificationService.processEvent(event, ack);
    }

    /**
     * Retry consumer — processes events that previously failed.
     * Uses a separate group so it doesn't interfere with the main consumer lag.
     */
    @KafkaListener(
            topics = "${kafka.topics.notifications-retry}",
            groupId = "smart-notify-retry-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeRetry(@Payload NotificationEvent event, Acknowledgment ack) {
        log.debug("Received retry event: id={} attempt={}", event.getNotificationId(), event.getRetryCount());
        notificationService.processRetryEvent(event, ack);
    }

    /**
     * DLQ consumer — logs and persists dead-lettered events for human review.
     */
    @KafkaListener(
            topics = "${kafka.topics.notifications-dlq}",
            groupId = "smart-notify-dlq-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeDlq(@Payload NotificationEvent event, Acknowledgment ack) {
        log.error("Dead-letter event received | id={} channel={} key={}",
                event.getNotificationId(), event.getChannel(), event.getIdempotencyKey());
        // Already persisted as DEAD_LETTERED by the service — just ack here.
        ack.acknowledge();
    }
}
