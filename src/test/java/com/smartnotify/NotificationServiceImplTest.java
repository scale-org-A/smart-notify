package com.smartnotify;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.dto.NotificationRequest;
import com.smartnotify.dto.NotificationResponse;
import com.smartnotify.entity.Notification;
import com.smartnotify.enums.NotificationChannel;
import com.smartnotify.enums.NotificationStatus;
import com.smartnotify.exception.DuplicateNotificationException;
import com.smartnotify.repository.NotificationRepository;
import com.smartnotify.service.ChannelDispatcher;
import com.smartnotify.service.impl.NotificationServiceImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class NotificationServiceImplTest {

    @Mock
    private NotificationRepository repository;

    @Mock
    private KafkaTemplate<String, NotificationEvent> kafkaTemplate;

    @Mock
    private ChannelDispatcher emailDispatcher;

    @InjectMocks
    private NotificationServiceImpl service;

    @BeforeEach
    void setup() {
        ReflectionTestUtils.setField(service, "notificationsTopic", "notifications");
        ReflectionTestUtils.setField(service, "retryTopic", "notifications-retry");
        ReflectionTestUtils.setField(service, "dlqTopic", "notifications-dlq");
        ReflectionTestUtils.setField(service, "maxRetryAttempts", 3);
        ReflectionTestUtils.setField(service, "dispatchers", List.of(emailDispatcher));

        when(emailDispatcher.supportedChannel()).thenReturn(NotificationChannel.EMAIL);
    }

    @Test
    void sendNotification_shouldPersistAndPublish() {
        NotificationRequest request = NotificationRequest.builder()
                .channel(NotificationChannel.EMAIL)
                .recipient("test@example.com")
                .subject("Test")
                .body("Hello")
                .build();

        Notification saved = Notification.builder()
                .id(1L)
                .idempotencyKey("key-123")
                .channel(NotificationChannel.EMAIL)
                .status(NotificationStatus.PENDING)
                .recipient("test@example.com")
                .subject("Test")
                .body("Hello")
                .retryCount(0)
                .build();

        when(repository.findByIdempotencyKey(anyString())).thenReturn(Optional.empty());
        when(repository.save(any())).thenReturn(saved);

        NotificationResponse response = service.sendNotification(request);

        assertThat(response.getStatus()).isEqualTo(NotificationStatus.PENDING);
        verify(repository, times(1)).save(any());
        verify(kafkaTemplate, times(1)).send(anyString(), anyString(), any(NotificationEvent.class));
    }

    @Test
    void sendNotification_shouldThrowOnDuplicate() {
        NotificationRequest request = NotificationRequest.builder()
                .idempotencyKey("dup-key")
                .channel(NotificationChannel.EMAIL)
                .recipient("test@example.com")
                .subject("Test")
                .body("Hello")
                .build();

        when(repository.findByIdempotencyKey("dup-key"))
                .thenReturn(Optional.of(new Notification()));

        assertThatThrownBy(() -> service.sendNotification(request))
                .isInstanceOf(DuplicateNotificationException.class);

        verify(kafkaTemplate, never()).send(anyString(), anyString(), any());
    }

    @Test
    void processEvent_shouldMarkDeliveredOnSuccess() {
        NotificationEvent event = NotificationEvent.builder()
                .notificationId(1L)
                .idempotencyKey("key-1")
                .channel(NotificationChannel.EMAIL)
                .recipient("r@example.com")
                .subject("s")
                .body("b")
                .retryCount(0)
                .build();

        Notification notification = Notification.builder()
                .id(1L).status(NotificationStatus.PROCESSING).retryCount(0).build();

        when(repository.findById(1L)).thenReturn(Optional.of(notification));
        doNothing().when(emailDispatcher).dispatch(any());

        Acknowledgment ack = mock(Acknowledgment.class);
        service.processEvent(event, ack);

        verify(ack, times(1)).acknowledge();
        assertThat(notification.getStatus()).isEqualTo(NotificationStatus.DELIVERED);
    }

    @Test
    void processEvent_shouldRouteToRetryTopicOnFailure() {
        NotificationEvent event = NotificationEvent.builder()
                .notificationId(2L)
                .idempotencyKey("key-2")
                .channel(NotificationChannel.EMAIL)
                .recipient("r@example.com")
                .subject("s")
                .body("b")
                .retryCount(0)
                .build();

        Notification notification = Notification.builder()
                .id(2L).status(NotificationStatus.PROCESSING).retryCount(0).build();

        when(repository.findById(2L)).thenReturn(Optional.of(notification));
        doThrow(new RuntimeException("SMTP timeout")).when(emailDispatcher).dispatch(any());

        Acknowledgment ack = mock(Acknowledgment.class);
        service.processEvent(event, ack);

        verify(kafkaTemplate).send(eq("notifications-retry"), anyString(), any());
        verify(ack).acknowledge();
    }

    @Test
    void processRetryEvent_shouldSendToDlqAfterMaxRetries() {
        NotificationEvent event = NotificationEvent.builder()
                .notificationId(3L)
                .idempotencyKey("key-3")
                .channel(NotificationChannel.EMAIL)
                .recipient("r@example.com")
                .subject("s")
                .body("b")
                .retryCount(3) // already at max
                .build();

        Notification notification = Notification.builder()
                .id(3L).status(NotificationStatus.FAILED).retryCount(3).build();

        when(repository.findById(3L)).thenReturn(Optional.of(notification));
        doThrow(new RuntimeException("Still failing")).when(emailDispatcher).dispatch(any());

        Acknowledgment ack = mock(Acknowledgment.class);
        service.processRetryEvent(event, ack);

        verify(kafkaTemplate).send(eq("notifications-dlq"), anyString(), any());
        assertThat(notification.getStatus()).isEqualTo(NotificationStatus.DEAD_LETTERED);
    }
}
