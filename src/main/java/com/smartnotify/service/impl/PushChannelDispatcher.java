package com.smartnotify.service.impl;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.enums.NotificationChannel;
import com.smartnotify.service.ChannelDispatcher;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Push notification dispatcher stub.
 * Replace the body with a real Firebase FCM or APNs call for production.
 */
@Service
@Slf4j
public class PushChannelDispatcher implements ChannelDispatcher {

    @Override
    public void dispatch(NotificationEvent event) {
        log.info("Dispatching PUSH to device {} | idempotencyKey={}", event.getRecipient(), event.getIdempotencyKey());

        // TODO: integrate Firebase Admin SDK
        // Message fcmMessage = Message.builder()
        //         .setToken(event.getRecipient())
        //         .setNotification(Notification.builder()
        //                 .setTitle(event.getSubject())
        //                 .setBody(event.getBody())
        //                 .build())
        //         .build();
        // FirebaseMessaging.getInstance().send(fcmMessage);

        simulateSend(event.getRecipient());
        log.info("PUSH delivered to device {}", event.getRecipient());
    }

    private void simulateSend(String deviceToken) {
        try { Thread.sleep(30); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    @Override
    public NotificationChannel supportedChannel() {
        return NotificationChannel.PUSH;
    }
}
