package com.smartnotify.service.impl;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.enums.NotificationChannel;
import com.smartnotify.service.ChannelDispatcher;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * SMS dispatcher stub.
 * Replace the body with a real Twilio / AWS SNS call for production.
 */
@Service
@Slf4j
public class SmsChannelDispatcher implements ChannelDispatcher {

    @Override
    public void dispatch(NotificationEvent event) {
        log.info("Dispatching SMS to {} | idempotencyKey={}", event.getRecipient(), event.getIdempotencyKey());

        // TODO: integrate Twilio SDK
        // Message message = Message.creator(
        //         new PhoneNumber(event.getRecipient()),
        //         new PhoneNumber(twilioFromNumber),
        //         event.getBody())
        //     .create();

        // Simulating network call
        simulateSend(event.getRecipient());
        log.info("SMS delivered to {}", event.getRecipient());
    }

    private void simulateSend(String recipient) {
        // Simulate ~50ms dispatch
        try { Thread.sleep(50); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    @Override
    public NotificationChannel supportedChannel() {
        return NotificationChannel.SMS;
    }
}
