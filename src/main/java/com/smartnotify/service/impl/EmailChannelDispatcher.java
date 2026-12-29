package com.smartnotify.service.impl;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.enums.NotificationChannel;
import com.smartnotify.service.ChannelDispatcher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class EmailChannelDispatcher implements ChannelDispatcher {

    private final JavaMailSender mailSender;

    @Override
    public void dispatch(NotificationEvent event) {
        log.info("Dispatching EMAIL to {} | idempotencyKey={}", event.getRecipient(), event.getIdempotencyKey());

        SimpleMailMessage message = new SimpleMailMessage();
        message.setTo(event.getRecipient());
        message.setSubject(event.getSubject());
        message.setText(event.getBody());
        message.setFrom("noreply@smartnotify.io");

        mailSender.send(message);
        log.info("EMAIL delivered to {}", event.getRecipient());
    }

    @Override
    public NotificationChannel supportedChannel() {
        return NotificationChannel.EMAIL;
    }
}
