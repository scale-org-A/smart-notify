package com.smartnotify.service;

import com.smartnotify.dto.NotificationEvent;
import com.smartnotify.enums.NotificationChannel;

public interface ChannelDispatcher {

    /**
     * Dispatch the notification via the appropriate channel.
     * @throws RuntimeException on delivery failure (triggers retry logic)
     */
    void dispatch(NotificationEvent event);

    NotificationChannel supportedChannel();
}
