package com.smartnotify.dto;

import com.smartnotify.enums.NotificationChannel;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationRequest {

    /** Optional: caller-supplied idempotency key. Generated server-side if absent. */
    private String idempotencyKey;

    @NotNull(message = "Channel must be specified")
    private NotificationChannel channel;

    @NotBlank(message = "Recipient must not be blank")
    private String recipient;

    @NotBlank(message = "Subject must not be blank")
    private String subject;

    @NotBlank(message = "Body must not be blank")
    private String body;
}
