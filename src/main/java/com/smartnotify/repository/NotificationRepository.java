package com.smartnotify.repository;

import com.smartnotify.entity.Notification;
import com.smartnotify.enums.NotificationChannel;
import com.smartnotify.enums.NotificationStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface NotificationRepository extends JpaRepository<Notification, Long> {

    Optional<Notification> findByIdempotencyKey(String idempotencyKey);

    List<Notification> findByStatus(NotificationStatus status);

    long countByStatus(NotificationStatus status);

    long countByChannel(NotificationChannel channel);

    @Query("SELECT n.channel, COUNT(n), SUM(CASE WHEN n.status = 'DELIVERED' THEN 1 ELSE 0 END) " +
           "FROM Notification n GROUP BY n.channel")
    List<Object[]> getDeliveryStatsByChannel();

    @Query("SELECT COUNT(n) FROM Notification n WHERE n.status = 'DELIVERED'")
    long countDelivered();

    @Query("SELECT COUNT(n) FROM Notification n WHERE n.status = 'FAILED' OR n.status = 'DEAD_LETTERED'")
    long countFailed();
}
