package com.melicore.engine.repository;

import com.melicore.engine.domain.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {
    
    List<OutboxEvent> findByProcessedFalse();

    @Query(value = "SELECT * FROM outbox_events WHERE processed = false "
            + "ORDER BY last_attempted_at ASC NULLS FIRST, created_at, id LIMIT 25 FOR UPDATE SKIP LOCKED", nativeQuery = true)
    List<OutboxEvent> findPendingBatchForUpdate();

    @Modifying
    @Query("UPDATE OutboxEvent event SET event.lastAttemptedAt = CURRENT_TIMESTAMP WHERE event.id = :id")
    void markFailedAttempt(@Param("id") UUID id);

    long countByProcessedFalse();
}