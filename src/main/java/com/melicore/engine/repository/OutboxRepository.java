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
            + "AND (last_attempted_at IS NULL OR last_attempted_at <= CURRENT_TIMESTAMP - INTERVAL '30' SECOND) "
            + "ORDER BY last_attempted_at ASC NULLS FIRST, created_at, id LIMIT 25 FOR UPDATE SKIP LOCKED", nativeQuery = true)
    List<OutboxEvent> findPendingBatchForUpdate();

    // CURRENT_TIMESTAMP in PostgreSQL reflects the start of the transaction, not the failed send.
    @Modifying
    @Query(value = "UPDATE outbox_events SET last_attempted_at = clock_timestamp() WHERE id = :id", nativeQuery = true)
    void markFailedAttempt(@Param("id") UUID id);

    long countByProcessedFalse();
}