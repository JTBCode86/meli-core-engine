package com.melicore.engine.observability;

import com.melicore.engine.repository.OutboxRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

/** Sinaliza DOWN quando o backlog da outbox ultrapassa o limite configurado. */
@Component("outbox")
public class OutboxHealthIndicator implements HealthIndicator {

    private final OutboxRepository outboxRepository;
    private final long maxPending;

    public OutboxHealthIndicator(OutboxRepository outboxRepository,
                                 @Value("${melicore.outbox.max-pending:1000}") long maxPending) {
        this.outboxRepository = outboxRepository;
        this.maxPending = maxPending;
    }

    @Override
    public Health health() {
        long pending = outboxRepository.countByProcessedFalse();
        Health.Builder builder = pending > maxPending ? Health.down() : Health.up();
        return builder.withDetail("pending", pending).withDetail("maxPending", maxPending).build();
    }
}
