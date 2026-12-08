package com.melicore.engine.observability;

import com.melicore.engine.repository.OutboxRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Métricas de negócio expostas via Micrometer (/actuator/prometheus). */
@Component
public class CheckoutMetrics {

    public static final String CHECKOUT_REQUESTS = "melicore.checkout.requests";
    public static final String OUTBOX_EVENTS = "melicore.outbox.events";
    public static final String OUTBOX_PENDING = "melicore.outbox.pending";
    public static final String CONSUMER_DLQ_PUBLISHED = "melicore.kafka.dlq.published";
    public static final String PAYMENTS = "melicore.payments";

    private final MeterRegistry registry;

    public CheckoutMetrics(MeterRegistry registry, OutboxRepository outboxRepository) {
        this.registry = registry;
        Gauge.builder(OUTBOX_PENDING, outboxRepository, OutboxRepository::countByProcessedFalse)
                .description("Eventos da outbox ainda não publicados")
                .register(registry);
        registry.counter(OUTBOX_EVENTS, "result", "failed");
        registry.counter(OUTBOX_EVENTS, "result", "dlq");
        registry.counter(CONSUMER_DLQ_PUBLISHED);
    }

    public void checkoutAccepted() {
        registry.counter(CHECKOUT_REQUESTS, "outcome", "accepted").increment();
    }

    public void outboxPublished() {
        registry.counter(OUTBOX_EVENTS, "result", "published").increment();
    }

    public void outboxDeadLettered() {
        registry.counter(OUTBOX_EVENTS, "result", "dlq").increment();
    }

    public void outboxFailed() {
        registry.counter(OUTBOX_EVENTS, "result", "failed").increment();
    }

    public void consumerDeadLettered() {
        registry.counter(CONSUMER_DLQ_PUBLISHED).increment();
    }

    public void paymentApproved() {
        registry.counter(PAYMENTS, "result", "approved").increment();
    }

    public void paymentDeclined() {
        registry.counter(PAYMENTS, "result", "declined").increment();
    }

    public double count(String name, String tagKey, String tagValue) {
        var counter = registry.find(name).tag(tagKey, tagValue).counter();
        return counter == null ? 0 : counter.count();
    }
}
