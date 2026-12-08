package com.melicore.engine.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.util.UUID;

@Entity
@Table(name = "processed_payment_events")
public class ProcessedPaymentEvent {
    @Id
    private UUID id;
    @Column(name = "order_id", nullable = false)
    private UUID orderId;
    @Column(name = "event_type", nullable = false, length = 32)
    private String eventType;
    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal amount;

    protected ProcessedPaymentEvent() {}

    public ProcessedPaymentEvent(UUID id, UUID orderId, String eventType, BigDecimal amount) {
        this.id = id;
        this.orderId = orderId;
        this.eventType = eventType;
        this.amount = amount;
    }

    public UUID getOrderId() { return orderId; }
    public String getEventType() { return eventType; }
    public BigDecimal getAmount() { return amount; }
}
