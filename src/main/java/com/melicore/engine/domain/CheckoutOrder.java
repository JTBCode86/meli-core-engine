package com.melicore.engine.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(name = "checkout_orders", uniqueConstraints = @UniqueConstraint(columnNames = {"owner", "idempotency_key"}))
public class CheckoutOrder {
    @Id
    private UUID id;
    @Column(nullable = false, length = 100)
    private String owner;
    @Column(name = "idempotency_key", nullable = false, length = 128)
    private String idempotencyKey;
    @Column(name = "product_id", nullable = false, length = 100)
    private String productId;
    @Column(nullable = false)
    private int quantity;
    @Column(nullable = false, precision = 12, scale = 2)
    private BigDecimal amount;
    @Column(nullable = false, length = 32)
    private String status;
    @Column(name = "payment_status", nullable = false, length = 16)
    private String paymentStatus = "PENDING";
    @Column(length = 55)
    private String traceparent;
    @Column(length = 512)
    private String tracestate;
    @Column(columnDefinition = "text")
    private String result;
    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt;

    protected CheckoutOrder() {}

    public CheckoutOrder(String owner, String key, String productId, int quantity, BigDecimal amount) {
        this.id = UUID.randomUUID();
        this.owner = owner;
        this.idempotencyKey = key;
        this.productId = productId;
        this.quantity = quantity;
        this.amount = amount;
        this.status = "PENDING";
        this.createdAt = LocalDateTime.now();
    }

    public UUID getId() { return id; }
    public String getOwner() { return owner; }
    public String getProductId() { return productId; }
    public int getQuantity() { return quantity; }
    public BigDecimal getAmount() { return amount; }
    public String getStatus() { return status; }
    public String getPaymentStatus() { return paymentStatus; }
    public String getTraceparent() { return traceparent; }
    public String getTracestate() { return tracestate; }
    public String getResult() { return result; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setStatus(String status) { this.status = status; }
    public void setPaymentStatus(String paymentStatus) { this.paymentStatus = paymentStatus; }
    public void setTraceparent(String traceparent) { this.traceparent = traceparent; }
    public void setTracestate(String tracestate) { this.tracestate = tracestate; }
    public void setResult(String result) { this.result = result; }
}
