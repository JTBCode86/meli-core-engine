package com.melicore.engine.domain;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DomainEntitiesTest {

    @Test
    void orderSeqAccessors() {
        OrderSeq order = new OrderSeq("c1", BigDecimal.TEN, "NEW", "123");
        LocalDateTime now = LocalDateTime.now();
        order.setId(1L);
        order.setCustomerId("c2");
        order.setTotalAmount(BigDecimal.ONE);
        order.setStatus("PAID");
        order.setBuyerTaxId("456");
        order.setCreatedAt(now);

        assertThat(order.getId()).isEqualTo(1L);
        assertThat(order.getCustomerId()).isEqualTo("c2");
        assertThat(order.getTotalAmount()).isEqualTo(BigDecimal.ONE);
        assertThat(order.getStatus()).isEqualTo("PAID");
        assertThat(order.getBuyerTaxId()).isEqualTo("456");
        assertThat(order.getCreatedAt()).isEqualTo(now);
        assertThat(new OrderSeq().getCreatedAt()).isNotNull();
    }

    @Test
    void orderUuidAccessors() {
        OrderUuid order = new OrderUuid("c1", BigDecimal.TEN, "NEW", "123");
        UUID id = UUID.randomUUID();
        LocalDateTime now = LocalDateTime.now();
        order.setId(id);
        order.setCustomerId("c2");
        order.setTotalAmount(BigDecimal.ONE);
        order.setStatus("PAID");
        order.setBuyerTaxId("456");
        order.setCreatedAt(now);

        assertThat(order.getId()).isEqualTo(id);
        assertThat(order.getCustomerId()).isEqualTo("c2");
        assertThat(order.getTotalAmount()).isEqualTo(BigDecimal.ONE);
        assertThat(order.getStatus()).isEqualTo("PAID");
        assertThat(order.getBuyerTaxId()).isEqualTo("456");
        assertThat(order.getCreatedAt()).isEqualTo(now);
        assertThat(new OrderUuid().getCreatedAt()).isNotNull();
    }

    @Test
    void outboxEventAccessors() {
        OutboxEvent event = new OutboxEvent("ORDER", "a1", "T", "{}");
        UUID id = UUID.randomUUID();
        LocalDateTime now = LocalDateTime.now();
        event.setId(id);
        event.setAggregateType("X");
        event.setAggregateId("a2");
        event.setEventType("E");
        event.setPayload("{\"a\":1}");
        event.setCreatedAt(now);
        event.setProcessed(true);

        assertThat(event.getId()).isEqualTo(id);
        assertThat(event.getAggregateType()).isEqualTo("X");
        assertThat(event.getAggregateId()).isEqualTo("a2");
        assertThat(event.getEventType()).isEqualTo("E");
        assertThat(event.getPayload()).isEqualTo("{\"a\":1}");
        assertThat(event.getCreatedAt()).isEqualTo(now);
        assertThat(event.isProcessed()).isTrue();
        assertThat(new OutboxEvent().isProcessed()).isFalse();
    }
}
