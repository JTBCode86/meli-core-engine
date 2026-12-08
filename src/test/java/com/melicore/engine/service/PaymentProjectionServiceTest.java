package com.melicore.engine.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.repository.PaymentProjectionRepository;
import com.melicore.engine.repository.ProcessedPaymentEventRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest(properties = "spring.datasource.url=jdbc:h2:mem:payment-projections;MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ActiveProfiles("test")
@Import({PaymentProjectionService.class, PaymentProjectionServiceTest.JsonConfig.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class PaymentProjectionServiceTest {
    @TestConfiguration
    static class JsonConfig {
        @Bean ObjectMapper objectMapper() { return new ObjectMapper(); }
    }

    @Autowired PaymentProjectionService service;
    @Autowired PaymentProjectionRepository projections;
    @Autowired ProcessedPaymentEventRepository processed;

    @AfterEach
    void cleanUp() {
        processed.deleteAll();
        projections.deleteAll();
    }

    private ConsumerRecord<String, String> record(UUID orderId, String eventId, String status, String amount) {
        var record = new ConsumerRecord<>("orders.events", 0, 0, orderId.toString(),
                "{\"orderId\":\"" + orderId + "\",\"status\":\"" + status + "\",\"amount\":" + amount + "}");
        if (eventId != null) {
            record.headers().add(PaymentProjectionService.EVENT_ID_HEADER, eventId.getBytes(StandardCharsets.UTF_8));
        }
        return record;
    }

    @Test
    void duplicateAndOutOfOrderEventsDoNotUndoRefund() {
        UUID order = UUID.randomUUID();
        String refundId = UUID.randomUUID().toString();
        var refund = record(order, refundId, "REFUNDED", "10.00");
        service.process(refund);
        service.process(refund);
        service.process(record(order, null, "APPROVED", "10.0"));
        assertThat(processed.count()).isEqualTo(2);
        assertThat(projections.findById(order).orElseThrow().getStatus()).isEqualTo("REFUNDED");
    }

    @Test
    void changedDataWithSameIdIsRejectedAndProjectionFailureRollsBackMarker() {
        UUID order = UUID.randomUUID();
        String id = UUID.randomUUID().toString();
        service.process(record(order, id, "APPROVED", "10.00"));
        assertThatThrownBy(() -> service.process(record(order, id, "APPROVED", "11.00")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.process(record(order, UUID.randomUUID().toString(), "REFUNDED", "11.00")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(processed.count()).isEqualTo(1);
        assertThat(projections.findById(order).orElseThrow().getStatus()).isEqualTo("APPROVED");
    }

    @Test
    void invalidEventsDoNotChangeProjection() {
        UUID order = UUID.randomUUID();
        var badKey = new ConsumerRecord<>("orders.events", 0, 0, "different",
                "{\"orderId\":\"" + order + "\",\"status\":\"APPROVED\",\"amount\":10}");
        var badType = record(order, null, "APPROVED", "10");
        badType.headers().add(PaymentProjectionService.EVENT_TYPE_HEADER, "PAYMENT_REFUNDED".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> service.process(badKey)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.process(badType)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.process(record(order, null, "APPROVED", "10.001"))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.process(record(order, null, "UNKNOWN", "10"))).isInstanceOf(IllegalArgumentException.class);
        assertThat(processed.count()).isZero();
    }
}
