package com.melicore.engine.saga;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentGatewayService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DataJpaTest(properties = "spring.datasource.url=jdbc:h2:mem:payment-transactions;MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ActiveProfiles("test")
@Import({OrderActivitiesImpl.class, OrderPaymentTransactionTest.JsonConfig.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class OrderPaymentTransactionTest {
    @TestConfiguration
    static class JsonConfig {
        @Bean ObjectMapper objectMapper() { return new ObjectMapper(); }
    }

    @Autowired OrderActivitiesImpl activities;
    @Autowired CheckoutOrderRepository orders;
    @SpyBean OutboxRepository outbox;
    @MockBean PaymentGatewayService gateway;
    @MockBean CheckoutMetrics metrics;

    @AfterEach
    void cleanUp() {
        reset(outbox);
        outbox.deleteAll();
        orders.deleteAll();
    }

    @Test
    void rollsBackPaymentIfEventCannotBeSaved() {
        CheckoutOrder order = orders.saveAndFlush(new CheckoutOrder("user", "key", "p", 1, new BigDecimal("10.00")));
        String id = order.getId().toString();
        when(gateway.processPayment(id, 10.0)).thenReturn("SUCCESS");
        doThrow(new IllegalStateException("database failure")).when(outbox).save(any());

        assertThatThrownBy(() -> activities.processPayment(id, 10.0)).hasMessage("database failure");
        assertThat(orders.findById(order.getId()).orElseThrow().getPaymentStatus()).isEqualTo("PENDING");
        assertThat(outbox.count()).isZero();
    }

    @Test
    void concurrentPaymentRetriesCreateOneApprovalAndOneRefundEvent() throws Exception {
        CheckoutOrder order = orders.saveAndFlush(new CheckoutOrder("user", "key", "p", 1, new BigDecimal("10.00")));
        String id = order.getId().toString();
        when(gateway.processPayment(id, 10.0)).thenReturn("SUCCESS");
        var executor = Executors.newFixedThreadPool(2);
        var start = new CountDownLatch(1);
        try {
            var first = executor.submit(() -> { start.await(); return activities.processPayment(id, 10.0); });
            var second = executor.submit(() -> { start.await(); return activities.processPayment(id, 10.0); });
            start.countDown();
            assertThat(first.get(15, TimeUnit.SECONDS)).isTrue();
            assertThat(second.get(15, TimeUnit.SECONDS)).isTrue();
        } finally {
            executor.shutdownNow();
        }
        verify(gateway).processPayment(id, 10.0);
        assertThat(orders.findById(order.getId()).orElseThrow().getPaymentStatus()).isEqualTo("APPROVED");
        assertThat(outbox.count()).isEqualTo(1);
        activities.refundPayment(id, 10.0);
        activities.refundPayment(id, 10.0);
        assertThat(orders.findById(order.getId()).orElseThrow().getPaymentStatus()).isEqualTo("REFUNDED");
        assertThat(outbox.count()).isEqualTo(2);
    }
}
