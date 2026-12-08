package com.melicore.engine.saga;

import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentGatewayService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderActivitiesImplTest {

    private final PaymentGatewayService gateway = mock(PaymentGatewayService.class);
    private final OutboxRepository outbox = mock(OutboxRepository.class);
    private final CheckoutMetrics metrics = mock(CheckoutMetrics.class);
    private final OrderActivitiesImpl activities = new OrderActivitiesImpl(gateway, outbox, metrics);

    @Test
    void approvedPaymentWritesOutboxEvent() {
        when(gateway.processPayment("o1", 50.0)).thenReturn("SUCCESS - ok");

        assertThat(activities.processPayment("o1", 50.0)).isTrue();

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outbox).save(captor.capture());
        assertThat(captor.getValue().getEventType()).isEqualTo("PAYMENT_APPROVED");
        assertThat(captor.getValue().getAggregateId()).isEqualTo("o1");
        assertThat(captor.getValue().getPayload()).contains("\"orderId\": \"o1\"");
        verify(metrics).paymentApproved();
    }

    @Test
    void deferredPaymentIsDeclinedWithoutOutboxEvent() {
        when(gateway.processPayment("o2", 99999.0)).thenReturn("FALLBACK_QUEUED - x");
        when(gateway.processPayment("o3", 1.0)).thenReturn(null);

        assertThat(activities.processPayment("o2", 99999.0)).isFalse();
        assertThat(activities.processPayment("o3", 1.0)).isFalse();

        verify(outbox, never()).save(any());
        verify(metrics, times(2)).paymentDeclined();
    }

    @Test
    void gatewayExceptionIsDeclined() {
        when(gateway.processPayment("o4", 1.0)).thenThrow(new IllegalStateException("down"));

        assertThat(activities.processPayment("o4", 1.0)).isFalse();
        verify(metrics).paymentDeclined();
    }

    @Test
    void stockAndCompensationActivities() {
        assertThat(activities.reserveStock("o", "p", 1)).isTrue();
        activities.releaseStock("o", "p", 1);
        activities.refundPayment("o", 1.0);
        assertThat(activities.generateShippingLabel("o")).startsWith("MELI-LABEL-").hasSize(19);
    }
}
