package com.melicore.engine.saga;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentGatewayService;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderActivitiesImplTest {
    private final PaymentGatewayService gateway = mock(PaymentGatewayService.class);
    private final OutboxRepository outbox = mock(OutboxRepository.class);
    private final CheckoutOrderRepository orders = mock(CheckoutOrderRepository.class);
    private final CheckoutMetrics metrics = mock(CheckoutMetrics.class);
    private final OrderActivitiesImpl activities = new OrderActivitiesImpl(
            gateway, outbox, orders, metrics, new ObjectMapper(), OpenTelemetry.noop().getTracer("test"));
    private CheckoutOrder order;
    private String id;

    @BeforeEach
    void setUp() {
        order = new CheckoutOrder("user", "key", "p", 1, new BigDecimal("50.00"));
        id = order.getId().toString();
        when(orders.findLockedById(order.getId())).thenReturn(Optional.of(order));
    }

    @Test
    void approvalWritesEventAndRetryDoesNotChargeAgain() {
        when(gateway.processPayment(id, 50.0)).thenReturn("SUCCESS - ok");
        assertThat(activities.processPayment(id, 50.0)).isTrue();
        assertThat(activities.processPayment(id, 50.0)).isTrue();
        assertThat(order.getPaymentStatus()).isEqualTo("APPROVED");
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outbox).save(captor.capture());
        assertThat(captor.getValue().getEventType()).isEqualTo("PAYMENT_APPROVED");
        assertThat(captor.getValue().getAggregateId()).isEqualTo(id);
        assertThat(captor.getValue().getPayload()).contains(id, "APPROVED", "50.00");
        verify(gateway).processPayment(id, 50.0);
        verify(metrics).paymentApproved();
    }

    @Test
    void declinedPaymentIsPersistedWithoutEventAndIsNotRetried() {
        when(gateway.processPayment(id, 50.0)).thenReturn("DECLINED");
        assertThat(activities.processPayment(id, 50.0)).isFalse();
        assertThat(activities.processPayment(id, 50.0)).isFalse();
        assertThat(order.getPaymentStatus()).isEqualTo("DECLINED");
        verify(outbox, never()).save(any());
        verify(gateway).processPayment(id, 50.0);
        verify(metrics).paymentDeclined();
    }

    @Test
    void unavailableGatewayDoesNotBecomeBusinessDecline() {
        when(gateway.processPayment(id, 50.0)).thenReturn("FALLBACK_QUEUED", null)
                .thenThrow(new IllegalStateException("down"));
        assertThatThrownBy(() -> activities.processPayment(id, 50.0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> activities.processPayment(id, 50.0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> activities.processPayment(id, 50.0)).hasMessage("down");
        assertThat(order.getPaymentStatus()).isEqualTo("PENDING");
        verify(outbox, never()).save(any());
    }

    @Test
    void refundWritesOneEventAndPreventsAnotherPayment() {
        order.setPaymentStatus("APPROVED");
        activities.refundPayment(id, 50.0);
        activities.refundPayment(id, 50.0);
        assertThat(order.getPaymentStatus()).isEqualTo("REFUNDED");
        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outbox).save(captor.capture());
        assertThat(captor.getValue().getEventType()).isEqualTo("PAYMENT_REFUNDED");
        assertThatThrownBy(() -> activities.processPayment(id, 50.0)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void rejectsMissingOrderWrongAmountAndUnapprovedRefund() {
        assertThatThrownBy(() -> activities.processPayment(UUID.randomUUID().toString(), 50.0))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> activities.processPayment(id, 51.0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> activities.refundPayment(id, 50.0)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void stockAndLabelActivitiesRemainSimulated() {
        assertThat(activities.reserveStock(id, "p", 1)).isTrue();
        activities.releaseStock(id, "p", 1);
        assertThat(activities.generateShippingLabel(id)).startsWith("MELI-LABEL-").hasSize(19);
    }
}
