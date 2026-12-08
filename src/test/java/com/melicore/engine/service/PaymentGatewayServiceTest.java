package com.melicore.engine.service;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaymentGatewayServiceTest {

    private final PaymentGatewayService service = new PaymentGatewayService();

    @Test
    void approvesNormalAndNullAmounts() {
        assertThat(service.processPayment("o1", 100.0)).startsWith("SUCCESS");
        assertThat(service.processPayment("o1", null)).startsWith("SUCCESS");
    }

    @Test
    void failsAboveLimit() {
        assertThatThrownBy(() -> service.processPayment("o1", 10000.01)).hasMessageContaining("504");
    }

    @Test
    void fallbackQueuesPayment() {
        assertThat(service.paymentFallback("o1", 1.0, new RuntimeException("x")))
                .startsWith("FALLBACK_QUEUED").contains("o1").contains("x");
    }
}
