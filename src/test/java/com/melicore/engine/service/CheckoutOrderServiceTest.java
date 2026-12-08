package com.melicore.engine.service;

import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.CheckoutOrderRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@ActiveProfiles("test")
@Import(CheckoutOrderService.class)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class CheckoutOrderServiceTest {
    @Autowired CheckoutOrderService service;
    @Autowired CheckoutOrderRepository repository;
    @MockBean CheckoutMetrics metrics;

    @AfterEach
    void cleanUp() {
        repository.deleteAll();
    }

    @Test
    void sameKeyReturnsSameOrderAndRejectsChangedPayload() {
        CheckoutOrder first = service.create("alice", "key", "p", 2, new BigDecimal("10.00"));
        CheckoutOrder retry = service.create("alice", "key", "p", 2, new BigDecimal("10.0"));
        assertThat(retry.getId()).isEqualTo(first.getId());
        assertThatThrownBy(() -> service.create("alice", "key", "p", 3, new BigDecimal("10.00")))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(repository.count()).isEqualTo(1);
    }

    @Test
    void keysAndOrderAccessAreScopedToOwner() {
        CheckoutOrder alice = service.create("alice", "key", "p", 1, BigDecimal.TEN);
        CheckoutOrder bob = service.create("bob", "key", "p", 1, BigDecimal.TEN);
        assertThat(alice.getId()).isNotEqualTo(bob.getId());
        assertThatThrownBy(() -> service.find("bob", alice.getId()))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void concurrentRequestsWithSameKeyCreateOnlyOneOrder() throws Exception {
        var executor = Executors.newFixedThreadPool(2);
        var start = new CountDownLatch(1);
        try {
            var first = executor.submit(() -> {
                start.await();
                return service.create("alice", "concurrent", "p", 1, BigDecimal.TEN).getId();
            });
            var second = executor.submit(() -> {
                start.await();
                return service.create("alice", "concurrent", "p", 1, BigDecimal.TEN).getId();
            });
            start.countDown();
            assertThat(first.get(15, TimeUnit.SECONDS)).isEqualTo(second.get(15, TimeUnit.SECONDS));
            assertThat(repository.count()).isEqualTo(1);
        } finally {
            executor.shutdownNow();
        }
    }
}
