package com.melicore.engine.saga;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentGatewayService;
import com.melicore.engine.service.CheckoutReconciler;
import io.temporal.client.WorkflowClient;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.api.common.v1.WorkflowType;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.workflow.v1.WorkflowExecutionInfo;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionResponse;
import io.temporal.api.workflowservice.v1.WorkflowServiceGrpc.WorkflowServiceBlockingStub;
import io.temporal.serviceclient.WorkflowServiceStubs;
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
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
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
        @Bean Tracer tracer() { return OpenTelemetry.noop().getTracer("test"); }
    }

    @Autowired OrderActivitiesImpl activities;
    @Autowired CheckoutOrderRepository orders;
    @SpyBean OutboxRepository outbox;
    @MockBean PaymentGatewayService gateway;
    @MockBean CheckoutMetrics metrics;
    @Autowired TransactionTemplate transactions;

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

    @Test
    void failedOrdersAreReconciledAtomicallyAndLatePaymentsAreRejected() {
        CheckoutOrder approved = new CheckoutOrder("user", "approved", "p", 1, new BigDecimal("10.00"));
        approved.setStatus("FAILED");
        approved.setPaymentStatus("APPROVED");
        orders.saveAndFlush(approved);
        CheckoutOrder unknown = new CheckoutOrder("user", "unknown", "p", 1, new BigDecimal("10.00"));
        unknown.setStatus("FAILED");
        orders.saveAndFlush(unknown);
        CheckoutReconciler reconciler = new CheckoutReconciler(orders, org.mockito.Mockito.mock(WorkflowClient.class),
                transactions, activities, OpenTelemetry.noop().getTracer("test"));

        doThrow(new IllegalStateException("database failure")).when(outbox).save(any());
        assertThatThrownBy(reconciler::reconcile).hasMessage("database failure");
        assertThat(orders.findById(approved.getId()).orElseThrow().getPaymentStatus()).isEqualTo("APPROVED");
        reset(outbox);

        reconciler.reconcile();
        reconciler.reconcile();
        assertThat(orders.findById(approved.getId()).orElseThrow().getPaymentStatus()).isEqualTo("REFUNDED");
        assertThat(orders.findById(unknown.getId()).orElseThrow().getPaymentStatus()).isEqualTo("REVIEW");
        assertThat(outbox.count()).isEqualTo(1);
        assertThatThrownBy(() -> activities.processPayment(unknown.getId().toString(), 10.0))
                .hasMessageContaining("workflow encerrado");
        org.mockito.Mockito.verifyNoInteractions(gateway);
    }

    @Test
    void terminalReconciliationWaitsForInFlightPaymentBeforeRefunding() throws Exception {
        CheckoutOrder order = new CheckoutOrder("user", "in-flight", "p", 1, new BigDecimal("10.00"));
        order.setStatus("PROCESSING");
        orders.saveAndFlush(order);
        String id = order.getId().toString();
        var enteredGateway = new CountDownLatch(1);
        var releaseGateway = new CountDownLatch(1);
        doAnswer(invocation -> {
            enteredGateway.countDown();
            if (!releaseGateway.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Pagamento de teste não foi liberado");
            }
            return "SUCCESS";
        }).when(gateway).processPayment(id, 10.0);
        WorkflowClient client = mock(WorkflowClient.class);
        WorkflowServiceStubs serviceStubs = mock(WorkflowServiceStubs.class);
        WorkflowServiceBlockingStub blockingStub = mock(WorkflowServiceBlockingStub.class);
        when(client.getOptions()).thenReturn(WorkflowClientOptions.newBuilder().setNamespace("default").build());
        when(client.getWorkflowServiceStubs()).thenReturn(serviceStubs);
        when(serviceStubs.blockingStub()).thenReturn(blockingStub);
        doReturn(blockingStub).when(blockingStub).withDeadlineAfter(3, TimeUnit.SECONDS);
        var info = WorkflowExecutionInfo.newBuilder()
                .setType(WorkflowType.newBuilder().setName("OrderWorkflow"))
                .setStatus(WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED).build();
        when(blockingStub.describeWorkflowExecution(any())).thenReturn(
                        DescribeWorkflowExecutionResponse.newBuilder().setWorkflowExecutionInfo(info).build());
        CheckoutReconciler reconciler = new CheckoutReconciler(orders, client, transactions, activities,
                OpenTelemetry.noop().getTracer("test"));
        var executor = Executors.newFixedThreadPool(2);
        try {
            var payment = executor.submit(() -> activities.processPayment(id, 10.0));
            assertThat(enteredGateway.await(10, TimeUnit.SECONDS)).isTrue();
            var reconciliation = executor.submit(reconciler::reconcile);
            releaseGateway.countDown();
            assertThat(payment.get(15, TimeUnit.SECONDS)).isTrue();
            reconciliation.get(15, TimeUnit.SECONDS);
            CheckoutOrder result = orders.findById(order.getId()).orElseThrow();
            assertThat(result.getStatus()).isEqualTo("FAILED");
            assertThat(result.getPaymentStatus()).isEqualTo("REFUNDED");
            assertThat(outbox.count()).isEqualTo(2);
        } finally {
            releaseGateway.countDown();
            executor.shutdownNow();
        }
    }
}
