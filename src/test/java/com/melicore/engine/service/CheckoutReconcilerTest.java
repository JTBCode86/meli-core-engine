package com.melicore.engine.service;

import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.saga.OrderActivities;
import com.melicore.engine.saga.OrderWorkflowImpl;
import io.opentelemetry.api.OpenTelemetry;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckoutReconcilerTest {
    private TestWorkflowEnvironment env;
    private OrderActivities activities;
    private CheckoutOrder order;
    private CheckoutReconciler reconciler;
    private Worker worker;

    @BeforeEach
    void setUp() {
        env = TestWorkflowEnvironment.newInstance();
        worker = env.newWorker("CHECKOUT_TASK_QUEUE");
        worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
        activities = mock(OrderActivities.class, org.mockito.Mockito.withSettings().withoutAnnotations());
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenReturn(true);
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(true);
        when(activities.generateShippingLabel(anyString())).thenReturn("LABEL");
        worker.registerActivitiesImplementations(activities);
        env.start();

        order = new CheckoutOrder("alice", "key", "p", 1, new BigDecimal("10.00"));
        CheckoutOrderRepository repository = mock(CheckoutOrderRepository.class);
        when(repository.findPendingIds()).thenReturn(List.of(order.getId()));
        when(repository.findLockedById(order.getId())).thenReturn(Optional.of(order));
        TransactionTemplate transactions = mock(TransactionTemplate.class);
        doAnswer(invocation -> {
            Consumer<org.springframework.transaction.TransactionStatus> callback = invocation.getArgument(0);
            callback.accept(new SimpleTransactionStatus());
            return null;
        }).when(transactions).executeWithoutResult(any());
        reconciler = new CheckoutReconciler(repository, env.getWorkflowClient(), transactions, activities,
                OpenTelemetry.noop().getTracer("test"));
    }

    @AfterEach
    void tearDown() {
        env.close();
    }

    @Test
    void startsAndPersistsCompletedWorkflowResult() {
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("PROCESSING");
        env.getWorkflowClient().newUntypedWorkflowStub("order-" + order.getId()).getResult(String.class);
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("SUCCEEDED");
        assertThat(order.getResult()).contains("LABEL");
    }

    @Test
    void recoversWhenWorkflowStartedButDatabaseUpdateWasLost() {
        reconciler.reconcile();
        order.setStatus("PENDING");
        env.getWorkflowClient().newUntypedWorkflowStub("order-" + order.getId()).getResult(String.class);
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("SUCCEEDED");
        assertThat(order.getResult()).contains("LABEL");
    }

    @Test
    void recordsBusinessRejection() {
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(false);
        reconciler.reconcile();
        env.getWorkflowClient().newUntypedWorkflowStub("order-" + order.getId()).getResult(String.class);
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("REJECTED");
    }

    @Test
    void recognizesRunningAndTerminatedWorkflows() {
        worker.suspendPolling();
        reconciler.reconcile();
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("PROCESSING");
        env.getWorkflowClient().newUntypedWorkflowStub("order-" + order.getId()).terminate("test");
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("FAILED");
        assertThat(order.getPaymentStatus()).isEqualTo("REVIEW");
    }

    @Test
    void compensatesConfirmedPaymentWhenWorkflowTerminates() {
        worker.suspendPolling();
        reconciler.reconcile();
        order.setPaymentStatus("APPROVED");
        env.getWorkflowClient().newUntypedWorkflowStub("order-" + order.getId()).terminate("test");
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("FAILED");
        verify(activities).refundPayment(order.getId().toString(), 10.0);
    }

    @Test
    void doesNotRestartAWorkflowPreviouslyMarkedAsStartedButMissing() {
        order.setStatus("PROCESSING");
        reconciler.reconcile();
        assertThat(order.getStatus()).isEqualTo("UNKNOWN");
        assertThat(order.getResult()).contains("verificação manual");
    }
}
