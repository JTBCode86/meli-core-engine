package com.melicore.engine.saga;

import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OrderWorkflowImplTest {

    private TestWorkflowEnvironment env;
    private OrderActivities activities;
    private OrderWorkflow workflow;

    @BeforeEach
    void setUp() {
        env = TestWorkflowEnvironment.newInstance();
        Worker worker = env.newWorker("TEST_QUEUE");
        worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
        activities = mock(OrderActivities.class, org.mockito.Mockito.withSettings().withoutAnnotations());
        worker.registerActivitiesImplementations(activities);
        env.start();
        workflow = env.getWorkflowClient().newWorkflowStub(OrderWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue("TEST_QUEUE").build());
    }

    @AfterEach
    void tearDown() {
        env.close();
    }

    @Test
    void happyPathGeneratesShippingLabel() {
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenReturn(true);
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(true);
        when(activities.generateShippingLabel(anyString())).thenReturn("LBL-1");

        assertThat(workflow.processOrder("o1", "p1", 1, 10.0)).contains("SUCCESS").contains("LBL-1");
    }

    @Test
    void outOfStockFailsFast() {
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenReturn(false);

        assertThat(workflow.processOrder("o1", "p1", 1, 10.0)).startsWith("FAILED - Estoque");
        verify(activities, never()).processPayment(anyString(), anyDouble());
    }

    @Test
    void declinedPaymentReleasesStock() {
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenReturn(true);
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(false);

        assertThat(workflow.processOrder("o1", "p1", 2, 10.0)).startsWith("FAILED - Pagamento");
        verify(activities).releaseStock("o1", "p1", 2);
    }

    @Test
    void unexpectedFailureCompensatesAndPropagates() {
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenReturn(true);
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(true);
        when(activities.generateShippingLabel(anyString())).thenThrow(new IllegalStateException("label down"));

        assertThatThrownBy(() -> workflow.processOrder("o1", "p1", 1, 10.0)).isNotNull();
        verify(activities).refundPayment("o1", 10.0);
        verify(activities).releaseStock("o1", "p1", 1);
    }

    @Test
    void failureBeforeStockReservationSkipsCompensation() {
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenThrow(new IllegalStateException("x"));

        assertThatThrownBy(() -> workflow.processOrder("o1", "p1", 1, 10.0)).isNotNull();
        verify(activities, never()).refundPayment(anyString(), anyDouble());
        verify(activities, never()).releaseStock(anyString(), anyString(), anyInt());
    }
}
