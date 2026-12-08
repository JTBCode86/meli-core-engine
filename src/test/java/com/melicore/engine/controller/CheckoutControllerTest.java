package com.melicore.engine.controller;

import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.saga.OrderActivities;
import com.melicore.engine.saga.OrderWorkflowImpl;
import io.grpc.Status;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.UUID;

import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CheckoutControllerTest {

    private TestWorkflowEnvironment env;
    private CheckoutMetrics metrics;
    private MockMvc mvc;
    private OrderActivities activities;
    private Worker worker;

    @BeforeEach
    void setUp() {
        env = TestWorkflowEnvironment.newInstance();
        worker = env.newWorker("CHECKOUT_TASK_QUEUE");
        worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
        activities = mock(OrderActivities.class, org.mockito.Mockito.withSettings().withoutAnnotations());
        when(activities.reserveStock(anyString(), anyString(), anyInt())).thenReturn(true);
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(true);
        worker.registerActivitiesImplementations(activities);
        env.start();

        metrics = mock(CheckoutMetrics.class);
        mvc = MockMvcBuilders.standaloneSetup(new CheckoutController(env.getWorkflowClient(), metrics)).build();
    }

    @AfterEach
    void tearDown() {
        env.close();
    }

    @Test
    void acceptsValidCheckout() throws Exception {
        mvc.perform(post("/api/v1/checkout").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":10.5,\"customerId\":\"c1\",\"productId\":\"p1\",\"quantity\":2}"))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", org.hamcrest.Matchers.startsWith("/api/v1/checkout/order-")))
                .andExpect(content().string(org.hamcrest.Matchers.startsWith("SUCCESS: Workflow started with ID order-")));
        verify(metrics).checkoutAccepted();
    }

    @Test
    void appliesDefaultsWhenFieldsAreMissing() throws Exception {
        mvc.perform(post("/api/v1/checkout").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isAccepted());
        verify(metrics).checkoutAccepted();
    }

    @Test
    void rejectsNonPositiveValues() throws Exception {
        mvc.perform(post("/api/v1/checkout").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":-1,\"quantity\":0}"))
                .andExpect(status().isBadRequest());
        verify(metrics, never()).checkoutAccepted();
    }

    @Test
    void retrievesSuccessfulCheckout() throws Exception {
        String location = mvc.perform(post("/api/v1/checkout").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":10,\"quantity\":1}"))
                .andReturn().getResponse().getHeader("Location");
        String workflowId = location.substring(location.lastIndexOf('/') + 1);
        env.getWorkflowClient().newUntypedWorkflowStub(workflowId).getResult(String.class);
        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.workflowId").value(workflowId))
                .andExpect(jsonPath("$.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.result").value(org.hamcrest.Matchers.startsWith("SUCCESS")));
    }

    @Test
    void reportsBusinessRejectionSeparatelyFromWorkflowCompletion() throws Exception {
        when(activities.processPayment(anyString(), anyDouble())).thenReturn(false);
        String location = mvc.perform(post("/api/v1/checkout").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":10,\"quantity\":1}"))
                .andReturn().getResponse().getHeader("Location");
        String workflowId = location.substring(location.lastIndexOf('/') + 1);
        env.getWorkflowClient().newUntypedWorkflowStub(workflowId).getResult(String.class);
        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("REJECTED"))
                .andExpect(jsonPath("$.result").value(org.hamcrest.Matchers.startsWith("FAILED")));
    }

    @Test
    void rejectsMalformedAndUnknownWorkflowIds() throws Exception {
        mvc.perform(get("/api/v1/checkout/not-an-order")).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/checkout/order-" + UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @Test
    void reportsRunningAndTerminatedWorkflows() throws Exception {
        worker.suspendPolling();
        String location = mvc.perform(post("/api/v1/checkout").contentType(MediaType.APPLICATION_JSON)
                        .content("{}"))
                .andReturn().getResponse().getHeader("Location");
        String workflowId = location.substring(location.lastIndexOf('/') + 1);
        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PROCESSING"));

        env.getWorkflowClient().newUntypedWorkflowStub(workflowId).terminate("test");
        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("FAILED"));
    }

    @Test
    void reportsTemporalUnavailable() throws Exception {
        WorkflowClient client = mock(WorkflowClient.class, RETURNS_DEEP_STUBS);
        when(client.getOptions()).thenReturn(WorkflowClientOptions.newBuilder().setNamespace("default").build());
        when(client.getWorkflowServiceStubs().blockingStub().describeWorkflowExecution(any()))
                .thenThrow(Status.UNAVAILABLE.asRuntimeException());
        MockMvc unavailableMvc = MockMvcBuilders.standaloneSetup(new CheckoutController(client, metrics)).build();
        unavailableMvc.perform(get("/api/v1/checkout/order-" + UUID.randomUUID()))
                .andExpect(status().isServiceUnavailable());
    }
}
