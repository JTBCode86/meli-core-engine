package com.melicore.engine.controller;

import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.saga.OrderActivities;
import com.melicore.engine.saga.OrderWorkflowImpl;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class CheckoutControllerTest {

    private TestWorkflowEnvironment env;
    private CheckoutMetrics metrics;
    private MockMvc mvc;

    @BeforeEach
    void setUp() {
        env = TestWorkflowEnvironment.newInstance();
        Worker worker = env.newWorker("CHECKOUT_TASK_QUEUE");
        worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
        OrderActivities activities = mock(OrderActivities.class, org.mockito.Mockito.withSettings().withoutAnnotations());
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
}
