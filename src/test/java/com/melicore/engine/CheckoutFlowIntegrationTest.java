package com.melicore.engine;

import com.melicore.engine.saga.OrderActivitiesImpl;
import com.melicore.engine.saga.OrderWorkflowImpl;
import com.melicore.engine.scheduler.OutboxPoller;
import com.melicore.engine.service.CheckoutReconciler;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.client.WorkflowClient;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {"melicore.checkout.reconciler.enabled=true", "spring.kafka.admin.auto-create=false"})
@ActiveProfiles("test")
@AutoConfigureMockMvc
class CheckoutFlowIntegrationTest {
    @TestConfiguration
    static class TestTemporal {
        @Bean(destroyMethod = "close")
        TestWorkflowEnvironment testWorkflowEnvironment(OrderActivitiesImpl activities) {
            TestWorkflowEnvironment env = TestWorkflowEnvironment.newInstance();
            Worker worker = env.newWorker("CHECKOUT_TASK_QUEUE");
            worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
            worker.registerActivitiesImplementations(activities);
            env.start();
            return env;
        }

        @Bean
        @Primary
        WorkflowClient testWorkflowClient(TestWorkflowEnvironment env) {
            return env.getWorkflowClient();
        }
    }

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired CheckoutOrderRepository repository;
    @Autowired OutboxRepository outbox;
    @Autowired CheckoutReconciler reconciler;
    @Autowired TestWorkflowEnvironment env;
    @MockBean OutboxPoller outboxPoller;

    @Test
    void aboutPageAndNavigationRequireAuthentication() throws Exception {
        var auth = httpBasic("test-user", "test-only-password");
        for (String resource : new String[]{"/sobre.html", "/navigation.css", "/dashboard-charts.js"}) {
            mvc.perform(get(resource)).andExpect(status().isUnauthorized());
            mvc.perform(get(resource).with(auth)).andExpect(status().isOk());
        }
        mvc.perform(get("/api/v1/observability/history")).andExpect(status().isUnauthorized());
        mvc.perform(get("/sobre.html").with(auth))
                .andExpect(content().string(containsString("Desenvolva+ Semi Senior")));
    }

    @Test
    void authenticatedRetryPersistsOneOrderAndItsResult() throws Exception {
        var auth = httpBasic("test-user", "test-only-password");
        var csrfResponse = mvc.perform(get("/api/v1/csrf").with(auth)).andExpect(status().isOk()).andReturn();
        var token = json.readTree(csrfResponse.getResponse().getContentAsString());
        var session = (MockHttpSession) csrfResponse.getRequest().getSession(false);
        String header = token.get("headerName").asText();
        String value = token.get("token").asText();
        String payload = "{\"productId\":\"produto\",\"quantity\":2,\"amount\":25.00}";
        var first = mvc.perform(post("/api/v1/checkout").with(auth).session(session)
                        .header("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
                        .header(header, value).header("Idempotency-Key", "integration-key")
                        .contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isAccepted()).andReturn();
        String location = first.getResponse().getHeader("Location");
        var retry = mvc.perform(post("/api/v1/checkout").with(auth).session(session)
                        .header(header, value).header("Idempotency-Key", "integration-key")
                        .contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isAccepted()).andReturn();
        assertThat(retry.getResponse().getHeader("Location")).isEqualTo(location);
        assertThat(repository.count()).isEqualTo(1);
        String requestTrace = repository.findAll().get(0).getTraceparent();
        assertThat(requestTrace).contains("0123456789abcdef0123456789abcdef");
        mvc.perform(post("/api/v1/checkout").with(auth).session(session)
                        .header(header, value).header("Idempotency-Key", "integration-key")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"productId\":\"outro\"}"))
                .andExpect(status().isConflict());
        reconciler.reconcile();
        String workflowTrace = repository.findAll().get(0).getTraceparent();
        assertThat(workflowTrace).contains("0123456789abcdef0123456789abcdef").isNotEqualTo(requestTrace);
        String workflowId = location.substring(location.lastIndexOf('/') + 1);
        env.getWorkflowClient().newUntypedWorkflowStub(workflowId).getResult(String.class);
        assertThat(outbox.findAll()).singleElement().satisfies(event ->
                assertThat(event.getTraceparent()).contains("0123456789abcdef0123456789abcdef"));
        reconciler.reconcile();
        mvc.perform(get(location).with(auth)).andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.productId").value("produto"));
        mvc.perform(get("/api/v1/checkout").with(auth)).andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].workflowId").value(workflowId));
    }
}
