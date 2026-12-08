package com.melicore.engine;

import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.PaymentProjectionRepository;
import com.melicore.engine.saga.OrderActivitiesImpl;
import com.melicore.engine.saga.OrderWorkflowImpl;
import com.melicore.engine.scheduler.OutboxPoller;
import com.melicore.engine.service.CheckoutReconciler;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.temporal.client.WorkflowClient;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.mock.web.MockHttpSession;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "melicore.checkout.reconciler.enabled=true",
        "melicore.checkout.reconciler.delay-ms=600000",
        "melicore.kafka.consumer.enabled=true",
        "spring.kafka.admin.auto-create=false",
        "spring.datasource.url=jdbc:h2:mem:distributed-tracing;DB_CLOSE_DELAY=-1;MODE=PostgreSQL"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"orders.events", "orders.dlq"})
@AutoConfigureMockMvc
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class DistributedTracingIntegrationTest {
    static class CapturingExporter implements SpanExporter {
        final List<SpanData> spans = new CopyOnWriteArrayList<>();
        @Override public CompletableResultCode export(Collection<SpanData> batch) {
            spans.addAll(batch);
            return CompletableResultCode.ofSuccess();
        }
        @Override public CompletableResultCode flush() { return CompletableResultCode.ofSuccess(); }
        @Override public CompletableResultCode shutdown() { return CompletableResultCode.ofSuccess(); }
    }

    @TestConfiguration
    static class TracingAndTemporal {
        @Bean CapturingExporter capturingExporter() { return new CapturingExporter(); }
        @Bean(destroyMethod = "close")
        SdkTracerProvider testTracerProvider(CapturingExporter exporter) {
            return SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        }
        @Bean @Primary Tracer testTracer(SdkTracerProvider provider) { return provider.get("integration-test"); }
        @Bean(destroyMethod = "close")
        TestWorkflowEnvironment testWorkflowEnvironment(OrderActivitiesImpl activities) {
            TestWorkflowEnvironment env = TestWorkflowEnvironment.newInstance();
            Worker worker = env.newWorker("CHECKOUT_TASK_QUEUE");
            worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
            worker.registerActivitiesImplementations(activities);
            env.start();
            return env;
        }
        @Bean @Primary WorkflowClient testWorkflowClient(TestWorkflowEnvironment env) {
            return env.getWorkflowClient();
        }
    }

    @Autowired MockMvc mvc;
    @Autowired ObjectMapper json;
    @Autowired CheckoutOrderRepository orders;
    @Autowired PaymentProjectionRepository projections;
    @Autowired CheckoutReconciler reconciler;
    @Autowired OutboxPoller poller;
    @Autowired TestWorkflowEnvironment env;
    @Autowired CapturingExporter exporter;

    @Test
    void connectsRealHttpTemporalOutboxAndKafkaConsumerSpans() throws Exception {
        var auth = httpBasic("test-user", "test-only-password");
        var csrfResponse = mvc.perform(get("/api/v1/csrf").with(auth)).andExpect(status().isOk()).andReturn();
        var token = json.readTree(csrfResponse.getResponse().getContentAsString());
        var session = (MockHttpSession) csrfResponse.getRequest().getSession(false);
        var response = mvc.perform(post("/api/v1/checkout").with(auth).session(session)
                        .header(token.get("headerName").asText(), token.get("token").asText())
                        .header("Idempotency-Key", "distributed-trace")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":10.00}"))
                .andExpect(status().isAccepted()).andReturn();
        String workflowId = response.getResponse().getHeader("Location").substring("/api/v1/checkout/".length());
        var order = orders.findAll().get(0);
        String traceId = order.getTraceparent().split("-")[1];

        reconciler.reconcile();
        env.getWorkflowClient().newUntypedWorkflowStub(workflowId).getResult(String.class);
        poller.pollOutboxEvents();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(projections.findById(order.getId())).isPresent();
            assertThat(exporter.spans.stream().filter(span -> span.getTraceId().equals(traceId))
                    .map(SpanData::getName)).contains("checkout.request", "checkout.workflow.start",
                            "checkout.payment", "outbox.publish", "payment.project");
        });

        SpanData consume = span(traceId, "payment.project");
        SpanData publish = parent(traceId, consume);
        SpanData payment = parent(traceId, publish);
        SpanData workflow = parent(traceId, payment);
        SpanData request = parent(traceId, workflow);
        assertThat(publish.getName()).isEqualTo("outbox.publish");
        assertThat(payment.getName()).isEqualTo("checkout.payment");
        assertThat(workflow.getName()).isEqualTo("checkout.workflow.start");
        assertThat(request.getName()).isEqualTo("checkout.request");
        assertThat(workflow.getParentSpanId()).isEqualTo(request.getSpanId());
        assertThat(payment.getParentSpanId()).isEqualTo(workflow.getSpanId());
        assertThat(publish.getParentSpanId()).isEqualTo(payment.getSpanId());
        assertThat(consume.getParentSpanId()).isEqualTo(publish.getSpanId());
    }

    private SpanData span(String traceId, String name) {
        return exporter.spans.stream().filter(item -> item.getTraceId().equals(traceId) && item.getName().equals(name))
                .findFirst().orElseThrow();
    }

    private SpanData parent(String traceId, SpanData child) {
        return exporter.spans.stream().filter(item -> item.getTraceId().equals(traceId)
                && item.getSpanId().equals(child.getParentSpanId())).findFirst().orElseThrow();
    }
}
