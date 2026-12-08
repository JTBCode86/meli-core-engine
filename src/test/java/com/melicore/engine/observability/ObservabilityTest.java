package com.melicore.engine.observability;

import com.melicore.engine.repository.OutboxRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import io.temporal.api.workflowservice.v1.GetSystemInfoRequest;
import io.temporal.api.workflowservice.v1.GetSystemInfoResponse;
import io.temporal.api.workflowservice.v1.WorkflowServiceGrpc;
import io.temporal.serviceclient.WorkflowServiceStubs;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.CompositeHealth;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.actuate.health.Status;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import org.mockito.ArgumentCaptor;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ObservabilityTest {

    private final OutboxRepository repository = mock(OutboxRepository.class);
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final CheckoutMetrics metrics = new CheckoutMetrics(registry, repository);

    @Test
    void alertCountersExistBeforeFirstFailure() {
        var prometheus = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        try {
            new CheckoutMetrics(prometheus, repository);
            assertThat(prometheus.scrape())
                    .contains("melicore_outbox_events_total{result=\"failed\",} 0.0")
                    .contains("melicore_outbox_events_total{result=\"dlq\",} 0.0")
                    .contains("melicore_kafka_dlq_published_total 0.0");
        } finally {
            prometheus.close();
        }
    }

    @Test
    void metricsCountEveryOutcomeAndExposePendingGauge() {
        when(repository.countByProcessedFalse()).thenReturn(7L);

        metrics.checkoutAccepted();
        metrics.outboxPublished();
        metrics.outboxDeadLettered();
        metrics.outboxFailed();
        metrics.paymentApproved();
        metrics.paymentDeclined();

        assertThat(metrics.count(CheckoutMetrics.CHECKOUT_REQUESTS, "outcome", "accepted")).isEqualTo(1);
        assertThat(metrics.count(CheckoutMetrics.OUTBOX_EVENTS, "result", "published")).isEqualTo(1);
        assertThat(metrics.count(CheckoutMetrics.OUTBOX_EVENTS, "result", "dlq")).isEqualTo(1);
        assertThat(metrics.count(CheckoutMetrics.OUTBOX_EVENTS, "result", "failed")).isEqualTo(1);
        assertThat(metrics.count(CheckoutMetrics.PAYMENTS, "result", "approved")).isEqualTo(1);
        assertThat(metrics.count(CheckoutMetrics.PAYMENTS, "result", "declined")).isEqualTo(1);
        assertThat(metrics.count(CheckoutMetrics.PAYMENTS, "result", "unknown")).isZero();
        assertThat(registry.get(CheckoutMetrics.OUTBOX_PENDING).gauge().value()).isEqualTo(7.0);
    }

    @Test
    void outboxHealthIsUpBelowThresholdAndDownAbove() {
        when(repository.countByProcessedFalse()).thenReturn(10L, 11L);
        OutboxHealthIndicator indicator = new OutboxHealthIndicator(repository, 10);

        assertThat(indicator.health().getStatus()).isEqualTo(Status.UP);
        Health down = indicator.health();
        assertThat(down.getStatus()).isEqualTo(Status.DOWN);
        assertThat(down.getDetails()).containsEntry("pending", 11L);
    }

    @Test
    void kafkaHealthIsUpWhenClusterResponds() {
        Admin admin = mock(Admin.class);
        DescribeClusterResult cluster = mock(DescribeClusterResult.class);
        when(admin.describeCluster()).thenReturn(cluster);
        when(cluster.clusterId()).thenReturn(KafkaFuture.completedFuture("cluster-1"));
        when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(List.<Node>of(new Node(1, "h", 9092))));

        Health health = new KafkaHealthIndicator(() -> admin).health();

        assertThat(health.getStatus()).isEqualTo(Status.UP);
        assertThat(health.getDetails()).containsEntry("clusterId", "cluster-1").containsEntry("nodes", 1);
    }

    @Test
    void kafkaHealthIsDownOnFailureAndOnInterruption() {
        Admin admin = mock(Admin.class);
        DescribeClusterResult cluster = mock(DescribeClusterResult.class);
        KafkaFutureImpl<String> failed = new KafkaFutureImpl<>();
        failed.completeExceptionally(new IllegalStateException("boom"));
        when(admin.describeCluster()).thenReturn(cluster);
        when(cluster.clusterId()).thenReturn(failed);

        assertThat(new KafkaHealthIndicator(() -> admin).health().getStatus()).isEqualTo(Status.DOWN);

        Thread.currentThread().interrupt();
        Health interrupted = new KafkaHealthIndicator(() -> admin).health();
        assertThat(Thread.interrupted()).isTrue();
        assertThat(interrupted.getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void kafkaHealthPublicConstructorBuildsAdminFromKafkaAdminProperties() {
        var kafkaAdmin = new org.springframework.kafka.core.KafkaAdmin(
                Map.of("bootstrap.servers", "localhost:1", "default.api.timeout.ms", "500",
                        "request.timeout.ms", "500"));

        Health health = new KafkaHealthIndicator(kafkaAdmin).health();

        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void temporalHealthReflectsServerAvailability() {
        WorkflowServiceStubs stubs = mock(WorkflowServiceStubs.class);
        WorkflowServiceGrpc.WorkflowServiceBlockingStub blocking =
                mock(WorkflowServiceGrpc.WorkflowServiceBlockingStub.class);
        when(stubs.blockingStub()).thenReturn(blocking);
        when(blocking.withDeadlineAfter(anyLong(), any(TimeUnit.class))).thenReturn(blocking);
        when(blocking.getSystemInfo(any(GetSystemInfoRequest.class)))
                .thenReturn(GetSystemInfoResponse.newBuilder().setServerVersion("1.22").build())
                .thenThrow(new IllegalStateException("unavailable"));
        TemporalHealthIndicator indicator = new TemporalHealthIndicator(stubs);

        Health up = indicator.health();
        assertThat(up.getStatus()).isEqualTo(Status.UP);
        assertThat(up.getDetails()).containsEntry("serverVersion", "1.22");
        assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
    }

    @Test
    void summaryAggregatesHealthAndMetrics() {
        metrics.checkoutAccepted();
        CompositeHealth composite = mock(CompositeHealth.class);
        when(composite.getStatus()).thenReturn(Status.UP);
        when(composite.getComponents()).thenReturn(Map.of("db", Health.up().build()));
        HealthEndpoint endpoint = mock(HealthEndpoint.class);
        when(endpoint.health()).thenReturn(composite);

        Map<String, Object> summary = new ObservabilitySummaryService(endpoint, metrics).summary();

        assertThat(summary).containsEntry("status", "UP");
        assertThat(section(summary, "components")).containsEntry("db", "UP");
        assertThat(section(summary, "checkout")).containsEntry("accepted", 1.0);
        assertThat(section(summary, "jvm")).containsKeys("heapUsedBytes", "heapMaxBytes", "uptimeSeconds", "threads");
    }

    @Test
    void summaryHandlesNonCompositeHealth() {
        HealthEndpoint endpoint = mock(HealthEndpoint.class);
        when(endpoint.health()).thenReturn(Health.down().build());

        Map<String, Object> summary = new ObservabilitySummaryService(endpoint, metrics).summary();

        assertThat(summary).containsEntry("status", "DOWN");
        assertThat(section(summary, "components")).isEmpty();
    }

    @Test
    void controllerServesSummary() throws Exception {
        ObservabilitySummaryService service = mock(ObservabilitySummaryService.class);
        when(service.summary()).thenReturn(Map.of("status", "UP"));
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new ObservabilityController(service)).build();

        mvc.perform(get("/api/v1/observability/summary"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    void historyQueriesFixedOneHourRangeAndReturnsPrometheusSeries() throws Exception {
        RestTemplateBuilder builder = mock(RestTemplateBuilder.class);
        RestTemplate client = mock(RestTemplate.class);
        when(builder.setConnectTimeout(any(Duration.class))).thenReturn(builder);
        when(builder.setReadTimeout(any(Duration.class))).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        var response = new ObjectMapper().readTree("""
                {"status":"success","data":{"resultType":"matrix","result":[
                  {"metric":{"series":"pending"},"values":[[123,"2"]]}]}}
                """);
        when(client.getForObject(any(URI.class), org.mockito.ArgumentMatchers.eq(com.fasterxml.jackson.databind.JsonNode.class)))
                .thenReturn(response);
        var controller = new ObservabilityHistoryController(builder, "http://prometheus:9090");

        var result = controller.history();
        assertThat(result.get("series")).isEqualTo(response.path("data").path("result"));
        ArgumentCaptor<URI> uri = ArgumentCaptor.forClass(URI.class);
        verify(client).getForObject(uri.capture(), org.mockito.ArgumentMatchers.eq(com.fasterxml.jackson.databind.JsonNode.class));
        var params = org.springframework.web.util.UriComponentsBuilder.fromUri(uri.getValue()).build().getQueryParams();
        assertThat(uri.getValue().getPath()).isEqualTo("/api/v1/query_range");
        assertThat(Long.parseLong(params.getFirst("end")) - Long.parseLong(params.getFirst("start"))).isEqualTo(3600);
        assertThat(result.get("end")).isEqualTo(Long.parseLong(params.getFirst("end")));
        assertThat(params.getFirst("step")).isEqualTo("60");
        assertThat(uri.getValue().toString()).contains("melicore_outbox_pending", "melicore_payments_total", "melicore_checkout_requests_total");
    }

    @Test
    void historyReturnsUnavailableForPrometheusErrorsAndInvalidResults() throws Exception {
        RestTemplateBuilder builder = mock(RestTemplateBuilder.class);
        RestTemplate client = mock(RestTemplate.class);
        when(builder.setConnectTimeout(any(Duration.class))).thenReturn(builder);
        when(builder.setReadTimeout(any(Duration.class))).thenReturn(builder);
        when(builder.build()).thenReturn(client);
        when(client.getForObject(any(URI.class), org.mockito.ArgumentMatchers.eq(com.fasterxml.jackson.databind.JsonNode.class)))
                .thenThrow(new ResourceAccessException("offline"))
                .thenReturn(new ObjectMapper().readTree("{\"status\":\"error\"}"));
        var controller = new ObservabilityHistoryController(builder, "http://prometheus:9090");

        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(controller::history).isInstanceOf(ResponseStatusException.class)
                    .satisfies(error -> assertThat(((ResponseStatusException) error).getStatusCode().value()).isEqualTo(503));
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> section(Map<String, Object> summary, String key) {
        return (Map<String, Object>) summary.get(key);
    }
}
