package com.melicore.engine.config;

import com.melicore.engine.saga.OrderActivitiesImpl;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.WorkerFactory;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class ConfigTest {

    @Test
    void kafkaConfigBuildsFactoriesWithDurabilitySettings() {
        KafkaConfig config = new KafkaConfig();
        ReflectionTestUtils.setField(config, "bootstrapServers", "localhost:9092");

        ProducerFactory<String, String> producer = config.producerFactory();
        KafkaTemplate<String, String> template = config.kafkaTemplate();
        ConsumerFactory<String, String> consumer = config.consumerFactory();
        ConcurrentKafkaListenerContainerFactory<String, String> listener =
                config.kafkaListenerContainerFactory(template);

        assertThat(producer.getConfigurationProperties()).containsEntry("acks", "all");
        assertThat(template.getProducerFactory()).isNotNull();
        assertThat(consumer.getConfigurationProperties()).containsEntry("group.id", "melicore-checkout-group");
        assertThat(listener.getConsumerFactory()).isNotNull();
    }

    @Test
    void kafkaTopicsAreDefined() {
        KafkaTopicConfig config = new KafkaTopicConfig();

        NewTopic events = config.ordersEventsTopic();
        NewTopic dlq = config.ordersDlqTopic();

        assertThat(events.name()).isEqualTo(KafkaTopicConfig.ORDERS_EVENTS_TOPIC);
        assertThat(dlq.name()).isEqualTo(KafkaTopicConfig.ORDERS_DLQ_TOPIC);
        assertThat(events.numPartitions()).isEqualTo(3);
    }

    @Test
    void openTelemetryBeansCanBeCreatedAndClosed() {
        OpenTelemetryConfig config = new OpenTelemetryConfig();
        ReflectionTestUtils.setField(config, "otlpEndpoint", "http://localhost:4317");

        try (var first = config.openTelemetry(); var second = config.openTelemetry()) {
            Tracer tracer = config.tracer(second);
            assertThat(first).isNotNull();
            assertThat(tracer).isNotNull();
            assertThat(config.checkoutTracingFilter(tracer)).isNotNull();
        }
    }

    @Test
    void temporalConfigBuildsClientAndManagesWorkerLifecycle() {
        TemporalConfig config = new TemporalConfig();
        ReflectionTestUtils.setField(config, "temporalTarget", "127.0.0.1:7233");

        WorkflowServiceStubs stubs = config.workflowServiceStubs();
        WorkflowClient lazyClient = config.workflowClient(stubs);
        assertThat(lazyClient).isNotNull();
        stubs.shutdownNow();

        config.destroy();

        try (TestWorkflowEnvironment env = TestWorkflowEnvironment.newInstance()) {
            WorkerFactory factory = config.workerFactory(env.getWorkflowClient(), mock(OrderActivitiesImpl.class, org.mockito.Mockito.withSettings().withoutAnnotations()));
            assertThat(factory.isStarted()).isTrue();
            config.destroy();
            assertThat(factory.isShutdown()).isTrue();
        }
    }
}
