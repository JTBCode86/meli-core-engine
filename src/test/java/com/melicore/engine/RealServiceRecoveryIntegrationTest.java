package com.melicore.engine;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.repository.PaymentProjectionRepository;
import com.melicore.engine.repository.ProcessedPaymentEventRepository;
import com.melicore.engine.saga.OrderActivitiesImpl;
import com.melicore.engine.scheduler.OutboxPoller;
import com.melicore.engine.service.CheckoutOrderService;
import com.melicore.engine.service.CheckoutReconciler;
import com.melicore.engine.service.DeadLetterReplayService;
import com.melicore.engine.service.PaymentProjectionService;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.temporal.client.WorkflowClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@EnabledIfEnvironmentVariable(named = "MELICORE_REAL_RECOVERY_TESTS", matches = "true")
@Testcontainers
@SpringBootTest(properties = {
        "melicore.kafka.consumer.enabled=true",
        "temporal.worker.enabled=true",
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=validate",
        "spring.datasource.driver-class-name=org.postgresql.Driver",
        "spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
        "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect",
        "spring.datasource.hikari.connection-timeout=1500",
        "spring.datasource.hikari.validation-timeout=1000"
})
@ActiveProfiles("test")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class RealServiceRecoveryIntegrationTest {
    private static final Network NETWORK = Network.newNetwork();

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("melicore").withUsername("postgres").withPassword("recovery-test")
            .withUrlParam("socketTimeout", "2").withUrlParam("connectTimeout", "2")
            .withNetwork(NETWORK).withNetworkAliases("postgres");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

    @Container
    static final GenericContainer<?> TEMPORAL = new GenericContainer<>("temporalio/auto-setup:1.22.4")
            .withNetwork(NETWORK)
            .withEnv("DB", "postgres")
            .withEnv("DB_PORT", "5432")
            .withEnv("POSTGRES_USER", "postgres")
            .withEnv("POSTGRES_PWD", "recovery-test")
            .withEnv("POSTGRES_SEEDS", "postgres")
            .withExposedPorts(7233)
            .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(3)))
            .dependsOn(POSTGRES);

    @DynamicPropertySource
    static void serviceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("temporal.target", () -> TEMPORAL.getHost() + ":" + TEMPORAL.getMappedPort(7233));
    }

    @TestConfiguration
    static class ProducerConfiguration {
        @Bean(name = "openTelemetry", destroyMethod = "close")
        OpenTelemetrySdk testOpenTelemetry() {
            return OpenTelemetrySdk.builder().build();
        }

        @Bean(destroyMethod = "destroy")
        DefaultKafkaProducerFactory<String, String> recoveryProducerFactory() {
            return new DefaultKafkaProducerFactory<>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.MAX_BLOCK_MS_CONFIG, 1500,
                    ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000,
                    ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 2500));
        }

        @Bean @Primary
        KafkaTemplate<String, String> recoveryKafkaTemplate(DefaultKafkaProducerFactory<String, String> recoveryProducerFactory) {
            return new KafkaTemplate<>(recoveryProducerFactory);
        }
    }

    @Autowired CheckoutOrderService checkout;
    @Autowired CheckoutOrderRepository orders;
    @Autowired OutboxRepository outbox;
    @Autowired PaymentProjectionRepository projections;
    @Autowired ProcessedPaymentEventRepository processed;
    @Autowired OrderActivitiesImpl activities;
    @Autowired CheckoutMetrics metrics;
    @Autowired Tracer tracer;
    @Autowired TransactionTemplate transactions;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired ConsumerFactory<String, String> consumers;
    @Autowired DeadLetterReplayService replay;
    @Autowired KafkaListenerEndpointRegistry listeners;
    @Autowired WorkflowClient temporalClient;
    @MockBean OutboxPoller scheduledPoller;

    private OutboxPoller poller() {
        return new OutboxPoller(outbox, kafka, metrics, tracer);
    }

    private void poll() {
        transactions.executeWithoutResult(status -> poller().pollOutboxEvents());
    }

    private CheckoutOrder createOrder() {
        return checkout.create("test-user", UUID.randomUUID().toString(), "product", 1, new BigDecimal("10.00"));
    }

    private static void pause(GenericContainer<?> container) {
        container.getDockerClient().pauseContainerCmd(container.getContainerId()).exec();
    }

    private static void resume(GenericContainer<?> container) {
        container.getDockerClient().unpauseContainerCmd(container.getContainerId()).exec();
    }

    @Test
    @Order(1)
    void kafkaRecoversPendingOutboxAfterBrokerIsPaused() {
        CheckoutOrder order = createOrder();
        assertThat(activities.processPayment(order.getId().toString(), 10.0)).isTrue();
        UUID eventId = outbox.findByProcessedFalse().stream()
                .filter(event -> event.getAggregateId().equals(order.getId().toString()))
                .findFirst().orElseThrow().getId();
        pause(KAFKA);
        try {
            poll();
            assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isFalse();
        } finally {
            resume(KAFKA);
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            poll();
            assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isTrue();
            assertThat(projections.findById(order.getId())).isPresent();
            assertThat(processed.findById(eventId)).isPresent();
        });
        order.setStatus("SUCCEEDED");
        orders.saveAndFlush(order);
    }

    @Test
    @Order(2)
    void temporalRecoversPendingOrderAfterServerIsPaused() {
        CheckoutOrder order = createOrder();
        var reconciler = new CheckoutReconciler(orders, temporalClient, transactions, activities, tracer);
        pause(TEMPORAL);
        try {
            reconciler.reconcile();
            assertThat(orders.findById(order.getId()).orElseThrow().getStatus()).isEqualTo("PENDING");
        } finally {
            resume(TEMPORAL);
        }
        await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
            reconciler.reconcile();
            assertThat(orders.findById(order.getId()).orElseThrow().getStatus()).isEqualTo("SUCCEEDED");
        });
        assertThat(outbox.findAll().stream()
                .filter(event -> event.getAggregateId().equals(order.getId().toString()))).hasSize(1);
        poll();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(projections.findById(order.getId())).isPresent());
    }

    @Test
    @Order(3)
    void postgresRecoversAndDlqReplayIsIdempotentAfterDatabaseIsPaused() throws Exception {
        listeners.getListenerContainers().forEach(container -> ContainerTestUtils.waitForAssignment(container, 3));
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        List<TopicPartition> dlq = List.of(
                new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 0),
                new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 1),
                new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 2));
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            consumer.assign(dlq);
            consumer.seekToEnd(dlq);
            dlq.forEach(consumer::position);
            var record = new ProducerRecord<String, String>(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 0, orderId.toString(),
                    "{\"orderId\":\"" + orderId + "\",\"status\":\"APPROVED\",\"amount\":10.00}");
            record.headers().add(PaymentProjectionService.EVENT_ID_HEADER, eventId.toString().getBytes(StandardCharsets.UTF_8));
            record.headers().add(PaymentProjectionService.EVENT_TYPE_HEADER, "PAYMENT_APPROVED".getBytes(StandardCharsets.UTF_8));
            AtomicReference<ConsumerRecord<String, String>> found = new AtomicReference<>();
            pause(POSTGRES);
            try {
                kafka.send(record).get(10, TimeUnit.SECONDS);
                await().atMost(Duration.ofSeconds(75)).untilAsserted(() -> {
                    consumer.poll(Duration.ofSeconds(1)).forEach(item -> {
                        if (orderId.toString().equals(item.key())) found.set(item);
                    });
                    assertThat(found.get()).isNotNull();
                });
            } finally {
                resume(POSTGRES);
            }
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(projections.findById(orderId)).isEmpty();
                assertThat(processed.findById(eventId)).isEmpty();
            });
            replay.replay(found.get().partition(), found.get().offset());
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(projections.findById(orderId)).isPresent();
                assertThat(processed.findById(eventId)).isPresent();
            });
            long count = processed.count();
            List<TopicPartition> events = List.of(
                    new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 0),
                    new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 1),
                    new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 2));
            consumer.assign(events);
            consumer.seekToEnd(events);
            events.forEach(consumer::position);
            var oldDlqEnd = consumer.endOffsets(dlq);
            replay.replay(found.get().partition(), found.get().offset());
            AtomicReference<ConsumerRecord<String, String>> repeated = new AtomicReference<>();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                consumer.poll(Duration.ofSeconds(1)).forEach(item -> {
                    if (orderId.toString().equals(item.key())) repeated.set(item);
                });
                assertThat(repeated.get()).isNotNull();
            });
            TopicPartition replayPartition = new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, repeated.get().partition());
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                var committed = consumer.committed(replayPartition);
                assertThat(committed).isNotNull();
                assertThat(committed.offset()).isGreaterThan(repeated.get().offset());
            });
            assertThat(consumer.endOffsets(dlq)).isEqualTo(oldDlqEnd);
            assertThat(processed.count()).isEqualTo(count);
            assertThat(projections.findById(orderId).orElseThrow().getStatus()).isEqualTo("APPROVED");
        }
    }
}
