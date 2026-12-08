package com.melicore.engine;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.domain.OutboxEvent;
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
import com.fasterxml.jackson.databind.ObjectMapper;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.CannotCreateTransactionException;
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
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.CookieManager;
import java.net.ConnectException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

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
    static final PostgreSQLContainer<?> POSTGRES = postgres();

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

    private static PostgreSQLContainer<?> postgres() {
        int port;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException("Nao foi possivel escolher uma porta para o PostgreSQL de teste", e);
        }
        PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
                .withDatabaseName("melicore").withUsername("postgres").withPassword("recovery-test")
                .withUrlParam("socketTimeout", "5").withUrlParam("connectTimeout", "2")
                .withNetwork(NETWORK).withNetworkAliases("postgres");
        postgres.setPortBindings(List.of("127.0.0.1:" + port + ":5432"));
        return postgres;
    }

    @DynamicPropertySource
    static void serviceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.flyway.url", RealServiceRecoveryIntegrationTest::migrationUrl);
        registry.add("spring.flyway.user", POSTGRES::getUsername);
        registry.add("spring.flyway.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("temporal.target", () -> TEMPORAL.getHost() + ":" + TEMPORAL.getMappedPort(7233));
    }

    private static String migrationUrl() {
        return POSTGRES.getJdbcUrl().replace("socketTimeout=5", "socketTimeout=30");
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
    @Autowired JdbcTemplate jdbc;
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

    @Test
    @Order(4)
    @SuppressWarnings("unchecked")
    void concurrentPollersClaimDifferentBoundedBatches() throws Exception {
        List<OutboxEvent> events = new ArrayList<>();
        for (int i = 0; i < 26; i++) {
            String orderId = UUID.randomUUID().toString();
            events.add(new OutboxEvent("ORDER", orderId, "PAYMENT_APPROVED",
                    "{\"orderId\":\"" + orderId + "\",\"status\":\"APPROVED\",\"amount\":10.00}"));
        }
        outbox.saveAllAndFlush(events);
        Set<UUID> eventIds = new HashSet<>();
        events.forEach(event -> eventIds.add(event.getId()));

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        AtomicBoolean firstSend = new AtomicBoolean(true);
        KafkaTemplate<String, String> slowKafka = mock(KafkaTemplate.class);
        when(slowKafka.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            if (firstSend.compareAndSet(true, false)) {
                entered.countDown();
                if (!release.await(20, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Publicacao de teste nao foi liberada");
                }
            }
            ProducerRecord<String, String> record = invocation.getArgument(0);
            return kafka.send(record);
        });
        var executor = Executors.newFixedThreadPool(2);
        try {
            var first = executor.submit(() -> transactions.executeWithoutResult(status ->
                    new OutboxPoller(outbox, slowKafka, metrics, tracer).pollOutboxEvents()));
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            var second = executor.submit(this::poll);
            second.get(10, TimeUnit.SECONDS);
            assertThat(outbox.findAllById(eventIds).stream().filter(OutboxEvent::isProcessed)).hasSize(1);
            release.countDown();
            first.get(30, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
        assertThat(outbox.findAllById(eventIds)).allMatch(OutboxEvent::isProcessed);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(processed.findAllById(eventIds)).hasSize(26));
    }

    @Test
    @Order(5)
    @SuppressWarnings("unchecked")
    void failedEventsDoNotStarveNeverAttemptedEvents() {
        List<OutboxEvent> events = new ArrayList<>();
        LocalDateTime created = LocalDateTime.now().minusMinutes(1);
        for (int i = 0; i < 26; i++) {
            OutboxEvent event = new OutboxEvent("ORDER", UUID.randomUUID().toString(), "PAYMENT_APPROVED", "{}");
            event.setCreatedAt(created.plusSeconds(i));
            events.add(event);
        }
        outbox.saveAllAndFlush(events);
        List<UUID> ids = events.stream().map(OutboxEvent::getId).toList();
        KafkaTemplate<String, String> failing = mock(KafkaTemplate.class);
        when(failing.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("simulated failure")));
        KafkaTemplate<String, String> succeeding = mock(KafkaTemplate.class);
        when(succeeding.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        try {
            transactions.executeWithoutResult(status ->
            {
                jdbc.execute("SELECT pg_sleep(1)");
                new OutboxPoller(outbox, failing, metrics, tracer).pollOutboxEvents();
                Integer updatedAfterStart = jdbc.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE last_attempted_at > "
                                + "CURRENT_TIMESTAMP + INTERVAL '0.5' SECOND", Integer.class);
                assertThat(updatedAfterStart).isGreaterThanOrEqualTo(25);
            });
            assertThat(outbox.findAllById(ids)).noneMatch(OutboxEvent::isProcessed);
            List<OutboxEvent> nextBatch = transactions.execute(status -> outbox.findPendingBatchForUpdate());
            assertThat(nextBatch).isNotNull().hasSize(1);
            assertThat(nextBatch.get(0).getId()).isEqualTo(events.get(25).getId());
            transactions.executeWithoutResult(status ->
                    new OutboxPoller(outbox, succeeding, metrics, tracer).pollOutboxEvents());
            assertThat(outbox.findById(events.get(25).getId()).orElseThrow().isProcessed()).isTrue();
            assertThat(outbox.findAllById(ids).stream().filter(OutboxEvent::isProcessed)).hasSize(1);
            List<OutboxEvent> coolingDown = transactions.execute(status -> outbox.findPendingBatchForUpdate());
            assertThat(coolingDown).isEmpty();
            jdbc.update("UPDATE outbox_events SET last_attempted_at = CURRENT_TIMESTAMP - INTERVAL '31' SECOND "
                    + "WHERE id IN (" + String.join(",", java.util.Collections.nCopies(ids.size(), "?")) + ")",
                    ids.toArray());
            transactions.executeWithoutResult(status ->
                    new OutboxPoller(outbox, succeeding, metrics, tracer).pollOutboxEvents());
            assertThat(outbox.findAllById(ids)).allMatch(OutboxEvent::isProcessed);
        } finally {
            outbox.deleteAllByIdInBatch(ids);
        }
    }

    @Test
    @Order(6)
    void databaseCrashAfterKafkaAcknowledgementLeavesEventForIdempotentRetry() throws Exception {
        CheckoutOrder order = createOrder();
        assertThat(activities.processPayment(order.getId().toString(), 10.0)).isTrue();
        UUID eventId = outbox.findByProcessedFalse().stream()
                .filter(event -> event.getAggregateId().equals(order.getId().toString()))
                .findFirst().orElseThrow().getId();
        long processedBefore = processed.count();
        List<TopicPartition> partitions = List.of(
                new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 0),
                new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 1),
                new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 2));
        listeners.getListenerContainers().forEach(container -> container.pause());
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            await().atMost(Duration.ofSeconds(20)).until(() ->
                    listeners.getListenerContainers().stream().allMatch(container -> container.isContainerPaused()));
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            partitions.forEach(consumer::position);
            List<TopicPartition> dlq = List.of(
                    new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 0),
                    new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 1),
                    new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 2));
            var dlqEnd = consumer.endOffsets(dlq);
            AtomicBoolean killed = new AtomicBoolean();
            try {
                assertThatThrownBy(() -> transactions.executeWithoutResult(status -> {
                    poller().pollOutboxEvents();
                    POSTGRES.getDockerClient().killContainerCmd(POSTGRES.getContainerId()).withSignal("KILL").exec();
                    killed.set(true);
                })).isInstanceOf(RuntimeException.class);
                assertThat(killed).isTrue();
            } finally {
                if (killed.get()) POSTGRES.getDockerClient().startContainerCmd(POSTGRES.getContainerId()).exec();
            }
            await().ignoreException(CannotCreateTransactionException.class).atMost(Duration.ofSeconds(45)).untilAsserted(() ->
                    assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isFalse());
            poll();
            assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isTrue();
            List<ConsumerRecord<String, String>> copies = new ArrayList<>();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                consumer.poll(Duration.ofSeconds(1)).forEach(item -> {
                    if (order.getId().toString().equals(item.key())) copies.add(item);
                });
                assertThat(copies).hasSize(2);
            });
            assertThat(copies).allSatisfy(copy ->
                    assertThat(new String(copy.headers().lastHeader(PaymentProjectionService.EVENT_ID_HEADER).value(),
                            StandardCharsets.UTF_8)).isEqualTo(eventId.toString()));
            listeners.getListenerContainers().forEach(container -> container.resume());
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
                assertThat(processed.findById(eventId)).isPresent();
                assertThat(projections.findById(order.getId())).isPresent();
                for (ConsumerRecord<String, String> copy : copies) {
                    var committed = consumer.committed(new TopicPartition(copy.topic(), copy.partition()));
                    assertThat(committed).isNotNull();
                    assertThat(committed.offset()).isGreaterThan(copy.offset());
                }
            });
            assertThat(processed.findAllById(List.of(eventId))).hasSize(1);
            assertThat(processed.count()).isEqualTo(processedBefore + 1);
            assertThat(consumer.endOffsets(dlq)).isEqualTo(dlqEnd);
        } finally {
            listeners.getListenerContainers().forEach(container -> container.resume());
        }
    }

    @Test
    @Order(7)
    void applicationProcessCrashAfterAcknowledgementIsRecovered() throws Exception {
        CheckoutOrder order = createOrder();
        assertThat(activities.processPayment(order.getId().toString(), 10.0)).isTrue();
        UUID eventId = outbox.findByProcessedFalse().stream()
                .filter(event -> event.getAggregateId().equals(order.getId().toString()))
                .findFirst().orElseThrow().getId();
        List<TopicPartition> partitions = List.of(
                new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 0),
                new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 1),
                new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 2));
        Path output = Files.createTempFile("outbox-crash-process-", ".log");
        Process child = null;
        listeners.getListenerContainers().forEach(container -> container.pause());
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            await().atMost(Duration.ofSeconds(20)).until(() ->
                    listeners.getListenerContainers().stream().allMatch(container -> container.isContainerPaused()));
            consumer.assign(partitions);
            consumer.seekToEnd(partitions);
            partitions.forEach(consumer::position);
            child = startPollerProcess(output, true);
            assertThat(child.waitFor(120, TimeUnit.SECONDS)).as("child startup and abrupt exit").isTrue();
            assertThat(child.exitValue()).as(Files.readString(output)).isEqualTo(42);
            assertThat(Files.readString(output)).contains("CRASH_AFTER_PUBLISH");
            assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isFalse();
            child = startPollerProcess(output, false);
            assertThat(child.waitFor(120, TimeUnit.SECONDS)).as("replacement process").isTrue();
            assertThat(child.exitValue()).as(Files.readString(output)).isZero();
            assertThat(Files.readString(output)).contains("PUBLISH_COMMITTED");
            assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isTrue();
            List<ConsumerRecord<String, String>> copies = new ArrayList<>();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                consumer.poll(Duration.ofSeconds(1)).forEach(item -> {
                    if (order.getId().toString().equals(item.key())) copies.add(item);
                });
                assertThat(copies).hasSize(2);
            });
            assertThat(copies).allSatisfy(copy ->
                    assertThat(new String(copy.headers().lastHeader(PaymentProjectionService.EVENT_ID_HEADER).value(),
                            StandardCharsets.UTF_8)).isEqualTo(eventId.toString()));
            listeners.getListenerContainers().forEach(container -> container.resume());
            await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
                assertThat(processed.findById(eventId)).isPresent();
                assertThat(projections.findById(order.getId())).isPresent();
                for (ConsumerRecord<String, String> copy : copies) {
                    var committed = consumer.committed(new TopicPartition(copy.topic(), copy.partition()));
                    assertThat(committed).isNotNull();
                    assertThat(committed.offset()).isGreaterThan(copy.offset());
                }
            });
            assertThat(processed.findAllById(List.of(eventId))).hasSize(1);
        } finally {
            if (child != null && child.isAlive()) child.destroyForcibly().waitFor();
            listeners.getListenerContainers().forEach(container -> container.resume());
            deleteProcessLog(output);
        }
    }

    private Process startPollerProcess(Path output, boolean crash) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        return new ProcessBuilder(java, "-Dmelicore.test.haltAfterPublish=" + crash,
                "-cp", System.getProperty("surefire.test.class.path"), OutboxCrashProcess.class.getName(),
                "--spring.profiles.active=test", "--server.port=0",
                "--melicore.outbox.poller.enabled=false",
                "--spring.flyway.enabled=true", "--spring.jpa.hibernate.ddl-auto=validate",
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
                "--spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect",
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=" + POSTGRES.getUsername(),
                "--spring.datasource.password=" + POSTGRES.getPassword(),
                "--spring.flyway.url=" + migrationUrl(),
                "--spring.flyway.user=" + POSTGRES.getUsername(),
                "--spring.flyway.password=" + POSTGRES.getPassword(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--temporal.target=" + TEMPORAL.getHost() + ":" + TEMPORAL.getMappedPort(7233))
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
    }

    @Test
    @Order(8)
    @EnabledIfEnvironmentVariable(named = "MELICORE_LOAD_TESTS", matches = "true")
    void isolatedConcurrentCheckoutLoadMeetsDidacticThresholds() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            port = socket.getLocalPort();
        }
        Path output = Files.createTempFile("checkout-load-process-", ".log");
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process app = new ProcessBuilder(java, "-cp", System.getProperty("surefire.test.class.path"),
                CheckoutEngineApplication.class.getName(),
                "--spring.profiles.active=test", "--server.port=" + port,
                "--spring.flyway.enabled=true", "--spring.jpa.hibernate.ddl-auto=validate",
                "--spring.datasource.driver-class-name=org.postgresql.Driver",
                "--spring.jpa.database-platform=org.hibernate.dialect.PostgreSQLDialect",
                "--spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect",
                "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                "--spring.datasource.username=" + POSTGRES.getUsername(),
                "--spring.datasource.password=" + POSTGRES.getPassword(),
                "--spring.flyway.url=" + migrationUrl(),
                "--spring.flyway.user=" + POSTGRES.getUsername(),
                "--spring.flyway.password=" + POSTGRES.getPassword(),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--temporal.target=" + TEMPORAL.getHost() + ":" + TEMPORAL.getMappedPort(7233),
                "--temporal.worker.enabled=true", "--melicore.checkout.reconciler.enabled=true",
                "--melicore.kafka.consumer.enabled=true")
                .redirectErrorStream(true).redirectOutput(output.toFile()).start();
        var executor = Executors.newFixedThreadPool(8);
        try {
            URI base = URI.create("http://127.0.0.1:" + port);
            HttpClient probe = HttpClient.newHttpClient();
            await().atMost(Duration.ofSeconds(120)).until(() -> {
                if (!app.isAlive()) throw new IllegalStateException(Files.readString(output));
                try {
                    return probe.send(HttpRequest.newBuilder(base.resolve("/actuator/health/liveness"))
                            .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.discarding())
                            .statusCode() == 200;
                } catch (ConnectException | HttpTimeoutException e) {
                    return false;
                }
            });
            String authorization = "Basic " + Base64.getEncoder()
                    .encodeToString("test-user:test-only-password".getBytes(StandardCharsets.UTF_8));
            var start = new CountDownLatch(1);
            List<java.util.concurrent.Future<List<LoadResult>>> workers = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                workers.add(executor.submit(() -> {
                    HttpClient client = HttpClient.newBuilder().cookieHandler(new CookieManager()).build();
                    HttpResponse<String> csrf = client.send(HttpRequest.newBuilder(base.resolve("/api/v1/csrf"))
                            .header("Authorization", authorization).GET().build(), HttpResponse.BodyHandlers.ofString());
                    if (csrf.statusCode() != 200) throw new IllegalStateException("CSRF HTTP " + csrf.statusCode());
                    var token = new ObjectMapper().readTree(csrf.body());
                    start.await();
                    List<LoadResult> results = new ArrayList<>();
                    for (int j = 0; j < 10; j++) {
                        HttpRequest request = HttpRequest.newBuilder(base.resolve("/api/v1/checkout"))
                                .timeout(Duration.ofSeconds(10)).header("Authorization", authorization)
                                .header("Content-Type", "application/json")
                                .header("Idempotency-Key", UUID.randomUUID().toString())
                                .header(token.get("headerName").asText(), token.get("token").asText())
                                .POST(HttpRequest.BodyPublishers.ofString(
                                        "{\"productId\":\"load-test\",\"quantity\":1,\"amount\":10.00}")).build();
                        long before = System.nanoTime();
                        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                        results.add(new LoadResult(response.statusCode(), Duration.ofNanos(System.nanoTime() - before)));
                    }
                    return results;
                }));
            }
            start.countDown();
            List<LoadResult> results = new ArrayList<>();
            for (var worker : workers) results.addAll(worker.get(120, TimeUnit.SECONDS));
            long accepted = results.stream().filter(result -> result.status() == 202).count();
            List<Long> latencies = results.stream().map(result -> result.duration().toMillis()).sorted().toList();
            long p95 = latencies.get((int) Math.ceil(latencies.size() * 0.95) - 1);
            System.out.printf("Load: %d/80 accepted; p95=%dms%n", accepted, p95);
            assertThat(results).hasSize(80);
            assertThat(accepted).isGreaterThanOrEqualTo(76);
            assertThat(p95).isLessThan(3000);
        } finally {
            executor.shutdownNow();
            app.destroy();
            if (!app.waitFor(10, TimeUnit.SECONDS)) app.destroyForcibly().waitFor();
            deleteProcessLog(output);
        }
    }

    private record LoadResult(int status, Duration duration) {}

    private static void deleteProcessLog(Path output) throws IOException {
        try {
            Files.deleteIfExists(output);
        } catch (java.nio.file.FileSystemException e) {
            System.err.println("Could not remove child process log immediately: " + e);
            output.toFile().deleteOnExit();
        }
    }
}
