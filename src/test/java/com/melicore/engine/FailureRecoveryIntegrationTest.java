package com.melicore.engine;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.repository.PaymentProjectionRepository;
import com.melicore.engine.repository.ProcessedPaymentEventRepository;
import com.melicore.engine.saga.OrderActivitiesImpl;
import com.melicore.engine.saga.OrderWorkflowImpl;
import com.melicore.engine.scheduler.OutboxPoller;
import com.melicore.engine.service.CheckoutOrderService;
import com.melicore.engine.service.CheckoutReconciler;
import com.melicore.engine.service.DeadLetterReplayService;
import com.melicore.engine.service.PaymentProjectionService;
import io.opentelemetry.api.trace.Tracer;
import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
        "melicore.kafka.consumer.enabled=true",
        "spring.kafka.admin.auto-create=false",
        "spring.datasource.url=jdbc:h2:mem:recovery-tests;DB_CLOSE_DELAY=-1;MODE=PostgreSQL"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"orders.events", "orders.dlq"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class FailureRecoveryIntegrationTest {
    static class FaultingDataSource extends AbstractDataSource {
        private final DataSource delegate;
        private final AtomicBoolean unavailable = new AtomicBoolean();

        FaultingDataSource(String url, String username, String password) {
            this.delegate = new DriverManagerDataSource(url, username, password);
        }

        void setUnavailable(boolean value) { unavailable.set(value); }

        @Override public Connection getConnection() throws SQLException {
            if (unavailable.get()) throw new SQLTransientConnectionException("simulated database outage");
            return delegate.getConnection();
        }

        @Override public Connection getConnection(String username, String password) throws SQLException {
            if (unavailable.get()) throw new SQLTransientConnectionException("simulated database outage");
            return delegate.getConnection(username, password);
        }
    }

    @TestConfiguration
    static class IsolatedDependencies {
        @Bean @Primary FaultingDataSource faultingDataSource(
                @Value("${spring.datasource.url}") String url,
                @Value("${spring.datasource.username}") String username,
                @Value("${spring.datasource.password}") String password) {
            return new FaultingDataSource(url, username, password);
        }

        @Bean(destroyMethod = "close")
        TestWorkflowEnvironment temporalEnvironment(OrderActivitiesImpl activities) {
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

    @Autowired FaultingDataSource database;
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
    @Autowired TestWorkflowEnvironment temporal;
    @MockBean OutboxPoller scheduledPoller;

    @AfterEach
    void restoreDatabase() {
        database.setUnavailable(false);
    }

    @Test
    void databaseOutageIsReportedAndCheckoutCanBeCreatedAfterRecovery() {
        String key = UUID.randomUUID().toString();
        database.setUnavailable(true);
        try {
            assertThatThrownBy(() -> checkout.create("test-user", key, "product", 1, new BigDecimal("10.00")))
                    .isInstanceOf(DataAccessResourceFailureException.class)
                    .hasRootCauseInstanceOf(SQLTransientConnectionException.class);
        } finally {
            database.setUnavailable(false);
        }
        assertThat(orders.findByOwnerAndIdempotencyKey("test-user", key)).isEmpty();
        CheckoutOrder order = checkout.create("test-user", key, "product", 1, new BigDecimal("10.00"));
        assertThat(checkout.create("test-user", key, "product", 1, new BigDecimal("10.00")).getId())
                .isEqualTo(order.getId());
        order.setStatus("SUCCEEDED");
        orders.saveAndFlush(order);
    }

    @Test
    void temporalOutageKeepsOrderPendingUntilServiceRecovers() throws Exception {
        CheckoutOrder order = checkout.create("test-user", UUID.randomUUID().toString(), "product", 1, new BigDecimal("10.00"));
        try (ServerSocket unavailable = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            var options = WorkflowServiceStubsOptions.newBuilder()
                    .setTarget("127.0.0.1:" + unavailable.getLocalPort()).setDisableHealthCheck(true).build();
            WorkflowServiceStubs stubs = WorkflowServiceStubs.newServiceStubs(options);
            try {
                var unreachable = new CheckoutReconciler(orders, WorkflowClient.newInstance(stubs), transactions, activities, tracer);
                unreachable.reconcile();
                assertThat(orders.findById(order.getId()).orElseThrow().getStatus()).isEqualTo("PENDING");
            } finally {
                stubs.shutdownNow();
            }
        }
        var recovered = new CheckoutReconciler(orders, temporal.getWorkflowClient(), transactions, activities, tracer);
        recovered.reconcile();
        temporal.getWorkflowClient().newUntypedWorkflowStub("order-" + order.getId()).getResult(String.class);
        recovered.reconcile();
        assertThat(orders.findById(order.getId()).orElseThrow().getStatus()).isEqualTo("SUCCEEDED");
        assertThat(outbox.findAll().stream()
                .filter(event -> event.getAggregateId().equals(order.getId().toString()))).hasSize(1);
    }

    @Test
    void kafkaOutageLeavesOutboxPendingAndRecoveryPublishesIt() throws Exception {
        jdbc.execute("CREATE ALIAS IF NOT EXISTS CLOCK_TIMESTAMP FOR \"com.melicore.engine.TestDatabaseClock.now\"");
        CheckoutOrder order = checkout.create("test-user", UUID.randomUUID().toString(), "product", 1, new BigDecimal("10.00"));
        assertThat(activities.processPayment(order.getId().toString(), 10.0)).isTrue();
        UUID eventId = outbox.findByProcessedFalse().stream()
                .filter(event -> event.getAggregateId().equals(order.getId().toString()))
                .findFirst().orElseThrow().getId();
        try (ServerSocket unavailable = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            var props = Map.<String, Object>of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "127.0.0.1:" + unavailable.getLocalPort(),
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.MAX_BLOCK_MS_CONFIG, 1000,
                    ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 1000,
                    ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 2000);
            var factory = new DefaultKafkaProducerFactory<String, String>(props);
            try {
                var unreachable = new OutboxPoller(outbox, new KafkaTemplate<>(factory), metrics, tracer);
                transactions.executeWithoutResult(status -> unreachable.pollOutboxEvents());
            } finally {
                factory.destroy();
            }
        }
        assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isFalse();
        jdbc.update("UPDATE outbox_events SET last_attempted_at = CURRENT_TIMESTAMP - INTERVAL '31' SECOND WHERE id = ?", eventId);
        var recovered = new OutboxPoller(outbox, kafka, metrics, tracer);
        transactions.executeWithoutResult(status -> recovered.pollOutboxEvents());
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(outbox.findById(eventId).orElseThrow().isProcessed()).isTrue();
            assertThat(projections.findById(order.getId())).isPresent();
        });
        assertThat(processed.findById(eventId)).isPresent();
    }

    @Test
    void databaseFailureDuringConsumptionGoesToDlqAndReplayIsIdempotent() throws Exception {
        listeners.getListenerContainers().forEach(container -> ContainerTestUtils.waitForAssignment(container, 1));
        UUID orderId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        TopicPartition dlq = new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 0);
        try (Consumer<String, String> consumer = consumers.createConsumer()) {
            consumer.assign(List.of(dlq));
            consumer.seekToEnd(List.of(dlq));
            consumer.position(dlq);
            var record = new ProducerRecord<String, String>(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, orderId.toString(),
                    "{\"orderId\":\"" + orderId + "\",\"status\":\"APPROVED\",\"amount\":10.00}");
            record.headers().add(PaymentProjectionService.EVENT_ID_HEADER, eventId.toString().getBytes(StandardCharsets.UTF_8));
            record.headers().add(PaymentProjectionService.EVENT_TYPE_HEADER, "PAYMENT_APPROVED".getBytes(StandardCharsets.UTF_8));
            database.setUnavailable(true);
            try {
                kafka.send(record).get(10, TimeUnit.SECONDS);
                AtomicReference<ConsumerRecord<String, String>> found = new AtomicReference<>();
                await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
                    consumer.poll(Duration.ofSeconds(1)).records(dlq).stream()
                            .filter(item -> orderId.toString().equals(item.key())).findFirst().ifPresent(found::set);
                    assertThat(found.get()).isNotNull();
                });
                database.setUnavailable(false);
                assertThat(projections.findById(orderId)).isEmpty();
                assertThat(processed.findById(eventId)).isEmpty();
                replay.replay(found.get().partition(), found.get().offset());
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    assertThat(projections.findById(orderId)).isPresent();
                    assertThat(processed.findById(eventId)).isPresent();
                });
                long processedCount = processed.count();
                TopicPartition events = new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 0);
                long previousEnd = consumer.endOffsets(List.of(events)).get(events);
                long previousDlqEnd = consumer.endOffsets(List.of(dlq)).get(dlq);
                replay.replay(found.get().partition(), found.get().offset());
                long replayEnd = consumer.endOffsets(List.of(events)).get(events);
                assertThat(replayEnd).isGreaterThan(previousEnd);
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    var committed = consumer.committed(events);
                    assertThat(committed).isNotNull();
                    assertThat(committed.offset()).isGreaterThanOrEqualTo(replayEnd);
                });
                assertThat(consumer.endOffsets(List.of(dlq)).get(dlq)).isEqualTo(previousDlqEnd);
                assertThat(processed.count()).isEqualTo(processedCount);
                assertThat(projections.findById(orderId).orElseThrow().getStatus()).isEqualTo("APPROVED");
            } finally {
                database.setUnavailable(false);
            }
        }
    }
}
