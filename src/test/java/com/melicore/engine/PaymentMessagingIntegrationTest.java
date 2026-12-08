package com.melicore.engine;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.domain.PaymentProjection;
import com.melicore.engine.observability.CheckoutMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.PaymentProjectionRepository;
import com.melicore.engine.repository.ProcessedPaymentEventRepository;
import com.melicore.engine.saga.OrderActivitiesImpl;
import com.melicore.engine.scheduler.OutboxPoller;
import com.melicore.engine.service.DeadLetterReplayService;
import com.melicore.engine.service.PaymentProjectionService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(properties = {
        "melicore.kafka.consumer.enabled=true",
        "spring.kafka.admin.auto-create=false",
        "spring.datasource.url=jdbc:h2:mem:messaging;DB_CLOSE_DELAY=-1;MODE=PostgreSQL"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"orders.events", "orders.dlq"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PaymentMessagingIntegrationTest {
    @Autowired OrderActivitiesImpl activities;
    @Autowired CheckoutOrderRepository orders;
    @Autowired OutboxPoller poller;
    @Autowired PaymentProjectionRepository projections;
    @Autowired ProcessedPaymentEventRepository processed;
    @Autowired DeadLetterReplayService replay;
    @Autowired ConsumerFactory<String, String> consumerFactory;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired MeterRegistry metrics;

    @Test
    void publishesProjectsAndManuallyReplaysWithoutDuplicateEffects() throws Exception {
        CheckoutOrder order = orders.saveAndFlush(new CheckoutOrder("user", "messaging-key", "p", 1, new BigDecimal("10.00")));
        order.setTraceparent("00-0123456789abcdef0123456789abcdef-0123456789abcdef-01");
        order.setTracestate("vendor=value");
        orders.saveAndFlush(order);
        String id = order.getId().toString();
        assertThat(activities.processPayment(id, 10.0)).isTrue();
        poller.pollOutboxEvents();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(projections.findById(order.getId())).isPresent().get()
                        .extracting(PaymentProjection::getStatus).isEqualTo("APPROVED"));
        TopicPartition events = new TopicPartition(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, 0);
        try (Consumer<String, String> consumer = consumerFactory.createConsumer()) {
            consumer.assign(List.of(events));
            consumer.seekToBeginning(List.of(events));
            AtomicReference<ConsumerRecord<String, String>> found = new AtomicReference<>();
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                consumer.poll(Duration.ofSeconds(1)).records(events).stream()
                        .filter(record -> id.equals(record.key())).findFirst().ifPresent(found::set);
                assertThat(found.get()).isNotNull();
                assertThat(new String(found.get().headers().lastHeader("traceparent").value(), StandardCharsets.UTF_8))
                        .startsWith("00-0123456789abcdef0123456789abcdef-");
                assertThat(new String(found.get().headers().lastHeader("tracestate").value(), StandardCharsets.UTF_8))
                        .isEqualTo("vendor=value");
            });
        }
        activities.refundPayment(id, 10.0);
        poller.pollOutboxEvents();
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(projections.findById(order.getId())).isPresent().get()
                        .extracting(PaymentProjection::getStatus).isEqualTo("REFUNDED"));
        assertThat(processed.count()).isEqualTo(2);

        UUID another = UUID.randomUUID();
        var dlqRecord = new ProducerRecord<String, String>(KafkaTopicConfig.ORDERS_DLQ_TOPIC, another.toString(),
                "{\"orderId\":\"" + another + "\",\"status\":\"APPROVED\",\"amount\":20.00}");
        dlqRecord.headers().add(PaymentProjectionService.EVENT_ID_HEADER,
                UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        dlqRecord.headers().add(PaymentProjectionService.EVENT_TYPE_HEADER, "PAYMENT_APPROVED".getBytes(StandardCharsets.UTF_8));
        var metadata = kafka.send(dlqRecord).get(10, TimeUnit.SECONDS).getRecordMetadata();
        replay.replay(metadata.partition(), metadata.offset());
        replay.replay(metadata.partition(), metadata.offset());
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(projections.findById(another)).isPresent().get()
                        .extracting(PaymentProjection::getStatus).isEqualTo("APPROVED"));
        await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(processed.count()).isEqualTo(3));
    }

    @Test
    void malformedRecordIsSentToDlq() throws Exception {
        String key = "malformed-" + UUID.randomUUID();
        double before = metrics.get(CheckoutMetrics.CONSUMER_DLQ_PUBLISHED).counter().count();
        kafka.send(KafkaTopicConfig.ORDERS_EVENTS_TOPIC, key, "invalid-json").get(10, TimeUnit.SECONDS);
        TopicPartition partition = new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 0);
        try (Consumer<String, String> consumer = consumerFactory.createConsumer()) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            await().atMost(Duration.ofSeconds(25)).untilAsserted(() -> {
                var records = consumer.poll(Duration.ofSeconds(1)).records(partition);
                assertThat(records).anyMatch(record -> key.equals(record.key()) && "invalid-json".equals(record.value()));
            });
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(metrics.get(CheckoutMetrics.CONSUMER_DLQ_PUBLISHED).counter().count()).isEqualTo(before + 1));
        }
    }
}
