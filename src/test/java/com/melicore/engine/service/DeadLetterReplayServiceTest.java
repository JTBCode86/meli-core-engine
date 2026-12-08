package com.melicore.engine.service;

import com.melicore.engine.config.KafkaTopicConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
class DeadLetterReplayServiceTest {
    private final ConsumerFactory<String, String> factory = mock(ConsumerFactory.class);
    private final Consumer<String, String> consumer = mock(Consumer.class);
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final DeadLetterReplayService service = new DeadLetterReplayService(factory, kafka);
    private final TopicPartition partition = new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, 0);

    @BeforeEach
    void setUp() {
        when(factory.createConsumer()).thenReturn(consumer);
        when(consumer.partitionsFor(eq(partition.topic()), any(Duration.class)))
                .thenReturn(List.of(new PartitionInfo(partition.topic(), 0, null, null, null)));
        when(consumer.beginningOffsets(any(), any(Duration.class))).thenReturn(Map.of(partition, 2L));
        when(consumer.endOffsets(any(), any(Duration.class))).thenReturn(Map.of(partition, 5L));
    }

    private void provideRecord() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(partition.topic(), 0, 3, "order", "{}");
        record.headers().add(PaymentProjectionService.EVENT_ID_HEADER, "event".getBytes(StandardCharsets.UTF_8));
        record.headers().add(PaymentProjectionService.EVENT_TYPE_HEADER, "type".getBytes(StandardCharsets.UTF_8));
        record.headers().add("traceparent", "trace-context".getBytes(StandardCharsets.UTF_8));
        record.headers().add("tracestate", "vendor=value".getBytes(StandardCharsets.UTF_8));
        when(consumer.poll(any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(partition, List.of(record))));
    }

    @Test
    void republishesExactRecordWithIdentityAndDoesNotCommitDlqOffset() {
        provideRecord();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        service.replay(0, 3);
        var captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        var sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo(KafkaTopicConfig.ORDERS_EVENTS_TOPIC);
        assertThat(sent.key()).isEqualTo("order");
        assertThat(sent.value()).isEqualTo("{}");
        assertThat(new String(sent.headers().lastHeader(PaymentProjectionService.EVENT_ID_HEADER).value(), StandardCharsets.UTF_8))
                .isEqualTo("event");
        assertThat(new String(sent.headers().lastHeader("traceparent").value(), StandardCharsets.UTF_8)).isEqualTo("trace-context");
        assertThat(new String(sent.headers().lastHeader("tracestate").value(), StandardCharsets.UTF_8)).isEqualTo("vendor=value");
        verify(consumer).seek(partition, 3);
        verify(consumer).close();
    }

    @Test
    void rejectsUnknownPartitionOrExpiredOffset() {
        assertThatThrownBy(() -> service.replay(1, 3)).isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThatThrownBy(() -> service.replay(0, 1)).isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThatThrownBy(() -> service.replay(0, 5)).isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void reportsReadAndPublishFailures() {
        when(consumer.poll(any(Duration.class))).thenReturn(ConsumerRecords.empty());
        assertThatThrownBy(() -> service.replay(0, 3)).isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        provideRecord();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.failedFuture(new IllegalStateException("down")));
        assertThatThrownBy(() -> service.replay(0, 3)).isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    void reportsSynchronousPublishFailureAsUnavailable() {
        provideRecord();
        when(kafka.send(any(ProducerRecord.class))).thenThrow(new org.springframework.kafka.KafkaException("send failed"));
        assertThatThrownBy(() -> service.replay(0, 3)).isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }
}
