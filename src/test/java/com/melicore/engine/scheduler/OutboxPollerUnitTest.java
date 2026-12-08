package com.melicore.engine.scheduler;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentProjectionService;
import io.opentelemetry.api.OpenTelemetry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
class OutboxPollerUnitTest {

    private final OutboxRepository repository = mock(OutboxRepository.class);
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final CheckoutMetrics metrics = mock(CheckoutMetrics.class);
    private final OutboxPoller poller = new OutboxPoller(repository, kafka, metrics, OpenTelemetry.noop().getTracer("test"));

    private static OutboxEvent event() {
        return new OutboxEvent("ORDER", "agg-1", "PAYMENT_APPROVED", "{}");
    }

    private static CompletableFuture<SendResult<String, String>> failed() {
        return CompletableFuture.failedFuture(new IllegalStateException("kafka down"));
    }

    @Test
    void doesNothingWhenNoPendingEvents() {
        when(repository.findPendingBatchForUpdate()).thenReturn(List.of());

        poller.pollOutboxEvents();

        verify(kafka, never()).send(any(ProducerRecord.class));
    }

    @Test
    void publishesAndMarksProcessed() {
        OutboxEvent event = event();
        when(repository.findPendingBatchForUpdate()).thenReturn(List.of(event));
        when(kafka.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isTrue();
        verify(repository).save(event);
        verify(metrics).outboxPublished();
        var captor = org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(captor.capture());
        assertThat(captor.getValue().topic()).isEqualTo(KafkaTopicConfig.ORDERS_EVENTS_TOPIC);
        assertThat(captor.getValue().headers().lastHeader(PaymentProjectionService.EVENT_ID_HEADER)).isNotNull();
    }

    @Test
    void fallsBackToDlqWhenMainTopicFails() {
        OutboxEvent event = event();
        when(repository.findPendingBatchForUpdate()).thenReturn(List.of(event));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed(), CompletableFuture.completedFuture(null));

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isTrue();
        verify(metrics).outboxDeadLettered();
    }

    @Test
    void fallsBackToDlqWhenSendThrowsSynchronously() {
        OutboxEvent event = event();
        when(repository.findPendingBatchForUpdate()).thenReturn(List.of(event));
        when(kafka.send(any(ProducerRecord.class)))
                .thenThrow(new org.springframework.kafka.KafkaException("send failed"))
                .thenReturn(CompletableFuture.completedFuture(null));

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isTrue();
        verify(metrics).outboxDeadLettered();
    }

    @Test
    void keepsEventPendingWhenDlqAlsoFails() {
        OutboxEvent event = event();
        when(repository.findPendingBatchForUpdate()).thenReturn(List.of(event));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(failed());

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isFalse();
        verify(repository, never()).save(any());
        verify(repository).markFailedAttempt(event.getId());
        verify(metrics).outboxFailed();
    }
}
