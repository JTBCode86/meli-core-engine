package com.melicore.engine.scheduler;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.OutboxRepository;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
class OutboxPollerUnitTest {

    private final OutboxRepository repository = mock(OutboxRepository.class);
    private final KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
    private final CheckoutMetrics metrics = mock(CheckoutMetrics.class);
    private final OutboxPoller poller = new OutboxPoller(repository, kafka, metrics);

    private static OutboxEvent event() {
        return new OutboxEvent("ORDER", "agg-1", "PAYMENT_APPROVED", "{}");
    }

    private static CompletableFuture<SendResult<String, String>> failed() {
        return CompletableFuture.failedFuture(new IllegalStateException("kafka down"));
    }

    @Test
    void doesNothingWhenNoPendingEvents() {
        when(repository.findByProcessedFalse()).thenReturn(List.of());

        poller.pollOutboxEvents();

        verify(kafka, never()).send(any(String.class), any(String.class), any(String.class));
    }

    @Test
    void publishesAndMarksProcessed() {
        OutboxEvent event = event();
        when(repository.findByProcessedFalse()).thenReturn(List.of(event));
        when(kafka.send(eq(KafkaTopicConfig.ORDERS_EVENTS_TOPIC), eq("agg-1"), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isTrue();
        verify(repository).save(event);
        verify(metrics).outboxPublished();
    }

    @Test
    void fallsBackToDlqWhenMainTopicFails() {
        OutboxEvent event = event();
        when(repository.findByProcessedFalse()).thenReturn(List.of(event));
        when(kafka.send(eq(KafkaTopicConfig.ORDERS_EVENTS_TOPIC), any(), any())).thenReturn(failed());
        when(kafka.send(eq(KafkaTopicConfig.ORDERS_DLQ_TOPIC), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isTrue();
        verify(metrics).outboxDeadLettered();
    }

    @Test
    void keepsEventPendingWhenDlqAlsoFails() {
        OutboxEvent event = event();
        when(repository.findByProcessedFalse()).thenReturn(List.of(event));
        when(kafka.send(any(String.class), any(), any())).thenReturn(failed());

        poller.pollOutboxEvents();

        assertThat(event.isProcessed()).isFalse();
        verify(repository, never()).save(any());
        verify(metrics).outboxFailed();
    }
}
