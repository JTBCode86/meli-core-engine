package com.melicore.engine.scheduler;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentProjectionService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class OutboxPoller {

    private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final CheckoutMetrics metrics;

    public OutboxPoller(OutboxRepository outboxRepository, KafkaTemplate<String, String> kafkaTemplate,
                        CheckoutMetrics metrics) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void pollOutboxEvents() {
        List<OutboxEvent> pendingEvents = outboxRepository.findByProcessedFalse();

        if (pendingEvents.isEmpty()) {
            return;
        }

        log.info("[OUTBOX POLLER] Encontrados {} eventos pendentes para publicação no Kafka.", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            if (publish(event, KafkaTopicConfig.ORDERS_EVENTS_TOPIC)) {
                event.setProcessed(true);
                outboxRepository.save(event);
                metrics.outboxPublished();
                log.info("[OUTBOX POLLER] Evento {} publicado com sucesso no tópico {} (Kafka)", event.getId(), KafkaTopicConfig.ORDERS_EVENTS_TOPIC);
            } else if (publish(event, KafkaTopicConfig.ORDERS_DLQ_TOPIC)) {
                event.setProcessed(true);
                outboxRepository.save(event);
                metrics.outboxDeadLettered();
                log.warn("[OUTBOX POLLER] Evento {} gravado na DLQ.", event.getId());
            } else {
                metrics.outboxFailed();
                log.error("[OUTBOX POLLER] Evento {} permanece pendente após falhas no Kafka e na DLQ.", event.getId());
            }
        }
    }

    private boolean publish(OutboxEvent event, String topic) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, event.getAggregateId(), event.getPayload());
        record.headers().add(PaymentProjectionService.EVENT_ID_HEADER,
                event.getId().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add(PaymentProjectionService.EVENT_TYPE_HEADER,
                event.getEventType().getBytes(StandardCharsets.UTF_8));
        try {
            kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Publicação interrompida", e);
        } catch (ExecutionException | TimeoutException | KafkaException e) {
            log.error("[OUTBOX POLLER] Falha ao publicar evento {} em {}", event.getId(), topic, e);
            return false;
        }
    }
}