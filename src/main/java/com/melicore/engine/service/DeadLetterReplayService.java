package com.melicore.engine.service;

import com.melicore.engine.config.KafkaTopicConfig;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class DeadLetterReplayService {
    private final ConsumerFactory<String, String> consumerFactory;
    private final KafkaTemplate<String, String> kafka;

    public DeadLetterReplayService(ConsumerFactory<String, String> consumerFactory, KafkaTemplate<String, String> kafka) {
        this.consumerFactory = consumerFactory;
        this.kafka = kafka;
    }

    public void replay(int partition, long offset) {
        TopicPartition source = new TopicPartition(KafkaTopicConfig.ORDERS_DLQ_TOPIC, partition);
        try (Consumer<String, String> consumer = consumerFactory.createConsumer()) {
            boolean exists = consumer.partitionsFor(source.topic(), Duration.ofSeconds(5)).stream()
                    .anyMatch(info -> info.partition() == partition);
            if (!exists) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Partição da DLQ não encontrada");
            }
            consumer.assign(List.of(source));
            long first = consumer.beginningOffsets(List.of(source), Duration.ofSeconds(5)).get(source);
            long end = consumer.endOffsets(List.of(source), Duration.ofSeconds(5)).get(source);
            if (offset < first || offset >= end) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Mensagem da DLQ não encontrada");
            }
            consumer.seek(source, offset);
            var records = consumer.poll(Duration.ofSeconds(5)).records(source);
            if (records.isEmpty()) {
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Não foi possível ler a mensagem da DLQ");
            }
            ConsumerRecord<String, String> record = records.stream()
                    .filter(item -> item.offset() == offset).findFirst()
                    .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Mensagem da DLQ não encontrada"));
            ProducerRecord<String, String> replay = new ProducerRecord<>(
                    KafkaTopicConfig.ORDERS_EVENTS_TOPIC, record.key(), record.value());
            copyHeader(record, replay, PaymentProjectionService.EVENT_ID_HEADER);
            copyHeader(record, replay, PaymentProjectionService.EVENT_TYPE_HEADER);
            copyHeader(record, replay, "traceparent");
            copyHeader(record, replay, "tracestate");
            kafka.send(replay).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Reenvio interrompido", e);
        } catch (KafkaException | org.springframework.kafka.KafkaException | ExecutionException | TimeoutException e) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Falha ou confirmação incerta no reenvio à fila principal", e);
        }
    }

    private void copyHeader(ConsumerRecord<String, String> source, ProducerRecord<String, String> target, String name) {
        Header header = source.headers().lastHeader(name);
        if (header != null) {
            target.headers().add(name, header.value());
        }
    }
}
