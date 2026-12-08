package com.melicore.engine.service;

import com.melicore.engine.config.KafkaTopicConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "melicore.kafka.consumer.enabled", havingValue = "true", matchIfMissing = true)
public class PaymentEventListener {
    private final PaymentProjectionService projectionService;

    public PaymentEventListener(PaymentProjectionService projectionService) {
        this.projectionService = projectionService;
    }

    @KafkaListener(topics = KafkaTopicConfig.ORDERS_EVENTS_TOPIC)
    public void receive(ConsumerRecord<String, String> record) {
        projectionService.process(record);
    }
}
