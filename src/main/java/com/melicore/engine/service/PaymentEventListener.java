package com.melicore.engine.service;

import com.melicore.engine.config.KafkaTopicConfig;
import com.melicore.engine.observability.TraceContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "melicore.kafka.consumer.enabled", havingValue = "true", matchIfMissing = true)
public class PaymentEventListener {
    private final PaymentProjectionService projectionService;
    private final Tracer tracer;

    public PaymentEventListener(PaymentProjectionService projectionService, Tracer tracer) {
        this.projectionService = projectionService;
        this.tracer = tracer;
    }

    @KafkaListener(topics = KafkaTopicConfig.ORDERS_EVENTS_TOPIC)
    public void receive(ConsumerRecord<String, String> record) {
        TraceContext.inSpan(tracer, "payment.project", SpanKind.CONSUMER, TraceContext.extract(record.headers()), () -> {
            projectionService.process(record);
            return null;
        });
    }
}
