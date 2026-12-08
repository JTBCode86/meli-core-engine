package com.melicore.engine.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.domain.PaymentProjection;
import com.melicore.engine.domain.ProcessedPaymentEvent;
import com.melicore.engine.repository.PaymentProjectionRepository;
import com.melicore.engine.repository.ProcessedPaymentEventRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

@Service
public class PaymentProjectionService {
    public static final String EVENT_ID_HEADER = "melicore-event-id";
    public static final String EVENT_TYPE_HEADER = "melicore-event-type";
    private final ObjectMapper objectMapper;
    private final PaymentProjectionRepository projections;
    private final ProcessedPaymentEventRepository processed;

    public PaymentProjectionService(ObjectMapper objectMapper, PaymentProjectionRepository projections,
                                    ProcessedPaymentEventRepository processed) {
        this.objectMapper = objectMapper;
        this.projections = projections;
        this.processed = processed;
    }

    public record PaymentEvent(String orderId, BigDecimal amount, String status) {}

    @Transactional
    public void process(ConsumerRecord<String, String> record) {
        PaymentEvent event;
        try {
            event = objectMapper.readValue(record.value(), PaymentEvent.class);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Evento de pagamento inválido", e);
        }
        if (event.orderId() == null || event.amount() == null || event.status() == null) {
            throw new IllegalArgumentException("Evento de pagamento incompleto");
        }
        UUID orderId = UUID.fromString(event.orderId());
        if (!event.orderId().equals(record.key())) {
            throw new IllegalArgumentException("Chave Kafka não corresponde ao pedido");
        }
        BigDecimal amount;
        try {
            amount = event.amount().setScale(2, RoundingMode.UNNECESSARY);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("Valor monetário inválido", e);
        }
        if (amount.signum() <= 0 || amount.precision() > 12) {
            throw new IllegalArgumentException("Valor monetário inválido");
        }
        String type = switch (event.status()) {
            case "APPROVED" -> "PAYMENT_APPROVED";
            case "REFUNDED" -> "PAYMENT_REFUNDED";
            default -> throw new IllegalArgumentException("Tipo de pagamento desconhecido");
        };
        String headerType = header(record, EVENT_TYPE_HEADER);
        if (headerType != null && !headerType.equals(type)) {
            throw new IllegalArgumentException("Tipo do evento não corresponde ao payload");
        }
        String eventIdHeader = header(record, EVENT_ID_HEADER);
        UUID eventId = eventIdHeader == null
                ? UUID.nameUUIDFromBytes((type + ":" + orderId).getBytes(StandardCharsets.UTF_8))
                : UUID.fromString(eventIdHeader);
        var existing = processed.findById(eventId);
        if (existing.isPresent()) {
            ProcessedPaymentEvent previous = existing.get();
            if (!previous.getOrderId().equals(orderId) || !previous.getEventType().equals(type)
                    || previous.getAmount().compareTo(amount) != 0) {
                throw new IllegalArgumentException("Identificador de evento reutilizado com dados diferentes");
            }
            return;
        }
        processed.saveAndFlush(new ProcessedPaymentEvent(eventId, orderId, type, amount));
        PaymentProjection projection = projections.findById(orderId).orElse(null);
        if (projection == null) {
            projections.save(new PaymentProjection(orderId, amount, event.status()));
        } else {
            if (projection.getAmount().compareTo(amount) != 0) {
                throw new IllegalArgumentException("Valor do evento diverge da projeção de pagamento");
            }
            if ("REFUNDED".equals(event.status())) {
                projection.setStatus("REFUNDED");
            }
        }
    }

    private String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
