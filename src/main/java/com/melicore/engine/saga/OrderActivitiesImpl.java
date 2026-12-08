package com.melicore.engine.saga;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.observability.TraceContext;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.service.PaymentGatewayService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

@Component
public class OrderActivitiesImpl implements OrderActivities {

    private static final Logger log = LoggerFactory.getLogger(OrderActivitiesImpl.class);

    private final PaymentGatewayService paymentGatewayService;
    private final OutboxRepository outboxRepository;
    private final CheckoutOrderRepository orderRepository;
    private final CheckoutMetrics metrics;
    private final ObjectMapper objectMapper;
    private final Tracer tracer;

    public OrderActivitiesImpl(PaymentGatewayService paymentGatewayService, OutboxRepository outboxRepository,
                               CheckoutOrderRepository orderRepository, CheckoutMetrics metrics, ObjectMapper objectMapper,
                               Tracer tracer) {
        this.paymentGatewayService = paymentGatewayService;
        this.outboxRepository = outboxRepository;
        this.orderRepository = orderRepository;
        this.metrics = metrics;
        this.objectMapper = objectMapper;
        this.tracer = tracer;
    }

    @Override
    public boolean reserveStock(String orderId, String productId, int quantity) {
        log.info("[SAGA] Reservando {} unidades do produto {} para o pedido {}", quantity, productId, orderId);
        return true; 
    }

    @Override
    public void releaseStock(String orderId, String productId, int quantity) {
        log.info("[SAGA COMPENSAÇÃO] Libertando estoque do produto {} para o pedido {}", productId, orderId);
    }

    @Override
    @Transactional
    public boolean processPayment(String orderId, Double amount) {
        log.info("[SAGA] Processando pagamento de {} para o pedido {}", amount, orderId);
        CheckoutOrder order = lockedOrder(orderId, amount);
        return TraceContext.inSpan(tracer, "checkout.payment", SpanKind.INTERNAL,
                TraceContext.extract(order.getTraceparent(), order.getTracestate()),
                () -> processLockedPayment(order, orderId, amount));
    }

    private boolean processLockedPayment(CheckoutOrder order, String orderId, Double amount) {
        if ("FAILED".equals(order.getStatus())) {
            throw new IllegalStateException("Pagamento não pode ser processado para um workflow encerrado");
        }
        if ("APPROVED".equals(order.getPaymentStatus())) {
            return true;
        }
        if ("DECLINED".equals(order.getPaymentStatus())) {
            return false;
        }
        if (!"PENDING".equals(order.getPaymentStatus())) {
            throw new IllegalStateException("Pagamento não pode ser processado no estado " + order.getPaymentStatus());
        }
        String result = paymentGatewayService.processPayment(orderId, amount);
        if (result == null || (!result.startsWith("SUCCESS") && !result.startsWith("DECLINED"))) {
            throw new IllegalStateException("Gateway não retornou uma decisão de pagamento");
        }
        boolean approved = result.startsWith("SUCCESS");
        order.setPaymentStatus(approved ? "APPROVED" : "DECLINED");
        if (approved) {
            writePaymentEvent(order, "PAYMENT_APPROVED", "APPROVED");
            metrics.paymentApproved();
        } else {
            metrics.paymentDeclined();
        }
        return approved;
    }

    @Override
    @Transactional
    public void refundPayment(String orderId, Double amount) {
        log.info("[SAGA COMPENSAÇÃO] Efetuando estorno do pagamento de {} para o pedido {}", amount, orderId);
        CheckoutOrder order = lockedOrder(orderId, amount);
        TraceContext.inSpan(tracer, "checkout.refund", SpanKind.INTERNAL,
                TraceContext.extract(order.getTraceparent(), order.getTracestate()), () -> {
                    refundLockedPayment(order);
                    return null;
                });
    }

    private void refundLockedPayment(CheckoutOrder order) {
        if ("REFUNDED".equals(order.getPaymentStatus())) {
            return;
        }
        if (!"APPROVED".equals(order.getPaymentStatus())) {
            throw new IllegalStateException("Não é possível estornar um pagamento não aprovado");
        }
        order.setPaymentStatus("REFUNDED");
        writePaymentEvent(order, "PAYMENT_REFUNDED", "REFUNDED");
    }

    @Override
    public String generateShippingLabel(String orderId) {
        log.info("[SAGA] Gerando etiqueta de envio para o pedido {}", orderId);
        return "MELI-LABEL-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }

    private CheckoutOrder lockedOrder(String orderId, Double amount) {
        CheckoutOrder order = orderRepository.findLockedById(UUID.fromString(orderId))
                .orElseThrow(() -> new IllegalStateException("Pedido não encontrado: " + orderId));
        if (amount == null || order.getAmount().compareTo(BigDecimal.valueOf(amount)) != 0) {
            throw new IllegalArgumentException("Valor do pagamento não corresponde ao pedido");
        }
        return order;
    }

    private void writePaymentEvent(CheckoutOrder order, String type, String status) {
        String orderId = order.getId().toString();
        try {
            String payload = objectMapper.writeValueAsString(Map.of(
                    "orderId", orderId, "amount", order.getAmount(), "status", status));
            OutboxEvent event = new OutboxEvent("ORDER", orderId, type, payload);
            event.setId(UUID.nameUUIDFromBytes((type + ":" + orderId).getBytes(StandardCharsets.UTF_8)));
            var trace = TraceContext.capture();
            event.setTraceparent(trace.traceparent());
            event.setTracestate(trace.tracestate());
            outboxRepository.save(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Não foi possível serializar o evento de pagamento", e);
        }
    }
}