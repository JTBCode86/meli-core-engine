package com.melicore.engine.observability;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.domain.OutboxEvent;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.saga.OrderActivitiesImpl;
import com.melicore.engine.scheduler.OutboxPoller;
import com.melicore.engine.service.CheckoutOrderService;
import com.melicore.engine.service.PaymentEventListener;
import com.melicore.engine.service.PaymentGatewayService;
import com.melicore.engine.service.PaymentProjectionService;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
class CheckoutTracingTest {
    static class CapturingExporter implements SpanExporter {
        final List<SpanData> spans = new ArrayList<>();
        @Override public CompletableResultCode export(Collection<SpanData> batch) {
            spans.addAll(batch);
            return CompletableResultCode.ofSuccess();
        }
        @Override public CompletableResultCode flush() { return CompletableResultCode.ofSuccess(); }
        @Override public CompletableResultCode shutdown() { return CompletableResultCode.ofSuccess(); }
    }

    @Test
    void connectsHttpPaymentOutboxAndConsumerAcrossAsyncBoundaries() throws Exception {
        CapturingExporter exporter = new CapturingExporter();
        try (SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            var tracer = provider.get("test");
            var orders = mock(CheckoutOrderRepository.class);
            var outbox = mock(OutboxRepository.class);
            var metrics = mock(CheckoutMetrics.class);
            var gateway = mock(PaymentGatewayService.class);
            var kafka = mock(KafkaTemplate.class);
            var projections = mock(PaymentProjectionService.class);
            when(orders.findByOwnerAndIdempotencyKey(anyString(), anyString())).thenReturn(Optional.empty());
            when(orders.saveAndFlush(any())).thenAnswer(invocation -> invocation.getArgument(0));
            when(gateway.processPayment(anyString(), anyDouble())).thenReturn("SUCCESS");
            when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

            CheckoutOrderService service = new CheckoutOrderService(orders, metrics);
            CheckoutOrder[] created = new CheckoutOrder[1];
            var request = new MockHttpServletRequest("POST", "/api/v1/checkout");
            request.addHeader("traceparent", "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01");
            request.addHeader("tracestate", "vendor=value");
            new CheckoutTracingFilter(tracer).doFilter(request, new MockHttpServletResponse(),
                    (req, res) -> created[0] = service.create("owner", "key", "product", 1, new BigDecimal("10.00")));
            CheckoutOrder order = created[0];
            assertThat(order.getTraceparent()).contains("0123456789abcdef0123456789abcdef");
            assertThat(order.getTracestate()).isEqualTo("vendor=value");

            when(orders.findLockedById(order.getId())).thenReturn(Optional.of(order));
            var activities = new OrderActivitiesImpl(gateway, outbox, orders, metrics, new ObjectMapper(), tracer);
            assertThat(activities.processPayment(order.getId().toString(), 10.0)).isTrue();
            var eventCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
            verify(outbox).save(eventCaptor.capture());
            OutboxEvent event = eventCaptor.getValue();
            when(outbox.findPendingBatchForUpdate()).thenReturn(List.of(event));
            new OutboxPoller(outbox, kafka, metrics, tracer).pollOutboxEvents();
            var recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(kafka).send(recordCaptor.capture());
            ProducerRecord<String, String> sent = recordCaptor.getValue();
            var consumed = new ConsumerRecord<String, String>(sent.topic(), 0, 0, sent.key(), sent.value());
            sent.headers().forEach(header -> consumed.headers().add(header.key(), header.value()));
            new PaymentEventListener(projections, tracer).receive(consumed);
            verify(projections).process(consumed);

            SpanData http = span(exporter, "checkout.request");
            SpanData payment = span(exporter, "checkout.payment");
            SpanData publish = span(exporter, "outbox.publish");
            SpanData consume = span(exporter, "payment.project");
            assertThat(http.getTraceId()).isEqualTo("0123456789abcdef0123456789abcdef");
            assertThat(http.getParentSpanId()).isEqualTo("0123456789abcdef");
            assertThat(payment.getParentSpanId()).isEqualTo(http.getSpanId());
            assertThat(publish.getParentSpanId()).isEqualTo(payment.getSpanId());
            assertThat(consume.getParentSpanId()).isEqualTo(publish.getSpanId());
            assertThat(List.of(payment, publish, consume)).allMatch(span -> span.getTraceId().equals(http.getTraceId()));
            assertThat(publish.getKind()).isEqualTo(SpanKind.PRODUCER);
            assertThat(consume.getKind()).isEqualTo(SpanKind.CONSUMER);
        }
    }

    @Test
    void legacyAndMalformedContextsStartNewTracesAndFailuresAreReported() {
        CapturingExporter exporter = new CapturingExporter();
        try (SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            var parent = TraceContext.extract("invalid", null);
            assertThatThrownBy(() -> TraceContext.inSpan(provider.get("test"), "failure", SpanKind.INTERNAL, parent,
                    () -> { throw new IllegalStateException("failure"); })).isInstanceOf(IllegalStateException.class);
            assertThat(span(exporter, "failure").getStatus().getStatusCode())
                    .isEqualTo(io.opentelemetry.api.trace.StatusCode.ERROR);
            assertThat(TraceContext.extract(null, null)).isEqualTo(io.opentelemetry.context.Context.root());
        }
    }

    private SpanData span(CapturingExporter exporter, String name) {
        return exporter.spans.stream().filter(item -> item.getName().equals(name)).findFirst().orElseThrow();
    }
}
