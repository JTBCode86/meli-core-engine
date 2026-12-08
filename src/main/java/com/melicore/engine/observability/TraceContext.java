package com.melicore.engine.observability;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapSetter;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import jakarta.servlet.http.HttpServletRequest;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

public final class TraceContext {
    private static final W3CTraceContextPropagator PROPAGATOR = W3CTraceContextPropagator.getInstance();
    private static final TextMapSetter<Map<String, String>> MAP_SETTER = Map::put;
    private static final TextMapGetter<Map<String, String>> MAP_GETTER = new TextMapGetter<>() {
        @Override public Iterable<String> keys(Map<String, String> carrier) { return carrier.keySet(); }
        @Override public String get(Map<String, String> carrier, String key) { return carrier.get(key); }
    };
    private static final TextMapGetter<HttpServletRequest> HTTP_GETTER = new TextMapGetter<>() {
        @Override public Iterable<String> keys(HttpServletRequest carrier) {
            return Collections.list(carrier.getHeaderNames());
        }
        @Override public String get(HttpServletRequest carrier, String key) { return carrier.getHeader(key); }
    };
    private static final TextMapGetter<Headers> KAFKA_GETTER = new TextMapGetter<>() {
        @Override public Iterable<String> keys(Headers carrier) {
            return () -> java.util.stream.StreamSupport.stream(carrier.spliterator(), false)
                    .map(header -> header.key()).iterator();
        }
        @Override public String get(Headers carrier, String key) {
            var header = carrier.lastHeader(key);
            return header == null || header.value() == null ? null : new String(header.value(), StandardCharsets.UTF_8);
        }
    };

    private TraceContext() {}

    public record Carrier(String traceparent, String tracestate) {}

    public static Carrier capture() {
        Map<String, String> carrier = new HashMap<>();
        PROPAGATOR.inject(Context.current(), carrier, MAP_SETTER);
        return new Carrier(carrier.get("traceparent"), carrier.get("tracestate"));
    }

    public static Context extract(String traceparent, String tracestate) {
        Map<String, String> carrier = new HashMap<>();
        if (traceparent != null) carrier.put("traceparent", traceparent);
        if (tracestate != null) carrier.put("tracestate", tracestate);
        return PROPAGATOR.extract(Context.root(), carrier, MAP_GETTER);
    }

    public static Context extract(HttpServletRequest request) {
        return PROPAGATOR.extract(Context.root(), request, HTTP_GETTER);
    }

    public static Context extract(Headers headers) {
        return PROPAGATOR.extract(Context.root(), headers, KAFKA_GETTER);
    }

    public static void inject(Headers headers) {
        PROPAGATOR.inject(Context.current(), headers, (carrier, key, value) -> {
            carrier.remove(key);
            carrier.add(key, value.getBytes(StandardCharsets.UTF_8));
        });
    }

    public static <T> T inSpan(Tracer tracer, String name, SpanKind kind, Context parent, Supplier<T> action) {
        Span span = tracer.spanBuilder(name).setSpanKind(kind).setParent(parent).startSpan();
        try (Scope ignored = span.makeCurrent()) {
            return action.get();
        } catch (RuntimeException e) {
            span.setStatus(StatusCode.ERROR);
            throw e;
        } finally {
            span.end();
        }
    }
}
