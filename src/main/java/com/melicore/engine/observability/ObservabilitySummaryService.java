package com.melicore.engine.observability;

import org.springframework.boot.actuate.health.HealthComponent;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.actuate.health.CompositeHealth;
import org.springframework.stereotype.Service;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.util.LinkedHashMap;
import java.util.Map;

/** Agrega saúde dos componentes e métricas de negócio para o dashboard. */
@Service
public class ObservabilitySummaryService {

    private final HealthEndpoint healthEndpoint;
    private final CheckoutMetrics metrics;

    public ObservabilitySummaryService(HealthEndpoint healthEndpoint, CheckoutMetrics metrics) {
        this.healthEndpoint = healthEndpoint;
        this.metrics = metrics;
    }

    public Map<String, Object> summary() {
        Map<String, Object> result = new LinkedHashMap<>();
        HealthComponent health = healthEndpoint.health();
        result.put("status", health.getStatus().getCode());
        result.put("components", components(health));
        result.put("checkout", Map.of(
                "accepted", metrics.count(CheckoutMetrics.CHECKOUT_REQUESTS, "outcome", "accepted")));
        result.put("payments", Map.of(
                "approved", metrics.count(CheckoutMetrics.PAYMENTS, "result", "approved"),
                "declined", metrics.count(CheckoutMetrics.PAYMENTS, "result", "declined")));
        result.put("outbox", Map.of(
                "published", metrics.count(CheckoutMetrics.OUTBOX_EVENTS, "result", "published"),
                "deadLettered", metrics.count(CheckoutMetrics.OUTBOX_EVENTS, "result", "dlq"),
                "failed", metrics.count(CheckoutMetrics.OUTBOX_EVENTS, "result", "failed")));
        result.put("jvm", jvm());
        return result;
    }

    private Map<String, Object> components(HealthComponent health) {
        Map<String, Object> components = new LinkedHashMap<>();
        if (health instanceof CompositeHealth composite) {
            composite.getComponents().forEach((name, component) ->
                    components.put(name, component.getStatus().getCode()));
        }
        return components;
    }

    private Map<String, Object> jvm() {
        MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
        Map<String, Object> jvm = new LinkedHashMap<>();
        jvm.put("heapUsedBytes", memory.getHeapMemoryUsage().getUsed());
        jvm.put("heapMaxBytes", memory.getHeapMemoryUsage().getMax());
        jvm.put("uptimeSeconds", ManagementFactory.getRuntimeMXBean().getUptime() / 1000);
        jvm.put("threads", ManagementFactory.getThreadMXBean().getThreadCount());
        return jvm;
    }
}
