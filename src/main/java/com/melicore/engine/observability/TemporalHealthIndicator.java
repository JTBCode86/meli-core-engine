package com.melicore.engine.observability;

import io.temporal.api.workflowservice.v1.GetSystemInfoRequest;
import io.temporal.api.workflowservice.v1.GetSystemInfoResponse;
import io.temporal.serviceclient.WorkflowServiceStubs;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component("temporal")
public class TemporalHealthIndicator implements HealthIndicator {

    private final WorkflowServiceStubs serviceStubs;

    public TemporalHealthIndicator(WorkflowServiceStubs serviceStubs) {
        this.serviceStubs = serviceStubs;
    }

    @Override
    public Health health() {
        try {
            GetSystemInfoResponse info = serviceStubs.blockingStub()
                    .withDeadlineAfter(3, TimeUnit.SECONDS)
                    .getSystemInfo(GetSystemInfoRequest.getDefaultInstance());
            return Health.up().withDetail("serverVersion", info.getServerVersion()).build();
        } catch (Exception e) {
            return Health.down(e).build();
        }
    }
}
