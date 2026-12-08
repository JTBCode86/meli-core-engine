package com.melicore.engine;

import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.repository.OutboxRepository;
import com.melicore.engine.scheduler.OutboxPoller;
import io.opentelemetry.api.trace.Tracer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

public class OutboxCrashProcess {
    static class Producer {
        @Autowired
        KafkaTemplate<String, String> kafka;
    }

    public static void main(String[] args) {
        try (var context = new SpringApplicationBuilder(CheckoutEngineApplication.class).run(args)) {
            var poller = new OutboxPoller(context.getBean(OutboxRepository.class),
                    context.getAutowireCapableBeanFactory().createBean(Producer.class).kafka,
                    context.getBean(CheckoutMetrics.class), context.getBean(Tracer.class));
            context.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
                poller.pollOutboxEvents();
                if (Boolean.getBoolean("melicore.test.haltAfterPublish")) {
                    System.out.println("CRASH_AFTER_PUBLISH");
                    System.out.flush();
                    Runtime.getRuntime().halt(42);
                }
            });
            System.out.println("PUBLISH_COMMITTED");
        }
    }
}
