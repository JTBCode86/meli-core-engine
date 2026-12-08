package com.melicore.engine.observability;

import com.fasterxml.jackson.databind.JsonNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.util.UriComponentsBuilder;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

@RestController
@RequestMapping("/api/v1/observability")
public class ObservabilityHistoryController {
    private static final Logger log = LoggerFactory.getLogger(ObservabilityHistoryController.class);
    private static final String QUERY =
            "label_replace(sum(rate(melicore_checkout_requests_total{outcome=\"accepted\"}[5m])) * 60, \"series\", \"checkout\", \"\", \"\")"
            + " or label_replace(sum(rate(melicore_payments_total{result=\"approved\"}[5m])) * 60, \"series\", \"approved\", \"\", \"\")"
            + " or label_replace(sum(rate(melicore_payments_total{result=\"declined\"}[5m])) * 60, \"series\", \"declined\", \"\", \"\")"
            + " or label_replace(max(melicore_outbox_pending), \"series\", \"pending\", \"\", \"\")";

    private final RestTemplate client;
    private final String prometheusUrl;

    public ObservabilityHistoryController(RestTemplateBuilder builder,
            @Value("${melicore.observability.prometheus-url:http://localhost:9090}") String prometheusUrl) {
        this.client = builder.setConnectTimeout(Duration.ofSeconds(2)).setReadTimeout(Duration.ofSeconds(5)).build();
        this.prometheusUrl = prometheusUrl;
    }

    @GetMapping("/history")
    public Map<String, Object> history() {
        long end = Instant.now().getEpochSecond();
        var uri = UriComponentsBuilder.fromHttpUrl(prometheusUrl).path("/api/v1/query_range")
                .queryParam("query", QUERY).queryParam("start", end - 3600)
                .queryParam("end", end).queryParam("step", 60).build().encode().toUri();
        try {
            JsonNode response = client.getForObject(uri, JsonNode.class);
            if (response == null || !response.path("status").asText().equals("success")
                    || !response.path("data").path("resultType").asText().equals("matrix")
                    || !response.path("data").path("result").isArray()) {
                log.warn("Prometheus returned an invalid history response");
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Histórico indisponível");
            }
            return Map.of("end", end, "series", response.path("data").path("result"));
        } catch (RestClientException exception) {
            log.warn("Unable to retrieve history from Prometheus", exception);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Histórico indisponível", exception);
        }
    }
}
