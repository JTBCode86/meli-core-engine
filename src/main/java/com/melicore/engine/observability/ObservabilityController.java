package com.melicore.engine.observability;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/observability")
public class ObservabilityController {

    private final ObservabilitySummaryService summaryService;

    public ObservabilityController(ObservabilitySummaryService summaryService) {
        this.summaryService = summaryService;
    }

    @GetMapping("/summary")
    public Map<String, Object> summary() {
        return summaryService.summary();
    }
}
