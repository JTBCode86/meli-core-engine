package com.melicore.engine.controller;

import com.melicore.engine.service.DeadLetterReplayService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/admin/dlq")
public class DeadLetterReplayController {
    private final DeadLetterReplayService replayService;

    public DeadLetterReplayController(DeadLetterReplayService replayService) {
        this.replayService = replayService;
    }

    public record ReplayRequest(@NotNull @PositiveOrZero Integer partition, @NotNull @PositiveOrZero Long offset) {}

    @PostMapping("/replay")
    public ResponseEntity<Void> replay(@Valid @RequestBody ReplayRequest request) {
        replayService.replay(request.partition(), request.offset());
        return ResponseEntity.accepted().build();
    }
}
