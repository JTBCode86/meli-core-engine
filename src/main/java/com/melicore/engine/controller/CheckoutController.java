package com.melicore.engine.controller;

import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.saga.OrderWorkflow;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

@RestController
@RequestMapping("/api/v1/checkout")
public class CheckoutController {

    private final WorkflowClient workflowClient;
    private final CheckoutMetrics metrics;
    private static final Pattern ORDER_ID = Pattern.compile(
            "order-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    public CheckoutController(WorkflowClient workflowClient, CheckoutMetrics metrics) {
        this.workflowClient = workflowClient;
        this.metrics = metrics;
    }

    // Record para mapear corretamente o JSON enviado pelo k6
    public record CheckoutRequest(
            @Positive Double amount,
            String customerId,
            String productId,
            @Positive Integer quantity
    ) {}

    @PostMapping
    public ResponseEntity<String> processCheckout(@Valid @RequestBody CheckoutRequest request) {
        
        String orderId = UUID.randomUUID().toString();

        // Configuração das opções do Workflow no Temporal
        WorkflowOptions options = WorkflowOptions.newBuilder()
                .setTaskQueue("CHECKOUT_TASK_QUEUE")
                .setWorkflowId("order-" + orderId)
                .build();

        // Cria o stub do Workflow SAGA
        OrderWorkflow workflow = workflowClient.newWorkflowStub(OrderWorkflow.class, options);

        // DISPARA O WORKFLOW DE FORMA ASSÍNCRONA (Não bloqueia a thread HTTP!)
        WorkflowExecution execution = WorkflowClient.start(
                workflow::processOrder,
                orderId,
                request.productId() != null ? request.productId() : "PROD-MELI-01",
                request.quantity() != null ? request.quantity() : 1,
                request.amount() != null ? request.amount() : 150.00
        );

        metrics.checkoutAccepted();

        // Retorna imediatamente 202 Accepted com o ID do workflow gerado
        return ResponseEntity.accepted()
                .location(URI.create("/api/v1/checkout/" + execution.getWorkflowId()))
                .body("SUCCESS: Workflow started with ID " + execution.getWorkflowId());
    }

    public record CheckoutStatus(String workflowId, String status, String result) {}

    @GetMapping("/{workflowId}")
    public CheckoutStatus getCheckout(@PathVariable String workflowId) {
        if (!ORDER_ID.matcher(workflowId).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Identificador de checkout inválido");
        }

        var request = DescribeWorkflowExecutionRequest.newBuilder()
                .setNamespace(workflowClient.getOptions().getNamespace())
                .setExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId))
                .build();

        try {
            var execution = workflowClient.getWorkflowServiceStubs().blockingStub()
                    .describeWorkflowExecution(request).getWorkflowExecutionInfo();
            if (!"OrderWorkflow".equals(execution.getType().getName())) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Checkout não encontrado");
            }
            WorkflowExecutionStatus status = execution.getStatus();
            if (status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED) {
                String result = workflowClient.newUntypedWorkflowStub(
                        execution.getExecution(), Optional.of("OrderWorkflow")).getResult(String.class);
                return new CheckoutStatus(workflowId, result.startsWith("SUCCESS") ? "SUCCEEDED" : "REJECTED", result);
            }
            if (status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING) {
                return new CheckoutStatus(workflowId, "PROCESSING", null);
            }
            return new CheckoutStatus(workflowId, "FAILED", null);
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Checkout não encontrado", e);
            }
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Temporal indisponível", e);
        }
    }
}