package com.melicore.engine.service;

import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.TraceContext;
import com.melicore.engine.repository.CheckoutOrderRepository;
import com.melicore.engine.saga.OrderActivities;
import com.melicore.engine.saga.OrderWorkflow;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.api.workflowservice.v1.DescribeWorkflowExecutionRequest;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowServiceException;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnProperty(name = "melicore.checkout.reconciler.enabled", havingValue = "true", matchIfMissing = true)
public class CheckoutReconciler {
    private static final Logger log = LoggerFactory.getLogger(CheckoutReconciler.class);
    private final CheckoutOrderRepository repository;
    private final WorkflowClient client;
    private final TransactionTemplate transactions;
    private final OrderActivities activities;
    private final Tracer tracer;

    public CheckoutReconciler(CheckoutOrderRepository repository, WorkflowClient client, TransactionTemplate transactions,
                              OrderActivities activities, Tracer tracer) {
        this.repository = repository;
        this.client = client;
        this.transactions = transactions;
        this.activities = activities;
        this.tracer = tracer;
    }

    @Scheduled(fixedDelayString = "${melicore.checkout.reconciler.delay-ms:5000}")
    public void reconcile() {
        for (UUID id : repository.findPendingIds()) {
            try {
                transactions.executeWithoutResult(transaction -> repository.findLockedById(id).ifPresent(this::reconcileOrder));
            } catch (StatusRuntimeException | WorkflowServiceException e) {
                log.warn("Não foi possível reconciliar o checkout {}; será tentado novamente", id, e);
            }
        }
    }

    private void reconcileOrder(CheckoutOrder order) {
        if ("FAILED".equals(order.getStatus())) {
            reconcileFailedPayment(order);
            return;
        }
        if (!order.getStatus().equals("PENDING") && !order.getStatus().equals("PROCESSING")) {
            return;
        }
        String workflowId = "order-" + order.getId();
        var request = DescribeWorkflowExecutionRequest.newBuilder()
                .setNamespace(client.getOptions().getNamespace())
                .setExecution(WorkflowExecution.newBuilder().setWorkflowId(workflowId)).build();
        try {
            var execution = client.getWorkflowServiceStubs().blockingStub().withDeadlineAfter(3, TimeUnit.SECONDS)
                    .describeWorkflowExecution(request).getWorkflowExecutionInfo();
            if (!"OrderWorkflow".equals(execution.getType().getName())) {
                order.setStatus("UNKNOWN");
                order.setResult("O identificador pertence a outro tipo de workflow.");
                return;
            }
            WorkflowExecutionStatus status = execution.getStatus();
            if (status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING) {
                order.setStatus("PROCESSING");
            } else if (status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_COMPLETED) {
                String result = client.newUntypedWorkflowStub(execution.getExecution(), Optional.of("OrderWorkflow"))
                        .getResult(String.class);
                order.setResult(result);
                order.setStatus(result.startsWith("SUCCESS") ? "SUCCEEDED" : "REJECTED");
            } else if (status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_FAILED
                    || status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_CANCELED
                    || status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TERMINATED
                    || status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_TIMED_OUT) {
                order.setStatus("FAILED");
                order.setResult("Workflow encerrado: " + status.name());
                reconcileFailedPayment(order);
            } else {
                order.setStatus("UNKNOWN");
                order.setResult("Estado do workflow não reconhecido: " + status.name());
            }
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw e;
            }
            if (order.getStatus().equals("PROCESSING")) {
                order.setStatus("UNKNOWN");
                order.setResult("Workflow não encontrado no Temporal; é necessária verificação manual.");
                return;
            }
            WorkflowOptions options = WorkflowOptions.newBuilder().setTaskQueue("CHECKOUT_TASK_QUEUE")
                    .setWorkflowId(workflowId)
                    .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
                    .build();
            OrderWorkflow workflow = client.newWorkflowStub(OrderWorkflow.class, options);
            try {
                TraceContext.inSpan(tracer, "checkout.workflow.start", SpanKind.CLIENT,
                        TraceContext.extract(order.getTraceparent(), order.getTracestate()), () -> {
                            WorkflowClient.start(workflow::processOrder, order.getId().toString(), order.getProductId(),
                                    order.getQuantity(), order.getAmount().doubleValue());
                            var trace = TraceContext.capture();
                            order.setTraceparent(trace.traceparent());
                            order.setTracestate(trace.tracestate());
                            return null;
                        });
            } catch (WorkflowExecutionAlreadyStarted alreadyStarted) {
                log.info("Workflow {} já iniciado; reconciliando na próxima execução", workflowId);
            }
            order.setStatus("PROCESSING");
        }
    }

    private void reconcileFailedPayment(CheckoutOrder order) {
        if ("APPROVED".equals(order.getPaymentStatus())) {
            activities.refundPayment(order.getId().toString(), order.getAmount().doubleValue());
            log.info("Estorno simulado reconciliado para o checkout {}", order.getId());
        } else if ("PENDING".equals(order.getPaymentStatus())) {
            order.setPaymentStatus("REVIEW");
            log.warn("Resultado do pagamento do checkout {} requer verificação manual", order.getId());
        }
    }
}
