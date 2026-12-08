package com.melicore.engine.controller;

import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.service.CheckoutOrderService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.net.URI;
import java.security.Principal;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.regex.Pattern;

@RestController
@RequestMapping("/api/v1/checkout")
public class CheckoutController {
    private static final Pattern ORDER_ID = Pattern.compile(
            "order-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    private static final Pattern IDEMPOTENCY_KEY = Pattern.compile("[A-Za-z0-9._~-]{1,128}");
    private final CheckoutOrderService orders;

    public CheckoutController(CheckoutOrderService orders) {
        this.orders = orders;
    }

    public record CheckoutRequest(
            @DecimalMin(value = "0.01") @Digits(integer = 10, fraction = 2) BigDecimal amount,
            String customerId,
            @Size(min = 1, max = 100) String productId,
            @Positive Integer quantity
    ) {}

    public record CheckoutStatus(String workflowId, String status, String paymentStatus, String result, String productId,
                                 int quantity, BigDecimal amount, LocalDateTime createdAt) {
        static CheckoutStatus from(CheckoutOrder order) {
            return new CheckoutStatus("order-" + order.getId(), order.getStatus(), order.getPaymentStatus(), order.getResult(),
                    order.getProductId(), order.getQuantity(), order.getAmount(), order.getCreatedAt());
        }
    }

    @PostMapping
    public ResponseEntity<String> processCheckout(@Valid @RequestBody CheckoutRequest request,
                                                   @RequestHeader("Idempotency-Key") String key,
                                                   Principal principal) {
        if (!IDEMPOTENCY_KEY.matcher(key).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Chave de idempotência inválida");
        }
        String productId = request.productId() == null ? "PROD-MELI-01" : request.productId().trim();
        if (productId.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Produto inválido");
        }
        CheckoutOrder order = orders.create(principal.getName(), key, productId,
                request.quantity() == null ? 1 : request.quantity(),
                request.amount() == null ? new BigDecimal("150.00") : request.amount());
        String workflowId = "order-" + order.getId();
        return ResponseEntity.accepted().location(URI.create("/api/v1/checkout/" + workflowId))
                .body("SUCCESS: Checkout accepted with ID " + workflowId);
    }

    @GetMapping("/{workflowId}")
    public CheckoutStatus getCheckout(@PathVariable String workflowId, Principal principal) {
        if (!ORDER_ID.matcher(workflowId).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Identificador de checkout inválido");
        }
        return CheckoutStatus.from(orders.find(principal.getName(), UUID.fromString(workflowId.substring(6))));
    }

    @GetMapping
    public Page<CheckoutStatus> history(Principal principal, @RequestParam(defaultValue = "0") int page) {
        if (page < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Página inválida");
        }
        return orders.history(principal.getName(), PageRequest.of(page, 20)).map(CheckoutStatus::from);
    }
}
