package com.melicore.engine.service;

import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.observability.CheckoutMetrics;
import com.melicore.engine.observability.TraceContext;
import com.melicore.engine.repository.CheckoutOrderRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class CheckoutOrderService {
    private final CheckoutOrderRepository repository;
    private final CheckoutMetrics metrics;

    public CheckoutOrderService(CheckoutOrderRepository repository, CheckoutMetrics metrics) {
        this.repository = repository;
        this.metrics = metrics;
    }

    public CheckoutOrder create(String owner, String key, String productId, int quantity, BigDecimal amount) {
        CheckoutOrder existing = repository.findByOwnerAndIdempotencyKey(owner, key).orElse(null);
        if (existing != null) {
            return verifyRequest(existing, productId, quantity, amount);
        }
        try {
            CheckoutOrder order = new CheckoutOrder(owner, key, productId, quantity, amount);
            var trace = TraceContext.capture();
            order.setTraceparent(trace.traceparent());
            order.setTracestate(trace.tracestate());
            CheckoutOrder created = repository.saveAndFlush(order);
            metrics.checkoutAccepted();
            return created;
        } catch (DataIntegrityViolationException e) {
            CheckoutOrder concurrent = repository.findByOwnerAndIdempotencyKey(owner, key).orElseThrow(() -> e);
            return verifyRequest(concurrent, productId, quantity, amount);
        }
    }

    private CheckoutOrder verifyRequest(CheckoutOrder order, String productId, int quantity, BigDecimal amount) {
        if (!order.getProductId().equals(productId) || order.getQuantity() != quantity
                || order.getAmount().compareTo(amount) != 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Chave de idempotência já usada com outros dados");
        }
        return order;
    }

    public CheckoutOrder find(String owner, UUID id) {
        return repository.findByIdAndOwner(id, owner)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Checkout não encontrado"));
    }

    public Page<CheckoutOrder> history(String owner, Pageable pageable) {
        return repository.findByOwnerOrderByCreatedAtDesc(owner, pageable);
    }
}
