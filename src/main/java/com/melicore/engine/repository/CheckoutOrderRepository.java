package com.melicore.engine.repository;

import com.melicore.engine.domain.CheckoutOrder;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface CheckoutOrderRepository extends JpaRepository<CheckoutOrder, UUID> {
    Optional<CheckoutOrder> findByOwnerAndIdempotencyKey(String owner, String key);
    Optional<CheckoutOrder> findByIdAndOwner(UUID id, String owner);
    Page<CheckoutOrder> findByOwnerOrderByCreatedAtDesc(String owner, Pageable pageable);

    @Query("select o.id from CheckoutOrder o where o.status in ('PENDING', 'PROCESSING') "
            + "or (o.status = 'FAILED' and o.paymentStatus in ('PENDING', 'APPROVED')) order by o.createdAt")
    List<UUID> findPendingIds();

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select o from CheckoutOrder o where o.id = :id")
    Optional<CheckoutOrder> findLockedById(@Param("id") UUID id);
}
