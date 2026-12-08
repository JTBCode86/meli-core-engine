package com.melicore.engine.repository;

import com.melicore.engine.domain.PaymentProjection;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface PaymentProjectionRepository extends JpaRepository<PaymentProjection, UUID> {}
