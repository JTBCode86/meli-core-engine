package com.melicore.engine.controller;

import com.melicore.engine.config.SecurityConfig;
import com.melicore.engine.domain.CheckoutOrder;
import com.melicore.engine.service.CheckoutOrderService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.PageImpl;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {CheckoutController.class, CsrfController.class},
        properties = {"melicore.demo.username=test-user", "melicore.demo.password=test-only-password"})
@Import(SecurityConfig.class)
class CheckoutControllerTest {
    @Autowired MockMvc mvc;
    @MockBean CheckoutOrderService orders;

    @Test
    void requiresAuthenticationAndCsrf() throws Exception {
        mvc.perform(get("/api/v1/checkout")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/v1/checkout").with(httpBasic("test-user", "wrong")))
                .andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/checkout").with(httpBasic("test-user", "test-only-password"))
                        .header("Idempotency-Key", "key-1").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isForbidden());
        mvc.perform(get("/api/v1/csrf").with(httpBasic("test-user", "test-only-password")))
                .andExpect(status().isOk()).andExpect(jsonPath("$.token").isNotEmpty());
    }

    @Test
    void acceptsValidCheckoutAndDefaults() throws Exception {
        CheckoutOrder order = new CheckoutOrder("test-user", "key-1", "PROD-MELI-01", 1, new BigDecimal("150.00"));
        when(orders.create(eq("test-user"), eq("key-1"), eq("PROD-MELI-01"), eq(1), any()))
                .thenReturn(order);
        mvc.perform(post("/api/v1/checkout").with(httpBasic("test-user", "test-only-password")).with(csrf())
                        .header("Idempotency-Key", "key-1").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", "/api/v1/checkout/order-" + order.getId()))
                .andExpect(content().string(org.hamcrest.Matchers.containsString(order.getId().toString())));
        verify(orders).create("test-user", "key-1", "PROD-MELI-01", 1, new BigDecimal("150.00"));
    }

    @Test
    void rejectsMissingOrInvalidKeyAndInvalidValues() throws Exception {
        var auth = httpBasic("test-user", "test-only-password");
        mvc.perform(post("/api/v1/checkout").with(auth).with(csrf()).contentType(MediaType.APPLICATION_JSON)
                        .content("{}")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/checkout").with(auth).with(csrf()).header("Idempotency-Key", "bad key")
                        .contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/checkout").with(auth).with(csrf()).header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":-1,\"quantity\":0}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/checkout").with(auth).with(csrf()).header("Idempotency-Key", "key-1")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"productId\":\"   \"}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void servesOwnedOrderAndHistory() throws Exception {
        CheckoutOrder order = new CheckoutOrder("test-user", "key", "p", 2, new BigDecimal("10.00"));
        order.setPaymentStatus("REVIEW");
        when(orders.find("test-user", order.getId())).thenReturn(order);
        when(orders.history(eq("test-user"), any())).thenReturn(new PageImpl<>(List.of(order)));
        var auth = httpBasic("test-user", "test-only-password");
        mvc.perform(get("/api/v1/checkout/order-" + order.getId()).with(auth))
                .andExpect(status().isOk()).andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.paymentStatus").value("REVIEW"))
                .andExpect(jsonPath("$.productId").value("p"));
        mvc.perform(get("/api/v1/checkout").with(auth))
                .andExpect(status().isOk()).andExpect(jsonPath("$.content[0].workflowId").value("order-" + order.getId()));
        mvc.perform(get("/api/v1/checkout/not-an-order").with(auth)).andExpect(status().isBadRequest());
        mvc.perform(get("/api/v1/checkout").param("page", "-1").with(auth)).andExpect(status().isBadRequest());
    }
}
