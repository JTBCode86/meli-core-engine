package com.melicore.engine.controller;

import com.melicore.engine.config.SecurityConfig;
import com.melicore.engine.service.DeadLetterReplayService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.Mockito.verify;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.csrf;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = DeadLetterReplayController.class,
        properties = {"melicore.demo.username=test-user", "melicore.demo.password=test-only-password"})
@Import(SecurityConfig.class)
class DeadLetterReplayControllerTest {
    @Autowired MockMvc mvc;
    @MockBean DeadLetterReplayService replay;

    @Test
    void requiresAuthenticationCsrfAndValidCoordinates() throws Exception {
        mvc.perform(post("/api/v1/admin/dlq/replay").with(csrf())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"partition\":0,\"offset\":3}"))
                .andExpect(status().isUnauthorized());
        var auth = httpBasic("test-user", "test-only-password");
        mvc.perform(post("/api/v1/admin/dlq/replay").with(auth)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"partition\":0,\"offset\":3}"))
                .andExpect(status().isForbidden());
        mvc.perform(post("/api/v1/admin/dlq/replay").with(auth).with(csrf())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"partition\":-1}"))
                .andExpect(status().isBadRequest());
        mvc.perform(post("/api/v1/admin/dlq/replay").with(auth).with(csrf())
                        .contentType(MediaType.APPLICATION_JSON).content("{\"partition\":0,\"offset\":3}"))
                .andExpect(status().isAccepted());
        verify(replay).replay(0, 3);
    }
}
