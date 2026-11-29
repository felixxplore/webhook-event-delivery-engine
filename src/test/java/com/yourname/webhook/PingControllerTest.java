package com.yourname.webhook;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import com.yourname.webhook.common.PingController;

/** Plain unit test: needs no Docker, so `mvn verify` works even before infra is up. */
class PingControllerTest {

    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new PingController()).build();

    @Test
    void pingReturnsOk() throws Exception {
        mvc.perform(get("/api/v1/ping"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ok"));
    }
}
