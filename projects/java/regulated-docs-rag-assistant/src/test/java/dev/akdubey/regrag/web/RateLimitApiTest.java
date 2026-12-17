package dev.akdubey.regrag.web;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/**
 * The per-client ask limit answers 429 with a JSON error once the window is used up.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"regrag.ask-rate-limit-per-minute=2", "regrag.pipeline.generator=extractive"})
@AutoConfigureMockMvc
class RateLimitApiTest {

    @Autowired
    MockMvc mvc;

    @Test
    void thirdAskInAMinuteIsRateLimited() throws Exception {
        String body = "{\"question\":\"What makes an incident severity 1?\"}";
        for (int i = 0; i < 2; i++) {
            mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON).content(body))
                    .andExpect(status().isOk());
        }
        mvc.perform(post("/v1/ask").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isTooManyRequests()).andExpect(jsonPath("$.error").value("rate_limited"));
    }
}
