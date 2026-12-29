package dev.akdubey.regrag.web;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.akdubey.regrag.TestEngines;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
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

    /** A clock that stands still: with the real one the third ask may fall into the next minute's window. */
    @TestConfiguration
    static class FixedClock {
        @Bean
        @Primary
        Clock fixedClock() {
            return TestEngines.CLOCK;
        }
    }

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
