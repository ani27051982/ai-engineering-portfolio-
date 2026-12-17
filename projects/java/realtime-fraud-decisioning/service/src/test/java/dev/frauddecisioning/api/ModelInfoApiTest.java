package dev.frauddecisioning.api;

import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

/**
 * Tests for the model info endpoint: loaded model features, reason codes and
 * the effective decision policy.
 *
 * @author Animesh Kumar Dubey
 */
@SpringBootTest(properties = {"fraud.thresholds.review=0.35", "fraud.rules.blocked-countries=KP,XX"})
@AutoConfigureMockMvc
class ModelInfoApiTest {

    @Autowired
    private MockMvc mvc;

    @Test
    void describesTheLoadedModelFeaturesAndReasonCodes() throws Exception {
        mvc.perform(get("/v1/model"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.modelVersion").value("fraud-lr-1.0.0"))
                .andExpect(jsonPath("$.modelType").value("logistic_regression"))
                .andExpect(jsonPath("$.schemaVersion").value(1))
                .andExpect(jsonPath("$.timeoutMs").value(50))
                .andExpect(jsonPath("$.features", hasSize(14)))
                .andExpect(jsonPath("$.features[0].name").value("log_amount"))
                .andExpect(jsonPath("$.features[0].reasonCode").value("HIGH_AMOUNT"))
                .andExpect(jsonPath("$.features[0].coefficient", closeTo(0.4984, 1e-4)))
                .andExpect(jsonPath("$.features[?(@.name == 'mcc_gift_cards')].reasonCode",
                        hasItem("RISKY_MERCHANT_GIFT_CARDS")));
    }

    @Test
    void reportsTheEffectiveDecisionPolicy() throws Exception {
        mvc.perform(get("/v1/model"))
                .andExpect(jsonPath("$.thresholds.review").value(0.35))
                .andExpect(jsonPath("$.thresholds.decline").value(0.80))
                .andExpect(jsonPath("$.thresholds.exportedReview").value(0.29737448075813194))
                .andExpect(jsonPath("$.rules.blockedCountries", contains("KP", "XX")))
                .andExpect(jsonPath("$.rules.maxAmount").value(10000))
                .andExpect(jsonPath("$.rules.fallbackReviewAmount").value(2000))
                .andExpect(jsonPath("$.rules.fallbackVelocity1hLimit").value(5))
                .andExpect(jsonPath("$.faultInjectionEnabled").value(false))
                .andExpect(jsonPath("$.stores", hasSize(0)));
    }
}
