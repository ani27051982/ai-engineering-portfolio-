package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.config.GatewayProperties;
import dev.akdubey.llmgateway.usage.JdbcUsageReader;
import java.time.Clock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** In-memory defaults. The postgres and redis profiles register their own implementations.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
public class TenantConfiguration {

    @Bean
    @Profile("!postgres")
    TenantRegistry configTenantRegistry(GatewayProperties properties) {
        return new ConfigTenantRegistry(properties);
    }

    @Bean
    @Profile("!redis")
    RateLimiter localRateLimiter() {
        return new LocalRateLimiter();
    }

    @Bean
    @Profile("!redis")
    TokenBudget localTokenBudget(Clock clock, ObjectProvider<JdbcUsageReader> usageReader) {
        return new LocalTokenBudget(clock, JdbcUsageReader.earlierUsage(usageReader));
    }
}
