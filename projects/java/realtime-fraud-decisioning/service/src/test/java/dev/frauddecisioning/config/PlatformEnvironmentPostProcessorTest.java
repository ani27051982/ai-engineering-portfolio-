package dev.frauddecisioning.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

class PlatformEnvironmentPostProcessorTest {

    /** The surefire run sets fraud.env-profiles=false as a system property; these maps take precedence over it. */
    private static StandardEnvironment env(Map<String, Object> vars) {
        StandardEnvironment env = new StandardEnvironment();
        Map<String, Object> withDefault = new java.util.HashMap<>(vars);
        withDefault.putIfAbsent("fraud.env-profiles", "true");
        env.getPropertySources().addFirst(new MapPropertySource("test-vars", withDefault));
        return env;
    }

    @Test
    void databaseUrlBecomesJdbcPropertiesWithDecodedCredentials() {
        Map<String, Object> props = PlatformEnvironmentPostProcessor.datasourceProperties(
                "postgresql://fraud%40svc:p+ss%3Aword@db.internal:6543/fraud?sslmode=require");

        assertThat(props).containsEntry("spring.datasource.url",
                        "jdbc:postgresql://db.internal:6543/fraud?sslmode=require")
                .containsEntry("spring.datasource.username", "fraud@svc")
                .containsEntry("spring.datasource.password", "p+ss:word");
        assertThat(PlatformEnvironmentPostProcessor.datasourceProperties("postgres://localhost/fraud"))
                .containsOnly(Map.entry("spring.datasource.url", "jdbc:postgresql://localhost/fraud"));
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.datasourceProperties("mysql://localhost/x"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void connectionVariablesSwitchOnTheirProfiles() {
        StandardEnvironment env = env(Map.of(
                "DATABASE_URL", "postgresql://u:p@localhost:5432/fraud",
                "REDIS_URL", "redis://localhost:6379/2",
                "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"));

        new PlatformEnvironmentPostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getActiveProfiles()).containsExactly("postgres", "redis", "kafka");
        assertThat(env.getProperty("spring.datasource.url")).isEqualTo("jdbc:postgresql://localhost:5432/fraud");
        assertThat(env.getProperty("spring.datasource.password")).isEqualTo("p");
        assertThat(env.getProperty("spring.data.redis.url")).isEqualTo("redis://localhost:6379/2");
        assertThat(env.getProperty("spring.data.redis.database")).isEqualTo("2");
    }

    @Test
    void theDatabaseIndexOfRedisUrlReachesTheConnectionFactory() {
        // Spring Boot 3.4 ignores the path of spring.data.redis.url; without the explicit index this would be 0.
        String[] properties = PlatformEnvironmentPostProcessor.redisProperties("redis://localhost:6379/2").entrySet()
                .stream().map(e -> e.getKey() + "=" + e.getValue()).toArray(String[]::new);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(RedisAutoConfiguration.class))
                .withPropertyValues(properties)
                .run(context -> assertThat(context.getBean(LettuceConnectionFactory.class).getDatabase()).isEqualTo(2));
        assertThatThrownBy(() -> PlatformEnvironmentPostProcessor.redisProperties("redis://localhost:6379/two"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nothingChangesWithoutVariablesAndProfilesStayOffWhenDisabled() {
        StandardEnvironment empty = env(Map.of());
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(empty, new SpringApplication());
        assertThat(empty.getActiveProfiles()).isEmpty();
        assertThat(empty.getPropertySources().contains(PlatformEnvironmentPostProcessor.SOURCE_NAME)).isFalse();

        StandardEnvironment disabled = env(Map.of("DATABASE_URL", "postgresql://localhost/fraud",
                "fraud.env-profiles", "false"));
        new PlatformEnvironmentPostProcessor().postProcessEnvironment(disabled, new SpringApplication());
        assertThat(disabled.getActiveProfiles()).isEmpty();
        assertThat(disabled.getProperty("spring.datasource.url")).isEqualTo("jdbc:postgresql://localhost/fraud");
    }
}
