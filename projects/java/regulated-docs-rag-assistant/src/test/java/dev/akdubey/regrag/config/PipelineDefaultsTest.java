package dev.akdubey.regrag.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.akdubey.regrag.http.HttpTransport;
import dev.akdubey.regrag.pipeline.EngineSettings;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.mock.env.MockEnvironment;

/**
 * The service answers with the settings of application.yml, the eval gate measures {@link EngineSettings#defaults()}:
 * the two must be the same. Also the embedding sizes that cannot work, which must stop the start with a clear message.
 *
 * @author Animesh Kumar Dubey
 */
class PipelineDefaultsTest {

    private static RegragProperties shipped(Map<String, Object> overrides) throws Exception {
        StandardEnvironment env = new StandardEnvironment();
        env.getPropertySources().forEach(s -> env.getPropertySources().remove(s.getName()));
        env.getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource("test", overrides));
        new YamlPropertySourceLoader().load("application", new ClassPathResource("application.yml"))
                .forEach(env.getPropertySources()::addLast);
        return Binder.get(env).bindOrCreate("regrag", RegragProperties.class);
    }

    @Test
    void theServiceAnswersWithTheSettingsTheGateMeasures() throws Exception {
        assertThat(shipped(Map.of()).pipeline().toSettings()).isEqualTo(EngineSettings.defaults());
    }

    @Test
    void embeddingSizesThatCannotWorkStopTheStart() throws Exception {
        CoreConfiguration core = new CoreConfiguration();
        HttpTransport none = (uri, headers, body, timeout) -> null;
        MockEnvironment env = new MockEnvironment().withProperty("VOYAGE_API_KEY", "k");
        RegragProperties voyage = shipped(Map.of("REGRAG_EMBEDDER", "voyage"));
        assertThatThrownBy(() -> core.embedder(voyage, env, none)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("[256, 512, 1024, 2048]").hasMessageContaining("REGRAG_EMBEDDING_DIMENSIONS");
        RegragProperties sized = shipped(Map.of("REGRAG_EMBEDDER", "voyage", "REGRAG_EMBEDDING_DIMENSIONS", "512"));
        assertThat(core.embedder(sized, env, none).dimensions()).isEqualTo(512);
        env.setActiveProfiles("postgres");
        assertThatThrownBy(() -> core.embedder(sized, env, none)).hasMessageContaining("vector(384)");
    }
}
