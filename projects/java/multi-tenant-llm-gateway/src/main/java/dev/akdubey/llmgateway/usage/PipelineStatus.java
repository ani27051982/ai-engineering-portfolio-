package dev.akdubey.llmgateway.usage;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * Collects whatever parts of the usage pipeline are running into one admin view:
 * the dispatcher buffer, the billing consumer counters and the consumer group lag.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class PipelineStatus {

    /** A named section contributed by an optional component (consumer, lag reader). */
    public interface Section extends Supplier<Map<String, Object>> {
        String name();
    }

    private final Environment environment;
    private final ObjectProvider<AsyncUsageDispatcher> dispatchers;
    private final ObjectProvider<Section> sections;

    public PipelineStatus(Environment environment, ObjectProvider<AsyncUsageDispatcher> dispatchers,
                          ObjectProvider<Section> sections) {
        this.environment = environment;
        this.dispatchers = dispatchers;
        this.sections = sections;
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("profiles", List.of(environment.getActiveProfiles()));
        AsyncUsageDispatcher dispatcher = dispatchers.getIfAvailable();
        out.put("dispatcher", dispatcher != null ? dispatcher.stats() : Map.of("sink", "none"));
        sections.orderedStream().forEach(s -> out.put(s.name(), s.get()));
        return out;
    }
}
