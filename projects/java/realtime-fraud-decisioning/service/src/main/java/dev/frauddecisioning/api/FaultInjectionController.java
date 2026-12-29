package dev.frauddecisioning.api;

import dev.frauddecisioning.model.FaultInjectingScorer;
import dev.frauddecisioning.security.Actor;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Lets a demo flip the model into ERROR or SLOW mode to show the rules only fallback. Off unless enabled.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping("/v1/admin/fault-injection")
@ConditionalOnProperty(name = "fraud.admin.fault-injection-enabled", havingValue = "true")
public class FaultInjectionController {

    public record ModeRequest(@NotNull FaultInjectingScorer.Mode mode) {
    }

    private static final Logger log = LoggerFactory.getLogger(FaultInjectionController.class);

    private final FaultInjectingScorer scorer;

    public FaultInjectionController(FaultInjectingScorer scorer) {
        this.scorer = scorer;
    }

    @GetMapping
    public Map<String, Object> get() {
        return Map.of("mode", scorer.mode());
    }

    @PutMapping
    public Map<String, Object> set(@Valid @RequestBody ModeRequest request) {
        scorer.setMode(request.mode());
        log.warn("Fault injection set to {} by {}", request.mode(), Actor.current().name());
        return Map.of("mode", scorer.mode());
    }
}
