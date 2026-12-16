package dev.frauddecisioning.api;

import dev.frauddecisioning.events.DecisionEvent;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.events.ReplayService;
import dev.frauddecisioning.features.AccountView;
import dev.frauddecisioning.features.FeatureStore;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Operational endpoints. In a real deployment these sit behind authentication; this reference build leaves them open.
 */
@RestController
@RequestMapping("/v1/admin")
public class AdminController {

    private final ReplayService replayService;
    private final EventLog eventLog;
    private final FeatureStore featureStore;

    public AdminController(ReplayService replayService, EventLog eventLog, FeatureStore featureStore) {
        this.replayService = replayService;
        this.eventLog = eventLog;
        this.featureStore = featureStore;
    }

    @PostMapping("/replay")
    public ReplayService.ReplayResult replay() {
        return replayService.replay();
    }

    @GetMapping("/events")
    public List<DecisionEvent> events(@RequestParam(defaultValue = "20") int limit) {
        return eventLog.tail(Math.max(1, Math.min(limit, 1000)));
    }

    @GetMapping("/features/{accountId}")
    public ResponseEntity<AccountView> features(@PathVariable String accountId) {
        return ResponseEntity.of(featureStore.describe(accountId));
    }
}
