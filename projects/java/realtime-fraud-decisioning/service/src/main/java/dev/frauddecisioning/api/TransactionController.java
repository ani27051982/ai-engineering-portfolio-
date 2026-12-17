package dev.frauddecisioning.api;

import dev.frauddecisioning.decision.DecisionService;
import dev.frauddecisioning.decision.ScoreOutcome;
import dev.frauddecisioning.decision.ScoreResponse;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller that scores a transaction and sets a header saying whether it
 * was an idempotent replay.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping("/v1/transactions")
public class TransactionController {

    public static final String IDEMPOTENT_REPLAY_HEADER = "Idempotent-Replay";

    private final DecisionService decisionService;

    public TransactionController(DecisionService decisionService) {
        this.decisionService = decisionService;
    }

    @PostMapping("/score")
    public ResponseEntity<ScoreResponse> score(@Valid @RequestBody ScoreRequest request) {
        ScoreOutcome outcome = decisionService.score(request.toTransaction());
        return ResponseEntity.ok()
                .header(IDEMPOTENT_REPLAY_HEADER, Boolean.toString(outcome.idempotentReplay()))
                .body(outcome.response());
    }
}
