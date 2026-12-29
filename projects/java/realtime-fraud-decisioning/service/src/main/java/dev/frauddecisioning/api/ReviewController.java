package dev.frauddecisioning.api;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.Reviewer;
import dev.frauddecisioning.security.Actor;
import dev.frauddecisioning.store.DecisionStore;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST controller that lists review cases and resolves a case to an outcome
 * with an optional note.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping("/v1/reviews")
public class ReviewController {

    public record ResolveRequest(@NotNull Decision outcome, @Size(max = 500)
            @Pattern(regexp = "[^\\u0000]*", message = "must not contain a NUL character") String note) {
    }

    private static final Logger log = LoggerFactory.getLogger(ReviewController.class);

    private final DecisionStore store;

    public ReviewController(DecisionStore store) {
        this.store = store;
    }

    @GetMapping
    public List<ReviewCase> list(@RequestParam(required = false) ReviewCase.Status status) {
        return store.reviews(Optional.ofNullable(status));
    }

    /** Resolves the case and records its REVIEW_RESOLVED event in one write (one transaction with Postgres). */
    @PostMapping("/{id}/resolve")
    public ReviewCase resolve(@PathVariable String id, @Valid @RequestBody ResolveRequest request) {
        Actor by = Actor.current();
        ReviewCase resolved = store.resolveReview(id, request.outcome(), request.note(), Reviewer.of(by));
        log.info("Review {} resolved to {} by {}", id, request.outcome(), by.name());
        return resolved;
    }
}
