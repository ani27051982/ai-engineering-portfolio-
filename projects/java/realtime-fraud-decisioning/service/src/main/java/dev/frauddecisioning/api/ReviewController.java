package dev.frauddecisioning.api;

import dev.frauddecisioning.decision.Decision;
import dev.frauddecisioning.events.EventLog;
import dev.frauddecisioning.review.ReviewCase;
import dev.frauddecisioning.review.ReviewQueue;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Optional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/reviews")
public class ReviewController {

    public record ResolveRequest(@NotNull Decision outcome, @Size(max = 500) String note) {
    }

    private final ReviewQueue reviewQueue;
    private final EventLog eventLog;

    public ReviewController(ReviewQueue reviewQueue, EventLog eventLog) {
        this.reviewQueue = reviewQueue;
        this.eventLog = eventLog;
    }

    @GetMapping
    public List<ReviewCase> list(@RequestParam(required = false) ReviewCase.Status status) {
        return reviewQueue.list(Optional.ofNullable(status));
    }

    @PostMapping("/{id}/resolve")
    public ReviewCase resolve(@PathVariable String id, @Valid @RequestBody ResolveRequest request) {
        ReviewCase resolved = reviewQueue.resolve(id, request.outcome(), request.note());
        eventLog.appendReviewResolved(id, request.outcome());
        return resolved;
    }
}
