package dev.frauddecisioning.api;

import dev.frauddecisioning.messaging.CaseNotification;
import dev.frauddecisioning.messaging.CaseNotifications;
import java.util.List;
import java.util.Optional;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Reads the projection that the fraud-review-notifier consumer group builds from fraud.decisions.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping("/v1/cases")
@Profile("kafka")
public class CaseController {

    private final CaseNotifications notifications;

    public CaseController(CaseNotifications notifications) {
        this.notifications = notifications;
    }

    @GetMapping
    public List<CaseNotification> list(@RequestParam(required = false) CaseNotification.Status status) {
        return notifications.list(Optional.ofNullable(status));
    }

    @GetMapping("/{transactionId}")
    public ResponseEntity<CaseNotification> get(@PathVariable String transactionId) {
        return ResponseEntity.of(notifications.find(transactionId));
    }
}
