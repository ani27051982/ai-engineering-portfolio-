package dev.akdubey.ledger.api;

import dev.akdubey.ledger.error.ErrorCode;
import dev.akdubey.ledger.error.LedgerException;
import dev.akdubey.ledger.idempotency.IdempotencyService;
import dev.akdubey.ledger.idempotency.IdempotencyService.Result;
import dev.akdubey.ledger.reconciliation.ReconciliationReport;
import dev.akdubey.ledger.reconciliation.ReconciliationService;
import dev.akdubey.ledger.store.LedgerStore;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

/**
 * Reconciliation of processor settlement files, sent as {@code text/csv} or as the {@code file} part of a
 * multipart form. 201 for a new run; 200 with the stored report when the same file was reconciled before.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
@RequestMapping(path = "/v1/reconciliations", produces = MediaType.APPLICATION_JSON_VALUE)
public class ReconciliationController {

    /** One line of GET /v1/reconciliations. */
    public record RunView(String id, String fileSha256, String fileName, int rowsInFile, Instant createdAt) {
    }

    private final ReconciliationService service;
    private final Idempotent idem;

    public ReconciliationController(ReconciliationService service, Idempotent idem) {
        this.service = service;
        this.idem = idem;
    }

    @PostMapping(consumes = {"text/csv", MediaType.TEXT_PLAIN_VALUE, MediaType.APPLICATION_OCTET_STREAM_VALUE})
    public ResponseEntity<String> csv(@RequestHeader(value = Idempotent.KEY_HEADER, required = false) String key,
                                      @RequestHeader(value = "X-File-Name", required = false) String fileName,
                                      @RequestBody(required = false) byte[] body, HttpServletRequest request) {
        IdempotencyService.requireKey(key);
        return run(key, fileName == null ? "upload.csv" : fileName, body == null ? new byte[0] : body, request);
    }

    @PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<String> multipart(@RequestHeader(value = Idempotent.KEY_HEADER, required = false)
                                            String key,
                                            @RequestPart(name = "file", required = false) MultipartFile file,
                                            HttpServletRequest request) throws IOException {
        IdempotencyService.requireKey(key);
        if (file == null) {
            throw new LedgerException(ErrorCode.INVALID_SETTLEMENT_FILE, "multipart upload needs a 'file' part");
        }
        return run(key, file.getOriginalFilename() == null ? "upload.csv" : file.getOriginalFilename(),
                file.getBytes(), request);
    }

    private ResponseEntity<String> run(String key, String fileName, byte[] body, HttpServletRequest request) {
        String name = fileName.length() > 200 ? fileName.substring(0, 200) : fileName;
        return idem.bytes(Idempotent.PLATFORM_SCOPE, key, request, body, () -> {
            ReconciliationService.Run run = service.reconcile(body, name);
            return new Result(run.rerun() ? 200 : 201, run.report());
        });
    }

    @GetMapping("/{id}")
    public ReconciliationReport get(@PathVariable String id) {
        return service.report(id);
    }

    @GetMapping
    public Views.ListView<RunView> list(@RequestParam(defaultValue = "20") int limit) {
        List<LedgerStore.ReconciliationRecord> runs = service.recent(Math.max(1, Math.min(limit, 100)));
        return Views.ListView.of(runs.stream().map(r -> new RunView(r.id(), r.fileSha256(), r.fileName(),
                r.rowsInFile(), r.createdAt())).toList());
    }
}
