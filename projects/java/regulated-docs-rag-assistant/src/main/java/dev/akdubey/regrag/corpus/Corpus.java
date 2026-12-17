package dev.akdubey.regrag.corpus;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * An immutable set of document versions and their chunks, with the version rules: for any date, the version of
 * a document that is in force is the one with the latest effective date on or before that date. Superseded and
 * not-yet-effective versions stay indexed so a question can be asked "as of" an earlier date.
 *
 * @author Animesh Kumar Dubey
 */
public final class Corpus {

    private final List<CorpusDocument> documents;
    private final List<Chunk> chunks;
    private final Map<String, Chunk> byId;
    private final String version;

    public Corpus(List<CorpusDocument> documents, Chunker chunker) {
        Map<String, CorpusDocument> unique = new LinkedHashMap<>();
        for (CorpusDocument d : documents) {
            if (unique.put(d.meta().versionKey(), d) != null) {
                throw new CorpusException("duplicate document version " + d.meta().versionKey());
            }
        }
        this.documents = unique.values().stream()
                .sorted(Comparator.comparing((CorpusDocument d) -> d.meta().docId())
                        .thenComparing(d -> d.meta().effectiveDate()))
                .toList();
        List<Chunk> all = new ArrayList<>();
        for (CorpusDocument d : this.documents) {
            all.addAll(chunker.chunk(d));
        }
        this.chunks = List.copyOf(all);
        this.byId = all.stream().collect(Collectors.toUnmodifiableMap(Chunk::chunkId, c -> c));
        this.version = fingerprint(this.documents);
    }

    public List<CorpusDocument> documents() {
        return documents;
    }

    public List<Chunk> chunks() {
        return chunks;
    }

    public Chunk chunk(String chunkId) {
        return byId.get(chunkId);
    }

    /** A short hash of every document version and its content: changes whenever the corpus does. */
    public String version() {
        return version;
    }

    /** {@code doc_id:version} of the versions in force on {@code asOf}, one per document id. */
    public Set<String> versionsInForce(LocalDate asOf) {
        Map<String, DocumentMeta> current = new LinkedHashMap<>();
        for (CorpusDocument d : documents) {
            DocumentMeta m = d.meta();
            if (m.effectiveDate().isAfter(asOf)) {
                continue;
            }
            DocumentMeta seen = current.get(m.docId());
            // Latest effective date wins; on the same date the higher version wins.
            if (seen == null || m.effectiveDate().isAfter(seen.effectiveDate())
                    || (m.effectiveDate().equals(seen.effectiveDate())
                    && compareVersions(m.version(), seen.version()) > 0)) {
                current.put(m.docId(), m);
            }
        }
        return current.values().stream().map(DocumentMeta::versionKey).collect(Collectors.toUnmodifiableSet());
    }

    /** Whether this version was replaced by a later one that is in force on {@code asOf}. */
    public boolean isSuperseded(DocumentMeta meta, LocalDate asOf) {
        return !meta.effectiveDate().isAfter(asOf) && !versionsInForce(asOf).contains(meta.versionKey());
    }

    /** Compares dotted versions numerically: 1.10 is after 1.9. */
    public static int compareVersions(String a, String b) {
        String[] x = a.split("\\.");
        String[] y = b.split("\\.");
        for (int i = 0; i < Math.max(x.length, y.length); i++) {
            int xi = i < x.length ? Integer.parseInt(x[i]) : -1;
            int yi = i < y.length ? Integer.parseInt(y[i]) : -1;
            if (xi != yi) {
                return Integer.compare(xi, yi);
            }
        }
        return 0;
    }

    /**
     * The same corpus version as the Python build: SHA-256 over {@code doc_id:version=sha256;} of every document
     * in key order, first 16 hex characters. Cache keys include it, so a re-index invalidates cached answers.
     */
    private static String fingerprint(List<CorpusDocument> documents) {
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            documents.stream().sorted(Comparator.comparing((CorpusDocument d) -> d.meta().versionKey()))
                    .forEach(d -> sha.update((d.meta().versionKey() + "=" + d.sha256() + ";")
                            .getBytes(StandardCharsets.UTF_8)));
            return HexFormat.of().formatHex(sha.digest()).substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
