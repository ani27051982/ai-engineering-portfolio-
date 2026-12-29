package dev.akdubey.regrag.corpus;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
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

    /** Orders versions of one document: by effective date, then by version number. */
    private static final Comparator<DocumentMeta> LATEST = Comparator.comparing(DocumentMeta::effectiveDate)
            .thenComparing(DocumentMeta::version, Corpus::compareVersions);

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

    /**
     * {@code doc_id:version} of the versions in force on {@code asOf}, at most one per document id. The current
     * version of a document id is its latest effective one. When another effective version names it in
     * {@code supersedes}, it is not in force: a version of the same document id that names it takes its place,
     * otherwise that document id has no version in force (an older version never comes back).
     */
    public Set<String> versionsInForce(LocalDate asOf) {
        Map<String, List<DocumentMeta>> effective = new LinkedHashMap<>();
        documents.stream().map(CorpusDocument::meta).filter(m -> !m.effectiveDate().isAfter(asOf))
                .forEach(m -> effective.computeIfAbsent(m.docId(), k -> new ArrayList<>()).add(m));
        Map<String, List<DocumentMeta>> replacements = replacements(asOf);
        Set<String> inForce = new HashSet<>();
        for (List<DocumentMeta> versions : effective.values()) {
            DocumentMeta current = versions.stream().max(LATEST).orElseThrow();
            Set<String> seen = new HashSet<>();
            while (current != null) {
                List<DocumentMeta> by = replacements.getOrDefault(current.versionKey(), List.of());
                // Versions that name each other in a ring: the one the ring comes back to stays, or none would.
                if (by.isEmpty() || !seen.add(current.versionKey())) {
                    inForce.add(current.versionKey());
                    break;
                }
                String docId = current.docId();
                current = by.stream().filter(m -> m.docId().equals(docId)).max(LATEST).orElse(null);
            }
        }
        return Set.copyOf(inForce);
    }

    /**
     * For each version named by a {@code supersedes}, the versions effective on {@code asOf} that name it. A version
     * that names itself and two versions that name each other have no effect.
     */
    public Map<String, List<DocumentMeta>> replacements(LocalDate asOf) {
        Map<String, DocumentMeta> effective = new LinkedHashMap<>();
        documents.stream().map(CorpusDocument::meta).filter(m -> !m.effectiveDate().isAfter(asOf))
                .forEach(m -> effective.put(m.versionKey(), m));
        Map<String, List<DocumentMeta>> out = new LinkedHashMap<>();
        for (DocumentMeta m : effective.values()) {
            String target = m.supersedes();
            if (target == null || target.equals(m.versionKey())) {
                continue;
            }
            DocumentMeta old = effective.get(target);
            if (old != null && m.versionKey().equals(old.supersedes())) {
                continue;
            }
            out.computeIfAbsent(target, k -> new ArrayList<>()).add(m);
        }
        return out;
    }

    /** Compares dotted versions numerically: 1.10 is after 1.9. */
    public static int compareVersions(String a, String b) {
        String[] x = a.split("\\.");
        String[] y = b.split("\\.");
        BigInteger missing = BigInteger.ONE.negate();
        for (int i = 0; i < Math.max(x.length, y.length); i++) {
            // BigInteger: a version may be a time stamp such as 202504011200, which does not fit an int.
            int c = (i < x.length ? new BigInteger(x[i]) : missing).compareTo(
                    i < y.length ? new BigInteger(y[i]) : missing);
            if (c != 0) {
                return c;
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
