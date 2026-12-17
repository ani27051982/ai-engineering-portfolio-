package dev.akdubey.regrag.corpus;

import java.time.LocalDate;

/**
 * Front matter of one controlled document version: identity, version, when it takes effect, who owns it and
 * which earlier version it replaces ({@code doc_id:version}, or null for a first version).
 *
 * @author Animesh Kumar Dubey
 */
public record DocumentMeta(
        String docId,
        String title,
        String version,
        LocalDate effectiveDate,
        String owner,
        String supersedes,
        String sourceFile) {

    /** {@code doc_id:version}, the key used by {@link #supersedes()}. */
    public String versionKey() {
        return docId + ":" + version;
    }
}
