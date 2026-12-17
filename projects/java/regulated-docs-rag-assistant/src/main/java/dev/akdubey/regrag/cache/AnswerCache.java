package dev.akdubey.regrag.cache;

import java.util.Optional;

/**
 * Cache of serialised answers keyed by corpus version, as-of date, mode, generator and normalised question, so a
 * re-index changes every key and stale answers are never served. Questions with personal data are never cached.
 *
 * @author Animesh Kumar Dubey
 */
public interface AnswerCache {

    Optional<String> get(String key);

    void put(String key, String value);

    String name();
}
