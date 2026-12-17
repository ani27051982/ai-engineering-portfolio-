package dev.akdubey.llmobs.evals;

import java.util.Optional;

/**
 * Judge verdicts by key, so the same completion is never judged twice (a judge call costs money and time).
 * In memory by default, Redis when {@code REDIS_URL} is set (shared by replicas and kept across restarts).
 *
 * @author Animesh Kumar Dubey
 */
public interface JudgeCache {

    Optional<Judge.JudgeVerdict> get(String key);

    void put(String key, Judge.JudgeVerdict verdict);
}
