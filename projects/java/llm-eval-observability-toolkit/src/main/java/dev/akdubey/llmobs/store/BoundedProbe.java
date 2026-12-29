package dev.akdubey.llmobs.store;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Asks the store a small question for {@code /readyz} or {@code /metrics} without ever waiting long: a database host
 * that vanished lets a query hang until the socket times out. One question is under way at a time, and callers get
 * the last known answer when it takes more than {@link #LIMIT} or fails.
 *
 * @author Animesh Kumar Dubey
 */
public final class BoundedProbe<T> {

    static final Duration LIMIT = Duration.ofMillis(2500);

    private final Supplier<T> question;
    private volatile T last;
    private CompletableFuture<T> running;

    public BoundedProbe(Supplier<T> question, T initial) {
        this.question = question;
        this.last = initial;
    }

    /** The answer, or the last known one. */
    public T get() {
        return get(null);
    }

    /** The answer, or {@code otherwise} when there is none in time (null: the last known one). */
    public T get(T otherwise) {
        try {
            last = ask().get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
            return last;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // Down or slow; the store logs its own failures.
        }
        return otherwise == null ? last : otherwise;
    }

    private synchronized CompletableFuture<T> ask() {
        if (running == null || running.isDone()) {
            CompletableFuture<T> f = new CompletableFuture<>();
            running = f;
            Thread.ofVirtual().name("store-probe").start(() -> {
                try {
                    f.complete(question.get());
                } catch (RuntimeException e) {
                    f.completeExceptionally(e);
                }
            });
        }
        return running;
    }
}
