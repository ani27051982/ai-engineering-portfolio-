package dev.frauddecisioning.model;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Wraps the real scorer so the fallback path can be demonstrated on a running service. The mode
 * can only be changed through the admin endpoint, which exists only when
 * {@code fraud.admin.fault-injection-enabled=true}.
 *
 * @author Animesh Kumar Dubey
 */
public class FaultInjectingScorer implements ModelScorer {

    public enum Mode {
        NONE,
        ERROR,
        SLOW
    }

    private final ModelScorer delegate;
    private final long slowDelayMs;
    private final AtomicReference<Mode> mode = new AtomicReference<>(Mode.NONE);

    public FaultInjectingScorer(ModelScorer delegate, long slowDelayMs) {
        this.delegate = delegate;
        this.slowDelayMs = slowDelayMs;
    }

    public Mode mode() {
        return mode.get();
    }

    public void setMode(Mode newMode) {
        mode.set(newMode);
    }

    @Override
    public ModelResult score(Map<String, Double> features) {
        switch (mode.get()) {
            case ERROR -> throw new IllegalStateException("Injected model failure");
            case SLOW -> {
                try {
                    Thread.sleep(slowDelayMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted", e);
                }
            }
            case NONE -> {
                // pass through
            }
        }
        return delegate.score(features);
    }

    @Override
    public String modelVersion() {
        return delegate.modelVersion();
    }
}
