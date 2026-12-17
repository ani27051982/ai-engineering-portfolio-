package dev.akdubey.llmgateway.provider;

import java.time.Duration;

/**
 * Provider that always fails, either immediately or by hanging past the router
 * timeout. Used to demonstrate and test ordered fallback.
 *
 * @author Animesh Kumar Dubey
 */
public class FailingProvider implements LlmProvider {

    public enum Mode { ERROR, SLOW }

    private final String name;
    private final Mode mode;
    private final Duration delay;

    public FailingProvider(String name, Mode mode, Duration delay) {
        this.name = name;
        this.mode = mode;
        this.delay = delay;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public ProviderResponse complete(ProviderRequest request) {
        if (mode == Mode.SLOW) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ProviderException(name + " interrupted");
            }
            return new ProviderResponse("[" + name + "] too late", 0, 0);
        }
        throw new ProviderException(name + " simulated upstream failure (HTTP 503)");
    }
}
