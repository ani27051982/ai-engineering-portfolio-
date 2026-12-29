package dev.akdubey.llmobs.store;

import java.util.Objects;

/**
 * Which spans (or verdicts of spans) a window reads. Null fields match everything, with one exception: spans of
 * offline runs sent to a collector ({@code app.name = offline-eval}) carry the live route names but are not live
 * traffic, so they are left out unless the selector names that app.
 *
 * @author Animesh Kumar Dubey
 */
public record SpanSelector(String app, String route, String model) {

    /** The app of every span of an offline run (docs/contract.md, Offline run spans). */
    public static final String OFFLINE_APP = "offline-eval";

    /** All live traffic. */
    public static final SpanSelector LIVE = new SpanSelector(null, null, null);

    public boolean matches(String spanApp, String spanRoute, String spanModel) {
        return (app == null ? !OFFLINE_APP.equals(spanApp) : app.equals(spanApp))
                && (route == null || route.equals(spanRoute))
                && (model == null || Objects.equals(model, spanModel));
    }
}
