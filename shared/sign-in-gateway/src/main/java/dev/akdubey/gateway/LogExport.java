// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/** Connects the log appender to the OpenTelemetry exporter once the application has built it. */
@Component
@ConditionalOnProperty(name = "management.logging.export.otlp.enabled", havingValue = "true")
public class LogExport implements SmartLifecycle {
    private final OpenTelemetry telemetry;
    private volatile boolean running;

    public LogExport(OpenTelemetry telemetry) {
        this.telemetry = telemetry;
    }

    @Override
    public void start() {
        OpenTelemetryAppender.install(telemetry);
        running = true;
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
