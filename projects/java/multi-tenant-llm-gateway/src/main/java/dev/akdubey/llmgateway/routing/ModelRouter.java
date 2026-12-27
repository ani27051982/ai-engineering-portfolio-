package dev.akdubey.llmgateway.routing;

import dev.akdubey.llmgateway.api.dto.ChatResponse.RouteAttempt;
import dev.akdubey.llmgateway.api.error.BadRequestException;
import dev.akdubey.llmgateway.config.GatewayProperties;
import dev.akdubey.llmgateway.config.GatewayProperties.RouteTarget;
import dev.akdubey.llmgateway.provider.LlmProvider;
import dev.akdubey.llmgateway.provider.ProviderException;
import dev.akdubey.llmgateway.provider.ProviderRequest;
import dev.akdubey.llmgateway.provider.ProviderResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.stereotype.Component;

/**
 * Resolves a logical model to an ordered list of provider targets and tries
 * them in turn. A target is skipped when its provider is unavailable, and the
 * router moves on after an exception or a timeout. Each attempt runs on a
 * virtual thread so a hung upstream cannot hold a servlet thread forever.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class ModelRouter implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(ModelRouter.class);

    private final Map<String, List<RouteTarget>> routes;
    private final Map<String, LlmProvider> providers;
    private final Duration timeout;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public ModelRouter(GatewayProperties properties, List<LlmProvider> providers) {
        this.routes = properties.routing().models();
        this.providers = providers.stream().collect(Collectors.toMap(LlmProvider::name, Function.identity()));
        this.timeout = properties.routing().providerTimeout();
    }

    public RoutedResponse route(String logicalModel, ProviderRequest request) {
        List<RouteTarget> targets = routes.get(logicalModel);
        if (targets == null) {
            throw new BadRequestException("unknown_model", "Model '" + logicalModel + "' is not configured");
        }
        List<RouteAttempt> attempts = new ArrayList<>();
        List<MeteredFailure> metered = new ArrayList<>();
        for (RouteTarget target : targets) {
            LlmProvider provider = providers.get(target.provider());
            if (provider == null || !provider.isAvailable()) {
                attempts.add(new RouteAttempt(target.provider(), "SKIPPED", 0, "not configured"));
                continue;
            }
            long start = System.nanoTime();
            Future<ProviderResponse> future = executor.submit(() -> provider.complete(request.withModel(target.model())));
            try {
                ProviderResponse response = future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                attempts.add(new RouteAttempt(target.provider(), "OK", elapsedMs(start), null));
                return new RoutedResponse(response, target.provider(), target.model(), attempts, metered);
            } catch (TimeoutException e) {
                future.cancel(true);
                attempts.add(new RouteAttempt(target.provider(), "TIMEOUT", elapsedMs(start),
                        "no response within " + timeout.toMillis() + " ms"));
                log.warn("Provider {} timed out for model {}", target.provider(), logicalModel);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                String error;
                if (cause instanceof ProviderException failure) {
                    error = failure.getMessage();
                    if (failure.promptTokens() + failure.completionTokens() > 0) {
                        metered.add(new MeteredFailure(target.provider(), target.model(), failure.promptTokens(),
                                failure.completionTokens()));
                    }
                } else {
                    // Not written for the tenant, who sees this text: name the kind of error only.
                    error = "unexpected " + cause.getClass().getSimpleName();
                    log.debug("Provider {} failed unexpectedly", target.provider(), cause);
                }
                attempts.add(new RouteAttempt(target.provider(), "FAILED", elapsedMs(start), error));
                log.warn("Provider {} failed for model {}: {}", target.provider(), logicalModel, error);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                future.cancel(true);
                throw new AllProvidersFailedException(logicalModel, attempts, metered);
            }
        }
        throw new AllProvidersFailedException(logicalModel, attempts, metered);
    }

    private static long elapsedMs(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    @Override
    public void destroy() {
        executor.shutdownNow();
    }
}
