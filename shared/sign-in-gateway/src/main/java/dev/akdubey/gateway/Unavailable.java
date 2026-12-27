// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import io.lettuce.core.RedisException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.annotation.Order;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebExceptionHandler;
import reactor.core.publisher.Mono;

/**
 * Without Redis nobody can tell who a cookie belongs to, so the door stays shut. The cookie stays valid, and the
 * person goes on where they were once Redis is back.
 */
@Component
@Order(-2)
public class Unavailable implements WebExceptionHandler {
    private static final Logger LOG = LoggerFactory.getLogger(Unavailable.class);

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable error) {
        if (!(error instanceof DataAccessException || error instanceof RedisException)
                || exchange.getResponse().isCommitted()) {
            return Mono.error(error);
        }
        LOG.warn("Redis did not answer: {}", String.valueOf(error));
        return Problems.write(exchange, HttpStatus.SERVICE_UNAVAILABLE,
                "The service is not available for a moment. You stay signed in. Try again shortly.");
    }
}
