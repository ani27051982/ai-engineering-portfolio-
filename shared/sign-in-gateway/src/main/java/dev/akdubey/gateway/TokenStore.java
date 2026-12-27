// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Keeps the tokens in Redis, sealed and apart from the session. Requests that arrive together have each read the
 * session already, but must all see a renewed token at once.
 */
@Component
public class TokenStore {
    /** Removes the lock only while it is still ours. */
    private static final RedisScript<Long> UNLOCK = RedisScript.of(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);
    private final ReactiveStringRedisTemplate redis;
    private final Sealer sealer;
    private final String prefix;
    private final Duration keep;

    public TokenStore(ReactiveStringRedisTemplate redis, Sealer sealer,
            @Value("${spring.session.data.redis.namespace}") String namespace,
            @Value("${spring.session.timeout}") Duration keep) {
        this.redis = redis;
        this.sealer = sealer;
        this.prefix = namespace + ":tokens:";
        this.keep = keep;
    }

    /** Reading keeps them for another idle time, like the session itself. */
    Mono<Tokens> load(String handle) {
        return redis.opsForValue().getAndExpire(prefix + handle, keep)
                .flatMap(sealed -> Mono.justOrEmpty(sealer.open(Base64.getDecoder().decode(sealed), handle)))
                .map(plain -> Tokens.parse(new String(plain, StandardCharsets.UTF_8)));
    }

    Mono<Void> save(String handle, Tokens tokens) {
        byte[] sealed = sealer.seal(tokens.text().getBytes(StandardCharsets.UTF_8), handle);
        return redis.opsForValue().set(prefix + handle, Base64.getEncoder().encodeToString(sealed), keep).then();
    }

    Mono<Void> delete(String handle) {
        return redis.delete(prefix + handle).then();
    }

    /** One renewal at a time over all replicas. Gives the owner's mark, or nothing when another one has the lock. */
    Mono<String> lock(String handle, Duration longest) {
        String owner = UUID.randomUUID().toString();
        return redis.opsForValue().setIfAbsent(lockOf(handle), owner, longest).filter(taken -> taken)
                .map(taken -> owner);
    }

    Mono<Void> unlock(String handle, String owner) {
        return redis.execute(UNLOCK, List.of(lockOf(handle)), List.of(owner)).then();
    }

    private String lockOf(String handle) {
        return prefix + handle + ":lock";
    }
}
