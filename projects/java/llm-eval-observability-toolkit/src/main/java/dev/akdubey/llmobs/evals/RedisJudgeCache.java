package dev.akdubey.llmobs.evals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.akdubey.llmobs.config.RedisPause;
import java.time.Duration;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Judge verdicts in Redis under {@code <prefix>judge:<sha256>} with a TTL. Redis errors are cache misses: the
 * judge is called again rather than failing the evaluation.
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisJudgeCache implements JudgeCache {

    private static final Logger log = LoggerFactory.getLogger(RedisJudgeCache.class);

    private final StringRedisTemplate redis;
    private final String prefix;
    private final Duration ttl;
    private final RedisPause pause;
    private final ObjectMapper json = new ObjectMapper();

    public RedisJudgeCache(StringRedisTemplate redis, String prefix, Duration ttl, RedisPause pause) {
        this.redis = redis;
        this.pause = pause;
        this.prefix = prefix;
        this.ttl = ttl;
    }

    @Override
    public Optional<Judge.JudgeVerdict> get(String key) {
        if (pause.active()) {
            return Optional.empty();
        }
        try {
            String v = redis.opsForValue().get(prefix + "judge:" + key);
            if (v == null) {
                return Optional.empty();
            }
            JsonNode n = json.readTree(v);
            return Optional.of(new Judge.JudgeVerdict(n.path("score").isNull() ? null : n.path("score").asInt(),
                    n.path("reason").asText(), n.path("error").asBoolean()));
        } catch (Exception e) {
            pause.failed();
            log.warn("judge cache read failed error={}", e.toString());
            return Optional.empty();
        }
    }

    @Override
    public void put(String key, Judge.JudgeVerdict verdict) {
        if (pause.active()) {
            return;
        }
        try {
            redis.opsForValue().set(prefix + "judge:" + key, json.writeValueAsString(verdict), ttl);
        } catch (Exception e) {
            pause.failed();
            log.warn("judge cache write failed error={}", e.toString());
        }
    }
}
