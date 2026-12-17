package dev.akdubey.regrag.cache;

import dev.akdubey.regrag.pipeline.EmbeddingCache;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Base64;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Query embeddings in Redis, so replicas share them and a real embedding endpoint is called once per distinct
 * question. Vectors are stored as base64 of little-endian float32. Errors are misses.
 *
 * @author Animesh Kumar Dubey
 */
public final class RedisEmbeddingCache implements EmbeddingCache {

    private final StringRedisTemplate redis;
    private final String prefix;
    private final Duration ttl;

    public RedisEmbeddingCache(StringRedisTemplate redis, String prefix, Duration ttl) {
        this.redis = redis;
        this.prefix = prefix + "emb:";
        this.ttl = ttl;
    }

    @Override
    public float[] get(String key) {
        try {
            String v = redis.opsForValue().get(prefix + key);
            if (v == null) {
                return null;
            }
            ByteBuffer buf = ByteBuffer.wrap(Base64.getDecoder().decode(v)).order(java.nio.ByteOrder.LITTLE_ENDIAN);
            float[] out = new float[buf.remaining() / 4];
            for (int i = 0; i < out.length; i++) {
                out[i] = buf.getFloat();
            }
            return out;
        } catch (RuntimeException e) {
            return null;
        }
    }

    @Override
    public void put(String key, float[] vector) {
        ByteBuffer buf = ByteBuffer.allocate(vector.length * 4).order(java.nio.ByteOrder.LITTLE_ENDIAN);
        for (float f : vector) {
            buf.putFloat(f);
        }
        try {
            redis.opsForValue().set(prefix + key, Base64.getEncoder().encodeToString(buf.array()), ttl);
        } catch (RuntimeException e) {
            // a cache that cannot be written is still correct
        }
    }
}
