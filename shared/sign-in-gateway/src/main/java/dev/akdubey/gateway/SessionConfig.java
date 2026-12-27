// Author: Animesh Kumar Dubey
package dev.akdubey.gateway;

import java.time.Duration;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.serializer.JdkSerializationRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.session.CookieWebSessionIdResolver;
import org.springframework.web.server.session.WebSessionIdResolver;

/** Sessions live in Redis, sealed, so every gateway replica knows them. The browser holds a signed number. */
@Configuration
public class SessionConfig {
    /** Browsers accept a __Host- cookie only over https, for the whole host, and never from another subdomain. */
    static String cookieName(Settings settings) {
        return settings.secure() ? "__Host-session" : "session";
    }

    /**
     * Lax and not Strict: when another site is part of the sign-in, the way back starts on that site, and a Strict
     * cookie would stay behind. Every change needs the anti-forgery header as well.
     */
    @Bean
    WebSessionIdResolver webSessionIdResolver(Settings settings, Sealer sealer) {
        var resolver = new CookieWebSessionIdResolver() {
            @Override
            public List<String> resolveSessionIds(ServerWebExchange exchange) {
                return super.resolveSessionIds(exchange).stream().flatMap(id -> sealer.verified(id).stream()).toList();
            }

            @Override
            public void setSessionId(ServerWebExchange exchange, String id) {
                super.setSessionId(exchange, sealer.sign(id));
            }
        };
        resolver.setCookieName(cookieName(settings));
        // Without an age the browser forgets the cookie when it closes.
        resolver.setCookieMaxAge(Duration.ofSeconds(-1));
        resolver.addCookieInitializer(cookie -> cookie.path("/").httpOnly(true).secure(settings.secure())
                .sameSite("Lax"));
        return resolver;
    }

    @Bean
    RedisSerializer<Object> springSessionDefaultRedisSerializer(Sealer sealer) {
        var java = new JdkSerializationRedisSerializer(SessionConfig.class.getClassLoader());
        return new RedisSerializer<>() {
            @Override
            public byte[] serialize(Object value) {
                return sealer.seal(java.serialize(value), "session");
            }

            /** A value that does not open counts as missing, so the person signs in again. */
            @Override
            public Object deserialize(byte[] bytes) {
                return bytes == null ? null : sealer.open(bytes, "session").map(java::deserialize).orElse(null);
            }
        };
    }
}
