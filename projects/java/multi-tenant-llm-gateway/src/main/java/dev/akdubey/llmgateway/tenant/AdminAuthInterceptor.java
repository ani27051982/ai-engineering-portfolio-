package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.api.error.UnauthorizedException;
import dev.akdubey.llmgateway.config.GatewayProperties;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/** Guards {@code /v1/admin/**} with a separate {@code X-Admin-Key}.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class AdminAuthInterceptor implements HandlerInterceptor {

    public static final String ADMIN_KEY_HEADER = "X-Admin-Key";
    public static final String ADMIN_ATTRIBUTE = "gateway.admin";

    private final byte[] adminKey;

    public AdminAuthInterceptor(GatewayProperties properties) {
        this.adminKey = properties.adminApiKey().getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String supplied = request.getHeader(ADMIN_KEY_HEADER);
        if (supplied == null || !MessageDigest.isEqual(adminKey, supplied.getBytes(StandardCharsets.UTF_8))) {
            throw new UnauthorizedException("Missing or invalid " + ADMIN_KEY_HEADER);
        }
        request.setAttribute(ADMIN_ATTRIBUTE, true);
        return true;
    }
}
