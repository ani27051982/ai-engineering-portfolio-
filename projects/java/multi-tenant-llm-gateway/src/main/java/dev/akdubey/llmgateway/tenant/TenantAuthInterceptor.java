package dev.akdubey.llmgateway.tenant;

import dev.akdubey.llmgateway.api.error.UnauthorizedException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/** Maps the {@code X-Api-Key} header to a tenant and stores it as a request attribute.
 *
 * @author Animesh Kumar Dubey
 */
@Component
public class TenantAuthInterceptor implements HandlerInterceptor {

    public static final String API_KEY_HEADER = "X-Api-Key";
    public static final String TENANT_ATTRIBUTE = "gateway.tenant";

    private final TenantRegistry tenantRegistry;

    public TenantAuthInterceptor(TenantRegistry tenantRegistry) {
        this.tenantRegistry = tenantRegistry;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        Tenant tenant = tenantRegistry.findByApiKey(request.getHeader(API_KEY_HEADER))
                .orElseThrow(() -> new UnauthorizedException("Missing or unknown " + API_KEY_HEADER));
        request.setAttribute(TENANT_ATTRIBUTE, tenant);
        return true;
    }
}
