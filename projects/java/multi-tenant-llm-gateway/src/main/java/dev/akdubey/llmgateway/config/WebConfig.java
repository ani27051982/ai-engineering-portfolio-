package dev.akdubey.llmgateway.config;

import dev.akdubey.llmgateway.audit.AuditInterceptor;
import dev.akdubey.llmgateway.tenant.AdminAuthInterceptor;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/**
 * Interceptor order matters: the audit interceptor runs first so that requests
 * rejected by authentication (401) are still recorded.
 *
 * @author Animesh Kumar Dubey
 */
@Configuration
public class WebConfig implements WebMvcConfigurer {

    private final AuditInterceptor auditInterceptor;
    private final TenantAuthInterceptor tenantAuthInterceptor;
    private final AdminAuthInterceptor adminAuthInterceptor;

    public WebConfig(AuditInterceptor auditInterceptor,
                     TenantAuthInterceptor tenantAuthInterceptor,
                     AdminAuthInterceptor adminAuthInterceptor) {
        this.auditInterceptor = auditInterceptor;
        this.tenantAuthInterceptor = tenantAuthInterceptor;
        this.adminAuthInterceptor = adminAuthInterceptor;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(auditInterceptor)
                .addPathPatterns("/v1/**")
                .excludePathPatterns("/v1/admin/**")
                .order(0);
        registry.addInterceptor(tenantAuthInterceptor)
                .addPathPatterns("/v1/**")
                .excludePathPatterns("/v1/admin/**")
                .order(1);
        registry.addInterceptor(adminAuthInterceptor)
                .addPathPatterns("/v1/admin/**")
                .order(1);
    }
}
