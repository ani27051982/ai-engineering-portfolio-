package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.dto.ChatRequest;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import dev.akdubey.llmgateway.audit.AuditContext;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantAuthInterceptor;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

/**
 * HTTP controller for POST /v1/chat, the gateway's chat completion endpoint.
 *
 * @author Animesh Kumar Dubey
 */
@RestController
public class ChatController {

    private final ChatService chatService;

    public ChatController(ChatService chatService) {
        this.chatService = chatService;
    }

    @PostMapping("/v1/chat")
    public ChatResponse chat(@RequestAttribute(TenantAuthInterceptor.TENANT_ATTRIBUTE) Tenant tenant,
                             @Valid @RequestBody ChatRequest request,
                             HttpServletRequest servletRequest) {
        return chatService.chat(tenant, request, AuditContext.of(servletRequest));
    }
}
