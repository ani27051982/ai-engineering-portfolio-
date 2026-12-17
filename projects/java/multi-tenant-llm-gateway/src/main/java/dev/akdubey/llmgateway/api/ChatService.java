package dev.akdubey.llmgateway.api;

import dev.akdubey.llmgateway.api.dto.ChatMessage;
import dev.akdubey.llmgateway.api.dto.ChatRequest;
import dev.akdubey.llmgateway.api.dto.ChatResponse;
import dev.akdubey.llmgateway.api.dto.ChatResponse.RagSource;
import dev.akdubey.llmgateway.api.dto.ChatResponse.RouteAttempt;
import dev.akdubey.llmgateway.api.dto.ChatResponse.ToolCallResult;
import dev.akdubey.llmgateway.api.error.BadRequestException;
import dev.akdubey.llmgateway.audit.AuditContext;
import dev.akdubey.llmgateway.cache.CacheKey;
import dev.akdubey.llmgateway.cache.ResponseCache;
import dev.akdubey.llmgateway.config.GatewayProperties;
import dev.akdubey.llmgateway.provider.EchoProvider;
import dev.akdubey.llmgateway.provider.ProviderRequest;
import dev.akdubey.llmgateway.provider.TokenEstimator;
import dev.akdubey.llmgateway.rag.RagService;
import dev.akdubey.llmgateway.rag.ScoredChunk;
import dev.akdubey.llmgateway.routing.ModelRouter;
import dev.akdubey.llmgateway.routing.RoutedResponse;
import dev.akdubey.llmgateway.tenant.Tenant;
import dev.akdubey.llmgateway.tenant.TenantPolicyService;
import dev.akdubey.llmgateway.tenant.TokenBudget;
import dev.akdubey.llmgateway.tenant.UsageTracker;
import dev.akdubey.llmgateway.tools.Tool;
import dev.akdubey.llmgateway.tools.ToolCallParser;
import dev.akdubey.llmgateway.tools.ToolCallParser.ToolCall;
import dev.akdubey.llmgateway.tools.ToolRegistry;
import dev.akdubey.llmgateway.usage.Pricing;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.springframework.stereotype.Service;

/**
 * The request pipeline: policy, cache, RAG augmentation, budget check,
 * routed completion with an optional tool loop, then usage accounting.
 *
 * @author Animesh Kumar Dubey
 */
@Service
public class ChatService {

    private final TenantPolicyService policy;
    private final ResponseCache cache;
    private final RagService ragService;
    private final ModelRouter router;
    private final ToolRegistry toolRegistry;
    private final UsageTracker usageTracker;
    private final Pricing pricing;
    private final int maxToolRounds;

    public ChatService(TenantPolicyService policy, ResponseCache cache, RagService ragService, ModelRouter router,
                       ToolRegistry toolRegistry, UsageTracker usageTracker, Pricing pricing,
                       GatewayProperties properties) {
        this.policy = policy;
        this.cache = cache;
        this.ragService = ragService;
        this.router = router;
        this.toolRegistry = toolRegistry;
        this.usageTracker = usageTracker;
        this.pricing = pricing;
        this.maxToolRounds = properties.routing().maxToolRounds();
    }

    public ChatResponse chat(Tenant tenant, ChatRequest request, AuditContext audit) {
        audit.model(request.model());
        for (String tool : request.tools()) {
            if (toolRegistry.find(tool).isEmpty()) {
                throw new BadRequestException("unknown_tool", "Tool '" + tool + "' does not exist");
            }
        }
        policy.checkModel(tenant, request.model());
        policy.checkTools(tenant, request.tools());
        policy.checkRateLimit(tenant);

        CacheKey cacheKey = ResponseCache.key(tenant.id(), request);
        Optional<ChatResponse> cached = cache.get(cacheKey);
        if (cached.isPresent()) {
            ChatResponse hit = cached.get().asCacheHit(audit.requestId());
            audit.cacheHit(true);
            audit.provider(hit.provider());
            audit.providerModel(hit.providerModel());
            audit.usage(0, 0, BigDecimal.ZERO);
            usageTracker.recordRequest(tenant.id(), true, 0, 0);
            return hit;
        }

        List<ChatMessage> messages = new ArrayList<>(request.messages());
        List<RagSource> ragSources = request.useRag() ? augmentWithContext(tenant, messages) : List.of();

        TokenBudget.Reservation reservation = policy.reserveTokens(tenant, TokenEstimator.estimate(messages));
        try {
            return complete(tenant, request, audit, cacheKey, messages, ragSources, reservation);
        } catch (RuntimeException e) {
            policy.releaseTokens(reservation);
            throw e;
        }
    }

    private ChatResponse complete(Tenant tenant, ChatRequest request, AuditContext audit, CacheKey cacheKey,
                                  List<ChatMessage> messages, List<RagSource> ragSources,
                                  TokenBudget.Reservation reservation) {
        List<ToolCallResult> toolCalls = new ArrayList<>();
        List<RouteAttempt> attempts = new ArrayList<>();
        long promptTokens = 0;
        long completionTokens = 0;
        BigDecimal cost = BigDecimal.ZERO;
        RoutedResponse routed;
        int round = 0;
        while (true) {
            routed = router.route(request.model(), new ProviderRequest(request.model(), messages, request.tools()));
            attempts.addAll(routed.attempts());
            promptTokens += routed.response().promptTokens();
            completionTokens += routed.response().completionTokens();
            cost = cost.add(pricing.cost(routed.providerModel(), routed.response().promptTokens(),
                    routed.response().completionTokens()));
            audit.provider(routed.provider());
            audit.providerModel(routed.providerModel());

            Optional<ToolCall> call = request.tools().isEmpty()
                    ? Optional.empty()
                    : ToolCallParser.parse(routed.response().content());
            if (call.isEmpty() || round++ >= maxToolRounds) {
                break;
            }
            String result = runTool(tenant, request.tools(), call.get());
            toolCalls.add(new ToolCallResult(call.get().name(), call.get().arguments(), result));
            messages.add(ChatMessage.assistant(routed.response().content()));
            messages.add(ChatMessage.tool(call.get().name() + " returned: " + result));
        }

        usageTracker.recordRequest(tenant.id(), false, promptTokens, completionTokens, cost);
        policy.settleTokens(reservation, promptTokens + completionTokens);
        audit.tokenEstimate(promptTokens + completionTokens);
        audit.usage(promptTokens, completionTokens, cost);

        ChatResponse response = new ChatResponse(audit.requestId(), request.model(), routed.provider(),
                routed.providerModel(), routed.response().content(), false, toolCalls, ragSources, attempts,
                new ChatResponse.Usage(promptTokens, completionTokens, promptTokens + completionTokens));
        if (toolCalls.isEmpty()) {
            cache.put(cacheKey, response);
        }
        return response;
    }

    /** Retrieves only the caller's chunks and prepends them as a system message. */
    private List<RagSource> augmentWithContext(Tenant tenant, List<ChatMessage> messages) {
        String query = messages.stream()
                .filter(m -> "user".equals(m.role()))
                .reduce((first, second) -> second)
                .map(ChatMessage::content)
                .orElse("");
        List<ScoredChunk> hits = ragService.retrieve(tenant.id(), query);
        if (hits.isEmpty()) {
            return List.of();
        }
        StringBuilder context = new StringBuilder(EchoProvider.CONTEXT_MARKER)
                .append(" answer using only the numbered passages below when they are relevant.");
        List<RagSource> sources = new ArrayList<>();
        for (int i = 0; i < hits.size(); i++) {
            ScoredChunk hit = hits.get(i);
            context.append("\n[").append(i + 1).append("] ").append(hit.chunk().text());
            sources.add(new RagSource(hit.chunk().documentId(), hit.chunk().chunkIndex(),
                    Math.round(hit.score() * 1000) / 1000.0));
        }
        messages.add(0, ChatMessage.system(context.toString()));
        return sources;
    }

    private String runTool(Tenant tenant, List<String> offered, ToolCall call) {
        if (!offered.contains(call.name()) || !tenant.allowsTool(call.name())) {
            return "error: tool '" + call.name() + "' is not available for this request";
        }
        Tool tool = toolRegistry.find(call.name()).orElseThrow();
        try {
            return tool.execute(call.arguments());
        } catch (IllegalArgumentException e) {
            return "error: " + e.getMessage();
        }
    }
}
