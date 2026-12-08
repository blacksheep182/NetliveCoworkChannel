package com.netlivecowork.channel.l1.bridgeruntime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.json.Json;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * WeLink Agent 主动推送 REST 接口客户端（POST /api/gateway/cloud/agent-push）。
 *
 * <p>严格遵循《Agent主动推送接口文档》：
 * <ul>
 *   <li>支持个人助手 / 业务助手，单聊（direct）/ 群聊（group）</li>
 *   <li>支持 {@code text.done}、{@code question}、{@code permission.ask} 事件类型</li>
 *   <li>支持 {@code messageType}（TEXT_MSG / MARKDOWN_MSG / FILE_MSG / INTERACTIVE_MSG）、
 *       {@code atList} 与 {@code quoteMessageId}</li>
 *   <li>业务助手单聊强制校验携带 IDaaS 个人 Cookie</li>
 * </ul>
 */
public final class WelinkActivePushClient {

    public static final String PUSH_PATH = "/api/gateway/cloud/agent-push";

    public enum BusinessType {
        DIRECT("direct"),
        GROUP("group");

        private final String wire;

        BusinessType(String wire) {
            this.wire = wire;
        }

        public String wire() {
            return wire;
        }

        public static BusinessType parse(String value) {
            if ("group".equalsIgnoreCase(value)) return GROUP;
            if ("direct".equalsIgnoreCase(value)) return DIRECT;
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "businessType must be 'direct' or 'group'");
        }
    }

    public enum AssistantKind {
        PERSONAL,
        BUSINESS
    }

    public record PushRequest(
        AssistantKind assistantKind,
        BusinessType businessType,
        String businessId,
        String assistantAccount,
        String eventType,
        ObjectNode properties,
        String toolSessionId,
        String messageId,
        String traceId,
        String personalCookie
    ) {}

    public record PushResult(int code, String message, String toolSessionId) {}

    private final HttpClient http;
    private final URI endpoint;
    private final String soaToken;

    public WelinkActivePushClient(String baseUrl, String soaToken) {
        this(HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build(), baseUrl, soaToken);
    }

    public WelinkActivePushClient(HttpClient http, String baseUrl, String soaToken) {
        this.http = Objects.requireNonNull(http, "http");
        if (baseUrl == null || baseUrl.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "activePushBaseUrl is required");
        }
        String normalized = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        this.endpoint = URI.create(normalized.endsWith(PUSH_PATH) ? normalized : normalized + PUSH_PATH);
        if (soaToken == null || soaToken.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "X-Huawei-Auth SOA token is required");
        }
        this.soaToken = soaToken;
    }

    public static ObjectNode textProperties(String content, String messageType, List<String> atList,
                                            String quoteMessageId) {
        if (content == null || content.isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "content is required for text.done");
        }
        ObjectNode props = Json.obj()
            .put("content", content)
            .put("role", "assistant");
        ObjectNode bizExt = Json.obj()
            .put("messageType", (messageType == null || messageType.isBlank()) ? "TEXT_MSG" : messageType);
        if (atList != null && !atList.isEmpty()) {
            ArrayNode arr = bizExt.putArray("atList");
            atList.forEach(arr::add);
        }
        if (quoteMessageId != null && !quoteMessageId.isBlank()) {
            bizExt.put("quoteMessageId", quoteMessageId);
        }
        props.putObject("extParameters").set("businessExtParam", bizExt);
        return props;
    }

    public PushResult push(PushRequest req) {
        validate(req);
        ObjectNode body = Json.obj()
            .put("type", "tool_event")
            .put("businessPushType", "active_push")
            .put("businessSessionDomain", "im")
            .put("businessType", req.businessType().wire())
            .put("businessId", req.businessId())
            .put("assistantAccount", req.assistantAccount());
        if (req.toolSessionId() != null) body.put("toolSessionId", req.toolSessionId());
        else body.putNull("toolSessionId");
        if (req.messageId() != null) body.put("messageId", req.messageId());
        else body.putNull("messageId");
        if (req.traceId() != null) body.put("traceId", req.traceId());
        else body.putNull("traceId");

        ObjectNode event = body.putObject("event")
            .put("type", req.eventType())
            .put("protocol", "cloud");
        event.set("properties", req.properties());

        HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint)
            .timeout(Duration.ofSeconds(15))
            .header("Content-Type", "application/json")
            .header("X-Huawei-Auth", soaToken)
            .POST(HttpRequest.BodyPublishers.ofString(Json.write(body)));
        if (req.personalCookie() != null && !req.personalCookie().isBlank()) {
            builder.header("Cookie", req.personalCookie());
        }

        HttpResponse<String> response;
        try {
            response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "WeLink active push interrupted");
        } catch (IOException e) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,
                "WeLink active push network error: " + e.getMessage());
        }

        JsonNode parsed = safeRead(response.body());
        int status = response.statusCode();
        int code = parsed.path("code").asInt(status);
        String msg = parsed.path("message").asText("");
        if (status >= 200 && status < 300 && (code == 200 || code == 0)) {
            JsonNode data = parsed.path("data");
            String tsId = data.isObject() ? data.path("toolSessionId").asText(null)
                : (data.isTextual() ? data.asText() : null);
            return new PushResult(200, msg.isBlank() ? "success" : msg, tsId);
        }
        throw mapError(status, code, msg);
    }

    private static void validate(PushRequest req) {
        if (req == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "push request is required");
        }
        if (req.businessType() == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "businessType is required");
        }
        if (req.businessId() == null || req.businessId().isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "businessId is required");
        }
        if (req.assistantAccount() == null || req.assistantAccount().isBlank()) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "assistantAccount is required");
        }
        if (req.eventType() == null || req.eventType().isBlank() || req.properties() == null) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "event type and properties are required");
        }
        if (req.assistantKind() == AssistantKind.BUSINESS
                && req.businessType() == BusinessType.DIRECT
                && (req.personalCookie() == null || req.personalCookie().isBlank())) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                "IDaaS personal Cookie header is required for business assistant direct chat");
        }
    }

    private static JsonNode safeRead(String body) {
        if (body == null || body.isBlank()) return Json.obj();
        try {
            return Json.read(body);
        } catch (RuntimeException e) {
            return Json.obj().put("message", body);
        }
    }

    private static ChannelContractException mapError(int httpStatus, int code, String message) {
        String detail = (message == null || message.isBlank()) ? "WeLink active push failed (" + httpStatus + ")" : message;
        ChannelErrorCode errorCode = switch (httpStatus) {
            case 400 -> ChannelErrorCode.INVALID_ARGUMENT;
            case 401 -> ChannelErrorCode.AUTH_REQUIRED;
            case 403 -> ChannelErrorCode.PERMISSION_DENIED;
            case 429 -> ChannelErrorCode.UNAVAILABLE;
            default -> code == 403 ? ChannelErrorCode.PERMISSION_DENIED : ChannelErrorCode.UNAVAILABLE;
        };
        return new ChannelContractException(errorCode, detail);
    }
}
