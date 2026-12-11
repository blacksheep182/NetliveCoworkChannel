package com.netlivecowork.channel.l1.bridgeruntime;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.EventType;
import com.netlivecowork.channel.contract.adapter.AdapterCapabilities;
import com.netlivecowork.channel.contract.adapter.AdapterConfig;
import com.netlivecowork.channel.contract.adapter.AdapterDescriptor;
import com.netlivecowork.channel.contract.adapter.AdapterFactory;
import com.netlivecowork.channel.contract.adapter.AdapterInstance;
import com.netlivecowork.channel.contract.adapter.AdapterInstanceConfig;
import com.netlivecowork.channel.contract.adapter.LifecycleMode;
import com.netlivecowork.channel.contract.adapter.ValidationResult;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.AdapterHost;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * WeLink 助手（@wecode/bridge-runtime-sdk）L1 Adapter 工厂。
 *
 * <p>生命周期为 SDK_MANAGED：底层由 Node.js sidecar 托管 WebSocket 长连接与断线重连，
 * L1 通过 NDJSON IPC 桥接 Provider SPI、二维码授权（AuthPort）与主动推送（emitOutboundRun）。
 * 同时支持单聊（direct）与群聊（group）。
 */
public final class BridgeRuntimeAdapterFactory implements AdapterFactory {

    public static final String TYPE = "bridgeruntime";
    public static final String IMPLEMENTATION_VERSION = "1.0.0";

    public static final String SETTING_ENV = "env";
    public static final String SETTING_GATEWAY_URL = "gatewayUrl";
    public static final String SETTING_CHANNEL = "channel";
    public static final String SETTING_TOOL_VERSION = "toolVersion";
    public static final String SETTING_PLUGIN_VERSION = "pluginVersion";
    public static final String SETTING_MAC = "mac";
    public static final String SETTING_NODE_COMMAND = "nodeCommand";
    public static final String SETTING_SIDECAR_SCRIPT = "sidecarScript";
    public static final String SETTING_REQUEST_RUN_POLICY = "requestRunPolicy";
    public static final String SETTING_GROUP_CHAT_ENABLED = "groupChatEnabled";
    public static final String SETTING_GROUP_TEXT_SEGMENT_BYTES = "groupTextSegmentBytes";
    public static final String SETTING_GROUP_INCLUDE_CHAT_HISTORY = "groupIncludeChatHistory";
    static final int DEFAULT_GROUP_TEXT_SEGMENT_BYTES = 4096;
    public static final String SETTING_OWNER_SUBJECT = "ownerSubject";
    public static final String SETTING_ACTIVE_PUSH_BASE_URL = "activePushBaseUrl";

    public static final String SECRET_CREDENTIALS = "welink_credentials";
    public static final String SECRET_SOA_TOKEN = "welink_soa_token";

    @Override
    public AdapterDescriptor describe() {
        return new AdapterDescriptor(
            TYPE,
            "WeLink 助手 (BridgeRuntime)",
            IMPLEMENTATION_VERSION,
            List.of("1"),
            List.of(1),
            configurationSchema(),
            Json.obj(),
            capabilities(),
            Set.of(LifecycleMode.SDK_MANAGED)
        );
    }

    @Override
    public ValidationResult validateConfig(AdapterConfig config) {
        JsonNode settings = config.settings();
        if (settings != null && !settings.isNull() && !settings.isObject()) {
            return ValidationResult.failed("settings", "INVALID", "settings must be a JSON object");
        }
        List<ValidationResult.ValidationIssue> issues = new ArrayList<>();
        if (settings != null && settings.isObject()) {
            String env = settings.path(SETTING_ENV).asText("");
            if (!env.isBlank() && !Set.of("prod", "uat").contains(env)) {
                issues.add(new ValidationResult.ValidationIssue(
                    "settings." + SETTING_ENV, "INVALID", "env must be 'prod' or 'uat'"));
            }
            String runPolicy = settings.path(SETTING_REQUEST_RUN_POLICY).asText("");
            if (!runPolicy.isBlank() && !Set.of("reject", "forwardToProvider").contains(runPolicy)) {
                issues.add(new ValidationResult.ValidationIssue(
                    "settings." + SETTING_REQUEST_RUN_POLICY, "INVALID",
                    "requestRunPolicy must be 'reject' or 'forwardToProvider'"));
            }
            JsonNode segmentBytes = settings.get(SETTING_GROUP_TEXT_SEGMENT_BYTES);
            if (segmentBytes != null && (!segmentBytes.isIntegralNumber() || !segmentBytes.canConvertToInt()
                    || segmentBytes.intValue() < 4)) {
                issues.add(new ValidationResult.ValidationIssue("settings." + SETTING_GROUP_TEXT_SEGMENT_BYTES,
                    "INVALID", "groupTextSegmentBytes must be an integer of at least 4"));
            }
        }
        return issues.isEmpty() ? ValidationResult.ok() : ValidationResult.failed(issues);
    }

    @Override
    public AdapterInstance create(AdapterInstanceConfig config, AdapterHost host) {
        return new BridgeRuntimeAdapterInstance(config, host);
    }

    public static AdapterCapabilities capabilities() {
        return new AdapterCapabilities(
            LifecycleMode.SDK_MANAGED,
            true,
            true,
            true,
            false,
            AdapterCapabilities.Files.none(),
            new AdapterCapabilities.Delivery(
                Set.of(EventType.values()),
                Set.of(ContentPart.PartType.TEXT),
                true,
                AdapterCapabilities.Idempotency.LOCAL_ONLY,
                false,
                null,
                null,
                AdapterCapabilities.Handover.PROVIDER,
                AdapterCapabilities.CompletionNotice.TEXT
            ),
            AdapterCapabilities.HistoryAccess.SUMMARY
        );
    }

    private static JsonNode configurationSchema() {
        var schema = Json.obj();
        schema.put("$schema", "https://json-schema.org/draft/2020-12/schema");
        schema.put("type", "object");
        var properties = schema.putObject("properties");
        var env = properties.putObject(SETTING_ENV).put("type", "string").put("default", "prod");
        env.putArray("enum").add("prod").add("uat");
        properties.putObject(SETTING_CHANNEL).put("type", "string").put("default", "netlivecowork");
        properties.putObject(SETTING_TOOL_VERSION).put("type", "string").put("default", "1.0.0");
        properties.putObject(SETTING_PLUGIN_VERSION).put("type", "string");
        properties.putObject(SETTING_MAC).put("type", "string");
        properties.putObject(SETTING_GATEWAY_URL).put("type", "string");
        properties.putObject(SETTING_NODE_COMMAND).put("type", "string").put("default", "node");
        properties.putObject(SETTING_SIDECAR_SCRIPT).put("type", "string");
        var runPolicy = properties.putObject(SETTING_REQUEST_RUN_POLICY).put("type", "string").put("default", "reject");
        runPolicy.putArray("enum").add("reject").add("forwardToProvider");
        properties.putObject(SETTING_GROUP_CHAT_ENABLED).put("type", "boolean").put("default", false);
        properties.putObject(SETTING_GROUP_TEXT_SEGMENT_BYTES).put("type", "integer").put("minimum", 4)
            .put("default", DEFAULT_GROUP_TEXT_SEGMENT_BYTES);
        properties.putObject(SETTING_GROUP_INCLUDE_CHAT_HISTORY).put("type", "boolean").put("default", false);
        properties.putObject(SETTING_OWNER_SUBJECT).put("type", "string").put("deprecated", true)
            .put("description", "兼容旧配置；入站身份由已绑定的 WeLink 发送人账号确定。");
        properties.putObject(SETTING_ACTIVE_PUSH_BASE_URL).put("type", "string");
        return schema;
    }
}
