package com.netlivecowork.channel.l3;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.AgentEvent;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.SessionCreation;
import com.netlivecowork.channel.contract.TrustedCall;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.json.PacketJson;
import com.netlivecowork.channel.infra.Db;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single-user local L3-lite client coexisting with legacy L3 v1 path.
 * Supports per-Host (service_ref) mutually exclusive protocol routing (L3_V1 vs L3_LITE_V2),
 * per-operation capability gating (resume stays gated on v1 until native receipts exist),
 * bound-context native receipt lookup, and bounded paginated event pull with gap calibration.
 */
public final class L3LiteClient {
    public static final String MODE_V1 = "L3_V1";
    public static final String MODE_V1_ROLLED_BACK = "L3_V1_ROLLED_BACK";
    public static final String MODE_LITE_V2 = "L3_LITE_V2";
    static final String LITE_FEATURE = "l3-lite-v2";
    private static final Logger log = LoggerFactory.getLogger(L3LiteClient.class);
    private final Set<String> loggedMissingWebSources = ConcurrentHashMap.newKeySet();

    public record AllowedWorkspace(
        String workspaceId,
        String path,
        String label
    ) {}

    public record SessionSummaryDetail(
        String backendId,
        String tenantId,
        String workspaceId,
        String sessionId,
        long resourceEpoch,
        String ownerIssuer,
        String ownerSubject,
        String title,
        String status,
        long revision,
        String workspaceLabel,
        String sessionWorkspaceId
    ) {
        public SessionSummaryDetail(
            String backendId, String tenantId, String workspaceId, String sessionId, long resourceEpoch,
            String ownerIssuer, String ownerSubject, String title, String status, long revision, String workspaceLabel
        ) {
            this(backendId, tenantId, workspaceId, sessionId, resourceEpoch, ownerIssuer, ownerSubject,
                title, status, revision, workspaceLabel, null);
        }
    }

    public record AllowedResources(
        String backendId,
        long resourceEpoch,
        List<String> sessions,
        List<AllowedWorkspace> workspaces,
        List<SessionSummaryDetail> sessionDetails
    ) {
        public AllowedResources(String backendId, long resourceEpoch, List<String> sessions, List<AllowedWorkspace> workspaces) {
            this(backendId, resourceEpoch, sessions, workspaces, null);
        }
    }

    public record Capabilities(
        String backendId,
        String deploymentMode,
        boolean sessionRead,
        boolean sessionCreate,
        boolean messageSubmit,
        boolean interactionResponse,
        boolean sessionResume,
        boolean eventsPaginated,
        boolean receiptsLookup,
        boolean webSources
    ) {
        public Capabilities(
            String backendId, String deploymentMode, boolean sessionRead, boolean sessionCreate,
            boolean messageSubmit, boolean interactionResponse, boolean sessionResume,
            boolean eventsPaginated, boolean receiptsLookup
        ) {
            this(backendId, deploymentMode, sessionRead, sessionCreate, messageSubmit,
                interactionResponse, sessionResume, eventsPaginated, receiptsLookup, false);
        }

        public boolean isCloudMultiUser() {
            return "cloud-multi-user".equals(deploymentMode);
        }
    }

    public record SessionDetail(
        String backendId,
        String tenantId,
        String workspaceId,
        String sessionId,
        long resourceEpoch,
        String ownerIssuer,
        String ownerSubject,
        long revision,
        String status,
        JsonNode raw
    ) {}

    public record ReceiptLookup(
        String requestKey,
        String status,
        String sessionId,
        JsonNode raw
    ) {
        public boolean isAccepted() { return "accepted".equals(status); }
        public boolean isRejected() { return "rejected".equals(status); }
        public boolean isUnknown() { return "unknown".equals(status); }
    }

    public record EventPullResult(
        boolean cursorExpired,
        int ingestedCount,
        String nextCursor,
        boolean hasMore
    ) {}

    private final Db db;
    private final BackendTransport transport;
    private final BackendIdentityResolver identities;
    private final EventIngestService ingest;
    private final SessionCursorStore cursors;

    L3LiteClient(Db db, BackendTransport transport, BackendIdentityResolver identities, EventIngestService ingest) {
        this.db = db;
        this.transport = transport;
        this.identities = identities;
        this.ingest = ingest;
        this.cursors = ingest.cursors();
    }

    // The Channel instance owns these live sends. Durable creation rows remain available for receipt lookup.
    private final Map<String, Integer> activeCreations = new java.util.concurrent.ConcurrentHashMap<>();

    int activeCreations(String serviceRef) { return activeCreations.getOrDefault(serviceRef, 0); }

    interface CreationGuard extends AutoCloseable { @Override void close(); }

    CreationGuard reserveCreation(String serviceRef, boolean expectedLite) {
        activeCreations.merge(serviceRef, 1, Integer::sum);
        CreationGuard release = () -> activeCreations.compute(serviceRef, (k,n) -> n == 1 ? null : n - 1);
        try {
            // Serialize the mode read with a committing cutover, without holding a transaction over HTTP.
            if (db.tx(c -> isLiteEnabled(serviceRef)) != expectedLite)
                throw new SessionCreation.NotStarted(ChannelErrorCode.UNAVAILABLE,
                    "Host protocol changed during creation preflight; retry the creation");
            return release;
        } catch (RuntimeException | Error e) {
            release.close();
            throw e;
        }
    }

    String storedProtocolMode(String serviceRef) {
        return db.queryOne("SELECT protocol_mode FROM backend_services WHERE service_ref=?",
            rs -> rs.getString(1), serviceRef);
    }
    public String protocolMode(String serviceRef) {
        return MODE_LITE_V2.equals(storedProtocolMode(serviceRef)) ? MODE_LITE_V2 : MODE_V1;
    }

    public boolean isLiteEnabled(String serviceRef) {
        return MODE_LITE_V2.equals(protocolMode(serviceRef));
    }

    public boolean isRolledBackToV1(String serviceRef) {
        return MODE_V1_ROLLED_BACK.equals(storedProtocolMode(serviceRef));
    }

    /** Switch a single Host (service_ref) between L3_V1 and L3_LITE_V2 atomically (enables instant rollback). */
    public void setProtocolMode(String serviceRef, String mode) {
        if (!MODE_V1.equals(mode) && !MODE_V1_ROLLED_BACK.equals(mode) && !MODE_LITE_V2.equals(mode)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Unsupported protocol mode: " + mode);
        }
        int updated = db.tx(c -> {
            if (activeCreations(serviceRef) > 0 && (MODE_LITE_V2.equals(mode) != isLiteEnabled(serviceRef)))
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Wait for active session creation before switching Host protocol");
            return db.update("UPDATE backend_services SET protocol_mode=?, updated_at=? WHERE service_ref=?",
                mode, Instant.now().toString(), serviceRef);
        });
        if (updated == 0)
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Unknown backend service: " + serviceRef);
    }

    public static boolean isLiteCapabilities(JsonNode body) {
        return body != null
            && "2".equals(body.path("protocol_version").asText())
            && "personal-text-lite-v2".equals(body.path("profile").asText());
    }

    public Capabilities capabilities(BackendService service) throws IOException, InterruptedException {
        Map<String, String> headers = new HashMap<>();
        headers.put("X-Channel-Features", LITE_FEATURE);
        String path = BackendProtocol.PREFIX + "/capabilities";
        if (isCloudLite(service)) {
            var delegation = identities.capabilitiesDelegation(service.serviceRef(), path);
            if (delegation != null && delegation.protectedProof() != null && !delegation.protectedProof().isBlank()) {
                headers.put("X-Channel-Delegation", delegation.protectedProof());
            }
        }
        var reply = transport.exchange(service, "GET", path, null, headers);
        Capabilities caps = parseCapabilities(requireOk(reply, "L3-lite capabilities request failed"));
        noteWebSourcesCapability(service.serviceRef(), caps.webSources());
        return caps;
    }

    public Capabilities parseCapabilities(JsonNode body) {
        String mode = Json.text(body, "deployment_mode");
        if (!"personal-text-lite-v2".equals(Json.text(body, "profile"))
                || (!"local-single-user".equals(mode) && !"cloud-multi-user".equals(mode))) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Backend does not support L3-lite");
        }
        JsonNode ops = Json.obj(body, "operations");
        return new Capabilities(
            Json.text(body, "backend_id"),
            mode,
            ops.path("session_read").asBoolean(false),
            ops.path("session_create").asBoolean(false),
            ops.path("message_submit").asBoolean(false),
            ops.path("interaction_response").asBoolean(false),
            ops.path("session_resume").asBoolean(false),
            ops.path("events_paginated").asBoolean(false),
            ops.path("receipts_lookup").asBoolean(false),
            ops.path("web_sources").asBoolean(false)
        );
    }

    void noteWebSourcesCapability(String serviceRef, boolean supported) {
        if (serviceRef == null || serviceRef.isBlank()) return;
        if (supported) {
            loggedMissingWebSources.remove(serviceRef);
        } else if (loggedMissingWebSources.add(serviceRef)) {
            log.info("Host serviceRef={} does not advertise operations.web_sources; web source links will be omitted", serviceRef);
        }
    }

    private static int sourcesCount(AgentEvent event) {
        return switch (event.payload()) {
            case com.netlivecowork.channel.contract.AgentEventPayload.MessageReady r -> r.sources().size();
            case com.netlivecowork.channel.contract.AgentEventPayload.TaskCompleted c ->
                c.completion() == null ? 0 : c.completion().sources().size();
            case com.netlivecowork.channel.contract.AgentEventPayload.TaskWaiting w ->
                w.completion() == null ? 0 : w.completion().sources().size();
            default -> 0;
        };
    }

    boolean isCloudLite(BackendService service) {
        if (service == null) return false;
        var reg = identities.registration(service.serviceRef());
        return reg != null && "w3-cloud-lite".equals(reg.adapterId());
    }

    Map<String, String> liteHeaders(BackendService service, TrustedCall call, String action, String method,
                                    String pathWithoutQuery, long resourceEpoch, String sessionId, JsonNode body) {
        Map<String, String> headers = new HashMap<>();
        headers.put("X-Channel-Features", LITE_FEATURE);
        if (resourceEpoch > 0) {
            headers.put("X-Expected-Resource-Epoch", Long.toString(resourceEpoch));
        }
        if (body != null) {
            headers.put("Content-Type", "application/json");
        }
        if (isCloudLite(service)) {
            String liveJwt = call == null ? null : call.userJwt();
            if (isLiveUserJwtUsable(liveJwt)) {
                headers.put("Authorization", "Bearer " + liveJwt.trim());
                return headers;
            }
            var reg = identities.registration(service.serviceRef());
            if (reg == null || call == null || call.principalRef() == null || call.principalRef().isBlank()) {
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Cloud user delegation is required");
            }
            long bindEpoch = resourceEpoch > 0 ? resourceEpoch : 1L;
            var binding = new BackendCallBinding(
                reg.backendId(), reg.clientId(), reg.tenantId(), reg.workspaceId(),
                sessionId, bindEpoch, action, method, pathWithoutQuery,
                ProtocolJson.digest(body == null ? Json.obj() : body), null
            );
            var delegation = identities.obtain(call, binding);
            if (delegation == null || delegation.protectedProof() == null || delegation.protectedProof().isBlank()) {
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Cloud user delegation is unavailable");
            }
            headers.put("X-Channel-Delegation", delegation.protectedProof());
        }
        return headers;
    }

    private boolean isLiveUserJwtUsable(String rawJwt) {
        if (rawJwt == null || rawJwt.isBlank()) return false;
        String trimmed = rawJwt.trim();
        String[] parts = trimmed.split("\\.", -1);
        if (parts.length != 3) return true;
        try {
            byte[] decoded = java.util.Base64.getUrlDecoder().decode(parts[1]);
            JsonNode claims = Json.read(new String(decoded, StandardCharsets.UTF_8));
            if (claims != null && claims.isObject() && claims.has("exp") && claims.get("exp").isNumber()) {
                long exp = claims.get("exp").asLong();
                return exp > Instant.now().getEpochSecond() + 5L;
            }
            return true;
        } catch (RuntimeException ignored) {
            return false;
        }
    }

    private TrustedCall ownerCallForTarget(BackendService service, TargetRegistration target, TrustedCall explicit) {
        if (explicit != null && explicit.principalRef() != null && !explicit.principalRef().isBlank()
                && !"system:l2-registry".equals(explicit.principalRef())) {
            return explicit;
        }
        if (target == null || target.ownerPrincipalRef() == null || target.ownerPrincipalRef().isBlank()) return explicit;
        return new TrustedCall(service.tenantRef(), service.workspaceRef(), "l3-lite", target.ownerPrincipalRef(),
            null, 0, Instant.now().plusSeconds(45));
    }

    /** Lists Host-allowed sessions and workspaces exposed by L3-lite GET /sessions. */
    public AllowedResources listAllowed(BackendService service) throws IOException, InterruptedException {
        return listAllowed(service, false, null);
    }

    public AllowedResources listAllowed(BackendService service, boolean includeDetails) throws IOException, InterruptedException {
        return listAllowed(service, includeDetails, null);
    }

    public AllowedResources listAllowed(BackendService service, boolean includeDetails, TrustedCall call) throws IOException, InterruptedException {
        String basePath = BackendProtocol.PREFIX + "/sessions";
        String path = basePath + (includeDetails ? "?include_details=true" : "");
        var reply = transport.exchange(service, "GET", path, null,
            liteHeaders(service, call, "session.catalog", "GET", basePath, 0L, null, null));
        if (reply.status() == 401 || reply.status() == 403) {
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Host rejected L3-lite session list");
        }
        JsonNode body = requireOk(reply, "L3-lite session list failed");
        String backendId = Json.text(body, "backend_id");
        long epoch = Json.reqLong(body, "resource_epoch");
        if (epoch < 1) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid L3-lite resource_epoch");
        }
        JsonNode sessionsNode = body.path("sessions");
        JsonNode workspacesNode = body.path("workspaces");
        if (!sessionsNode.isArray() || sessionsNode.size() > 500
                || !workspacesNode.isArray() || workspacesNode.size() > 200) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid L3-lite allowed resources payload");
        }
        List<String> sessions = new ArrayList<>(sessionsNode.size());
        for (JsonNode s : sessionsNode) {
            if (!s.isTextual() || s.asText().isBlank()) {
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid L3-lite session id");
            }
            sessions.add(s.asText());
        }
        List<AllowedWorkspace> workspaces = new ArrayList<>(workspacesNode.size());
        for (JsonNode w : workspacesNode) {
            if (!w.isObject()) {
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid L3-lite workspace entry");
            }
            workspaces.add(new AllowedWorkspace(
                Json.text(w, "workspace_id"),
                w.path("path").asText(""),
                Json.text(w, "label")
            ));
        }
        List<SessionSummaryDetail> details = null;
        if (body.has("session_details") && body.path("session_details").isArray()) {
            JsonNode detailsNode = body.path("session_details");
            details = new ArrayList<>(detailsNode.size());
            for (JsonNode d : detailsNode) {
                if (!d.isObject()) continue;
                JsonNode owner = Json.obj(d, "owner");
                details.add(new SessionSummaryDetail(
                    Json.text(d, "backend_id"),
                    Json.text(d, "tenant_id"),
                    Json.text(d, "workspace_id"),
                    Json.text(d, "session_id"),
                    Json.reqLong(d, "resource_epoch"),
                    Json.text(owner, "subject_issuer"),
                    Json.text(owner, "subject"),
                    d.path("title").asText(Json.text(d, "session_id")),
                    d.path("status").asText("idle"),
                    Math.max(1L, d.path("revision").asLong(1L)),
                    d.path("workspace_label").asText("未指定工作空间"),
                    Json.optText(d, "session_workspace_id")
                ));
            }
            details = List.copyOf(details);
        }
        return new AllowedResources(backendId, epoch, List.copyOf(sessions), List.copyOf(workspaces), details);
    }

    /** Replaces /facts ownership/identity/epoch check with L3-lite session detail contract. */
    public SessionDetail sessionDetail(BackendService service, TargetRegistration target)
            throws IOException, InterruptedException {
        return sessionDetail(service, target, null);
    }

    public SessionDetail sessionDetail(BackendService service, TargetRegistration target, TrustedCall call)
            throws IOException, InterruptedException {
        var reg = identities.registration(service.serviceRef());
        if (reg == null) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Backend identity registration is unavailable");
        }
        String path = BackendProtocol.PREFIX + "/sessions/" + encode(target.sessionId());
        var reply = transport.exchange(service, "GET", path, null,
            liteHeaders(service, ownerCallForTarget(service, target, call), "session.read", "GET", path,
                target.resourceEpoch(), target.sessionId(), null));
        if (reply.status() == 403) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Host allowlist denied session read");
        }
        if (reply.status() == 409) {
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT, "Resource epoch mismatch");
        }
        JsonNode body = requireOk(reply, "L3-lite session detail failed");
        String backendId = Json.text(body, "backend_id");
        String tenantId = Json.text(body, "tenant_id");
        String workspaceId = Json.text(body, "workspace_id");
        String sessionId = Json.text(body, "session_id");
        long epoch = Json.reqLong(body, "resource_epoch");
        long revision = Json.reqLong(body, "revision");
        if (!reg.backendId().equals(backendId) || !reg.tenantId().equals(tenantId)
                || !reg.workspaceId().equals(workspaceId) || !target.sessionId().equals(sessionId)
                || target.resourceEpoch() != epoch || revision < 1) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Backend session identity mismatch");
        }
        JsonNode owner = Json.obj(body, "owner");
        return new SessionDetail(backendId, tenantId, workspaceId, sessionId, epoch,
            Json.text(owner, "subject_issuer"), Json.text(owner, "subject"),
            revision, body.path("status").asText("unknown"), body);
    }

    public JsonNode createSession(BackendService service, String requestKey, String workspace,
                                  String prompt, String sessionId) throws IOException, InterruptedException {
        ObjectNode req = Json.obj().put("request_key", requestKey).put("workspace", workspace).put("prompt", prompt);
        if (sessionId != null && !sessionId.isBlank()) {
            req.put("session_id", sessionId);
        }
        var reply = transport.exchange(service, "POST", BackendProtocol.PREFIX + "/sessions", Json.write(req), Map.of(
            "X-Channel-Features", LITE_FEATURE,
            "Content-Type", "application/json"
        ));
        if (reply.status() == 403) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Host allowlist denied session creation");
        }
        return requireOk(reply, "L3-lite session creation failed");
    }

    public JsonNode submitMessage(BackendService service, String sessionId, long resourceEpoch,
                                  String requestKey, String content) throws IOException, InterruptedException {
        ObjectNode req = Json.obj().put("request_key", requestKey).put("content", content);
        var reply = transport.exchange(service, "POST",
            BackendProtocol.PREFIX + "/sessions/" + encode(sessionId) + "/messages", Json.write(req), Map.of(
                "X-Channel-Features", LITE_FEATURE,
                "X-Expected-Resource-Epoch", Long.toString(resourceEpoch),
                "Content-Type", "application/json"
            ));
        if (reply.status() == 403) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Host allowlist denied message submit");
        }
        if (reply.status() == 503) {
            throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN, "Host message submit outcome unknown");
        }
        return requireOk(reply, "L3-lite message submit failed");
    }

    Map<String, String> interactionHeaders(long resourceEpoch) {
        return Map.of("X-Channel-Features", LITE_FEATURE, "Content-Type", "application/json",
            "X-Expected-Resource-Epoch", Long.toString(resourceEpoch));
    }

    JsonNode interactionSnapshot(BackendService service, TargetRegistration target)
            throws IOException, InterruptedException {
        return interactionSnapshot(service, target, null);
    }

    JsonNode interactionSnapshot(BackendService service, TargetRegistration target, TrustedCall call)
            throws IOException, InterruptedException {
        String path = BackendProtocol.sessionPath(target.sessionId()) + "/interactions";
        return requireOk(transport.exchange(service, "GET", path, null,
            liteHeaders(service, ownerCallForTarget(service, target, call), "interaction.read", "GET", path,
                target.resourceEpoch(), target.sessionId(), null)), "L3-lite interaction snapshot failed");
    }

    JsonNode messageHistory(BackendService service, TargetRegistration target, int limit, String before)
            throws IOException, InterruptedException {
        return messageHistory(service, target, limit, before, null);
    }

    JsonNode messageHistory(BackendService service, TargetRegistration target, int limit, String before, TrustedCall call)
            throws IOException, InterruptedException {
        String basePath = BackendProtocol.sessionPath(target.sessionId()) + "/history";
        StringBuilder path = new StringBuilder(basePath)
            .append("?messages_only=true&include_sources=true&limit=").append(limit);
        if (before != null && !before.isBlank()) {
            path.append("&before=").append(encode(before));
        }
        var reply = transport.exchange(service, "GET", path.toString(), null,
            liteHeaders(service, ownerCallForTarget(service, target, call), "history.read", "GET", basePath,
                target.resourceEpoch(), target.sessionId(), null));
        if (!reply.success()) {
            throw new ChannelContractException(PythonBackendClient.statusCode(reply.status()),
                "History query was rejected by the backend (HTTP " + reply.status() + ")");
        }
        return Json.read(reply.body());
    }

    /** Bound-context native receipt lookup for timeout reconciliation; unknown stays unknown. */
    public ReceiptLookup lookupReceipt(BackendService service, String requestKey, String action,
                                       String principal, String sessionId, long resourceEpoch)
            throws IOException, InterruptedException {
        return lookupReceipt(service, requestKey, action, principal, sessionId, resourceEpoch, null);
    }

    public ReceiptLookup lookupReceipt(BackendService service, String requestKey, String action,
                                       String principal, String sessionId, long resourceEpoch, TrustedCall call)
            throws IOException, InterruptedException {
        String basePath = BackendProtocol.PREFIX + "/receipts/" + encode(requestKey);
        StringBuilder path = new StringBuilder(basePath)
            .append("?action=").append(encode(action))
            .append("&principal=").append(encode(principal));
        if (sessionId != null && !sessionId.isBlank()) {
            path.append("&session_id=").append(encode(sessionId));
        }
        var reply = transport.exchange(service, "GET", path.toString(), null,
            liteHeaders(service, call, "receipt.lookup", "GET", basePath, resourceEpoch, sessionId, null));
        if (reply.status() == 409) {
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT, "Receipt context conflict");
        }
        if (reply.status() == 403) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Host allowlist denied receipt lookup");
        }
        JsonNode body = requireOk(reply, "Native receipt lookup failed");
        String status = body.path("status").asText("unknown");
        String actualSession = body.hasNonNull("session_id") ? body.path("session_id").asText() : sessionId;
        return new ReceiptLookup(requestKey, status, actualSession, body);
    }

    com.netlivecowork.channel.contract.CompletionEventPage readCompletionEvents(
            BackendService service, TargetRegistration target, String cursor)
            throws IOException, InterruptedException {
        return readCompletionEvents(service, target, cursor, null);
    }

    com.netlivecowork.channel.contract.CompletionEventPage readCompletionEvents(
            BackendService service, TargetRegistration target, String cursor, TrustedCall call)
            throws IOException, InterruptedException {
        String basePath = BackendProtocol.PREFIX + "/sessions/" + encode(target.sessionId()) + "/events";
        String path = basePath + "?completion_only=true&include_task_scope=true&include_sources=true&limit=100&after="
            + (cursor == null ? "head" : encode(cursor));
        var reply = transport.exchange(service, "GET", path, null,
            liteHeaders(service, ownerCallForTarget(service, target, call), "events.read", "GET", basePath,
                target.resourceEpoch(), target.sessionId(), null));
        if (reply.status() == 410 && cursor != null)
            return new com.netlivecowork.channel.contract.CompletionEventPage(cursor, List.of(), true);
        if (reply.status() == 403 || reply.status() == 404 || reply.status() == 409)
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The Host denied completion history for this session");
        var body = requireOk(reply, "Completion history request failed");
        var events = body.path("events");
        if (!target.sessionId().equals(Json.text(body, "session_id"))
                || target.resourceEpoch() != Json.reqLong(body, "resource_epoch")
                || !events.isArray() || events.size() > 100 || cursor == null && !events.isEmpty()) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid completion history response");
        }
        String nextCursor = Json.text(body, "next_cursor");
        long next = SessionCursorStore.parseSeq(nextCursor);
        long previous = cursor == null ? 0 : SessionCursorStore.parseSeq(cursor);
        if (next < previous || cursor != null && next - previous > 100)
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid completion history cursor");
        var verified = new ArrayList<com.netlivecowork.channel.contract.VerifiedBackendEvent>();
        for (var item : events) {
            long position = SessionCursorStore.parseSeq(Json.text(item, "cursor"));
            if (position <= previous || position > next)
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Completion events are out of order");
            var wire = ((ObjectNode) item).deepCopy();
            wire.remove("cursor");
            var event = BackendEventCodec.decodeSnapshot(Json.write(wire));
            int count = sourcesCount(event);
            if (count > 0 && log.isDebugEnabled()) {
                log.debug("Parsed completion web sources serviceRef={} sessionId={} eventType={} sourcesCount={}",
                    service.serviceRef(), target.sessionId(), event.type(), count);
            }
            if (event.payload().noticeStatus() == null
                    && event.eventType() != com.netlivecowork.channel.contract.EventType.INTERACTION_REQUIRED
                    && event.eventType() != com.netlivecowork.channel.contract.EventType.INTERACTION_RESOLVED
                    && event.eventType() != com.netlivecowork.channel.contract.EventType.INTERACTION_CANCELLED
                    && event.eventType() != com.netlivecowork.channel.contract.EventType.INTERACTION_EXPIRED)
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Unexpected completion event type");
            verified.add(ingest.verifyPulledEvent(target, event));
            previous = position;
        }
        return new com.netlivecowork.channel.contract.CompletionEventPage(nextCursor, verified, false,
            body.path("has_more").asBoolean(false));
    }

    /** Bounded paginated event pull compatible with single-frame WSS connector forwarding. */
    public EventPullResult pullEventsPage(BackendService service, TargetRegistration target,
                                          int limit, boolean hasActiveSubscription)
            throws IOException, InterruptedException {
        var cursorState = cursors.load(service.serviceRef(), target.sessionId(), target.resourceEpoch());
        String basePath = BackendProtocol.PREFIX + "/sessions/" + encode(target.sessionId()) + "/events";
        String path = basePath + "?after=" + encode(cursorState.committedCursor())
            + "&limit=" + Math.max(1, Math.min(limit, 200)) + "&include_sources=true";
        var reply = transport.exchange(service, "GET", path, null,
            liteHeaders(service, ownerCallForTarget(service, target, null), "events.read", "GET", basePath,
                target.resourceEpoch(), target.sessionId(), null));
        if (reply.status() == 410) {
            // CURSOR_EXPIRED: record gap and enter calibration WITHOUT jumping cursor to head!
            cursors.markGap(service.serviceRef(), target.sessionId(), target.resourceEpoch(),
                "Host reported CURSOR_EXPIRED at " + cursorState.committedCursor());
            return new EventPullResult(true, 0, cursorState.committedCursor(), false);
        }
        if (reply.status() == 403) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Host allowlist denied event pull");
        }
        JsonNode body = requireOk(reply, "L3-lite paginated event pull failed");
        if (!target.sessionId().equals(Json.text(body, "session_id")) || target.resourceEpoch() != Json.reqLong(body, "resource_epoch")
                || !body.path("events").isArray()) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Invalid event page for this session");
        }
        int ingested = 0;
        String lastCursor = cursorState.committedCursor();
        for (JsonNode evNode : body.path("events")) {
            String evCursor = evNode.path("cursor").asText(lastCursor);
            ObjectNode cleaned = evNode.deepCopy();
            cleaned.remove("cursor");
            if (cleaned.path("resource").isObject()
                    && cleaned.path("resource").has("taskId")
                    && cleaned.path("resource").path("taskId").asText("").isBlank()) {
                ((ObjectNode) cleaned.get("resource")).remove("taskId");
            }
            AgentEvent event = BackendEventCodec.decodeSnapshot(Json.write(cleaned));
            int count = sourcesCount(event);
            if (count > 0 && log.isDebugEnabled()) {
                log.debug("Parsed event web sources serviceRef={} sessionId={} eventType={} sourcesCount={}",
                    service.serviceRef(), target.sessionId(), event.type(), count);
            }
            IngestResult result = ingest.ingestPaginatedEvent(target, event, evCursor, hasActiveSubscription);
            if (!result.accepted()) {
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Paginated event intake failed");
            }
            lastCursor = evCursor;
            ingested++;
        }
        String nextCursor = body.path("next_cursor").asText(lastCursor);
        long tail = SessionCursorStore.parseSeq(nextCursor);
        long last = SessionCursorStore.parseSeq(lastCursor);
        if (tail < last) throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Event page cursor regressed");
        if (tail > last) {
            db.tx(c -> {
                cursors.advanceInTx(service.serviceRef(), target.sessionId(), target.resourceEpoch(), nextCursor);
                return null;
            });
        }
        return new EventPullResult(false, ingested, nextCursor, body.path("has_more").asBoolean(false));
    }

    /** Calibrate a gapped cursor to d:0 after verifying session reachability so the Host replays from its earliest retained event without 410 loops. */
    public boolean reconcileGapIfNeeded(BackendService service, TargetRegistration target)
            throws IOException, InterruptedException {
        var cursorState = cursors.load(service.serviceRef(), target.sessionId(), target.resourceEpoch());
        if ("OK".equals(cursorState.gapState())) {
            return false;
        }
        sessionDetail(service, target);
        db.tx(c -> {
            cursors.clearGap(service.serviceRef(), target.sessionId(), target.resourceEpoch(), "d:0");
            return null;
        });
        return true;
    }

    private static JsonNode requireOk(PythonBackendClient.Reply reply, String message) {
        if (reply.status() < 200 || reply.status() >= 300) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, message + " (HTTP " + reply.status() + ")");
        }
        return Json.read(reply.body());
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("%7E", "~");
    }
}
