package com.netlivecowork.channel.l1.bridgeruntime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelDelivery;
import com.netlivecowork.channel.contract.ChannelError;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelLocale;
import com.netlivecowork.channel.contract.ChannelMessages;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.ChannelResponse;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.DeliveryAttempt;
import com.netlivecowork.channel.contract.DeliveryReceipt;
import com.netlivecowork.channel.contract.EventPayload;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.IngressResolution;
import com.netlivecowork.channel.contract.InteractionPrompt;
import com.netlivecowork.channel.contract.InteractionRespondPayload;
import com.netlivecowork.channel.contract.InteractionResponse;
import com.netlivecowork.channel.contract.OperationResult;
import com.netlivecowork.channel.contract.QuestionAnswer;
import com.netlivecowork.channel.contract.QuestionItem;
import com.netlivecowork.channel.contract.ResolvedDestination;
import com.netlivecowork.channel.contract.SecretValue;
import com.netlivecowork.channel.contract.SessionSummary;
import com.netlivecowork.channel.contract.SessionWorkspace;
import com.netlivecowork.channel.contract.VerifiedIngress;
import com.netlivecowork.channel.contract.WebSource;
import com.netlivecowork.channel.contract.adapter.ActivationResult;
import com.netlivecowork.channel.contract.adapter.AdapterInstance;
import com.netlivecowork.channel.contract.adapter.AdapterInstanceConfig;
import com.netlivecowork.channel.contract.adapter.AuthPort;
import com.netlivecowork.channel.contract.adapter.AuthSession;
import com.netlivecowork.channel.contract.adapter.ConnectResult;
import com.netlivecowork.channel.contract.adapter.ConnectionAttempt;
import com.netlivecowork.channel.contract.adapter.ConnectionEvent;
import com.netlivecowork.channel.contract.adapter.ConnectionPort;
import com.netlivecowork.channel.contract.adapter.ProbeResult;
import com.netlivecowork.channel.contract.adapter.StopReason;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.AdapterHost;
import com.netlivecowork.channel.contract.port.DeliveryPort;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.l1.render.PlainTextRenderer;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * WeLink 助手（@wecode/bridge-runtime-sdk）L1 Adapter 实例。
 *
 * <p>职责：
 * <ul>
 *   <li>通过 {@link AuthPort} 驱动扫码授权（{@code qrcodeAuth.run}），授权成功后将 AK/SK 加密落盘并自动建立网关连接。</li>
 *   <li>桥接 {@code ThirdPartyAgentProvider} 回调：支持单聊（direct）与群聊（group，含 {@code atList}、
 *       {@code quoteMessageId}、{@code suppressReply}）。</li>
 *   <li>通过 {@link DeliveryPort} 将 L2 出站事件映射为 {@code ProviderFact} 流（request run 走 {@code run.push}，
 *       主动通知与完成提醒走 {@code outbound.emit} + {@code businessPush}）。</li>
 *   <li>桥接问题（{@code question.ask} / {@code replyQuestion}）与权限审批（{@code permission.ask} / {@code replyPermission}）。</li>
 * </ul>
 */
public final class BridgeRuntimeAdapterInstance implements AdapterInstance, ConnectionPort, DeliveryPort, AuthPort {

    private static final Logger log = LoggerFactory.getLogger(BridgeRuntimeAdapterInstance.class);

    /** 可替换的 sidecar 传输层，便于单元测试注入假 sidecar。 */
    public interface SidecarTransport extends AutoCloseable {
        void start();
        boolean isRunning();
        CompletableFuture<JsonNode> request(String method, ObjectNode payload, long timeoutMs);
        @Override
        void close();
    }

    private record Credentials(String ak, String sk, String assistantAccount, String assistantName) {}

    private record SessionRoute(
        String toolSessionId,
        String domain,
        String sessionType,
        String sessionId,
        String imGroupId
    ) {
        boolean isGroup() {
            return "group".equalsIgnoreCase(sessionType) || (imGroupId != null && !imGroupId.isBlank());
        }

        String effectiveBusinessId(String fallbackUser) {
            if (isGroup()) {
                return (imGroupId != null && !imGroupId.isBlank()) ? imGroupId : sessionId;
            }
            if (fallbackUser != null && !fallbackUser.isBlank()) return fallbackUser;
            return sessionId;
        }
    }

    private static final class ActiveRun {
        final String runId;
        final String toolSessionId;
        final SessionRoute route;
        final boolean group;
        final String businessMessageId;
        final String sendUserAccount;
        final AtomicLong seq = new AtomicLong(0);
        final java.util.Set<String> operationRefs = new java.util.HashSet<>();
        volatile String operationRef;
        volatile String taskRef;
        volatile boolean emittedText;
        volatile boolean ended;

        ActiveRun(String runId, SessionRoute route, String businessMessageId, String sendUserAccount) {
            this.runId = runId;
            this.route = route;
            this.toolSessionId = route.toolSessionId();
            this.group = route.isGroup();
            this.businessMessageId = businessMessageId;
            this.sendUserAccount = sendUserAccount;
        }
    }

    private record PendingInteraction(
        String interactionRef,
        long revision,
        String toolSessionId,
        SessionRoute route,
        InteractionPrompt prompt,
        String runId,
        String sendUserAccount,
        long accountBindingEpoch,
        String externalAccountKey
    ) {}

    private final AdapterInstanceConfig config;
    private final AdapterHost host;
    private final SidecarTransport sidecar;
    private final Object lifecycleLock = new Object();

    private final AtomicLong eventSeq = new AtomicLong(0);
    private final Map<String, AuthSession> authSessions = new ConcurrentHashMap<>();
    private final Map<String, CompletableFuture<AuthSession>> initialQrWaiters = new ConcurrentHashMap<>();
    private final Map<String, SessionRoute> sessionRoutes = new ConcurrentHashMap<>();
    private final Map<String, String> latestDirectToolSessionByUser = new ConcurrentHashMap<>();
    private final Map<String, ActiveRun> runsById = new ConcurrentHashMap<>();
    private final Map<String, ActiveRun> runsByOperation = new ConcurrentHashMap<>();
    private final java.util.Set<String> closedOperations = java.util.Collections.synchronizedSet(
        java.util.Collections.newSetFromMap(new java.util.LinkedHashMap<>(256, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
                return size() > 2048;
            }
        }));
    private record CachedLabel(String label, String location) {}

    private final Map<String, PendingInteraction> pendingQuestions = new ConcurrentHashMap<>();
    private final Map<String, PendingInteraction> pendingPermissions = new ConcurrentHashMap<>();
    private final Map<String, CachedLabel> workspaceLabels = boundedLabelCache();
    private final Map<String, CachedLabel> sessionLabels = boundedLabelCache();
    private final Map<String, String> selectedTargetByUser = new ConcurrentHashMap<>();

    private static Map<String, CachedLabel> boundedLabelCache() {
        return java.util.Collections.synchronizedMap(new java.util.LinkedHashMap<>(256, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CachedLabel> eldest) {
                return size() > 2048;
            }
        });
    }

    private static String labelCacheKey(String userAccount, String ref) {
        return (userAccount == null ? "" : userAccount) + "\0" + ref;
    }

    private volatile boolean active;
    private volatile boolean stopped;
    private volatile long currentGeneration = 1L;
    private volatile Credentials cachedCredentials;
    private volatile String lastRuntimeState = "idle";

    public BridgeRuntimeAdapterInstance(AdapterInstanceConfig config, AdapterHost host) {
        this(config, host, null);
    }

    public BridgeRuntimeAdapterInstance(AdapterInstanceConfig config, AdapterHost host,
                                        Function<BridgeRuntimeAdapterInstance, SidecarTransport> transportFactory) {
        this.config = Objects.requireNonNull(config, "config");
        this.host = Objects.requireNonNull(host, "host");
        this.sidecar = transportFactory != null
            ? transportFactory.apply(this)
            : createProcessTransport();
    }

    private SidecarTransport createProcessTransport() {
        JsonNode settings = config.settings();
        String nodeCmd = settings.path(BridgeRuntimeAdapterFactory.SETTING_NODE_COMMAND).asText("node");
        String scriptStr = settings.path(BridgeRuntimeAdapterFactory.SETTING_SIDECAR_SCRIPT).asText("");
        Path scriptPath = scriptStr.isBlank() ? null : Path.of(scriptStr);
        BridgeRuntimeSidecarClient client = new BridgeRuntimeSidecarClient(
            nodeCmd,
            scriptPath,
            this::handleProviderRequest,
            this::handleSidecarNotification,
            this::handleSidecarExit
        );
        return new SidecarTransport() {
            @Override public void start() { client.start(); }
            @Override public boolean isRunning() { return client.isRunning(); }
            @Override public CompletableFuture<JsonNode> request(String method, ObjectNode payload, long timeoutMs) {
                return client.request(method, payload, timeoutMs);
            }
            @Override public void close() { client.close(); }
        };
    }

    // ---------------------------------------------------------------- AdapterInstance

    @Override
    public String entryRef() {
        return config.entryRef();
    }

    @Override
    public ConnectionPort connection() {
        return this;
    }

    @Override
    public DeliveryPort delivery() {
        return this;
    }

    @Override
    public AuthPort auth() {
        return this;
    }

    @Override
    public CompletionStage<ActivationResult> activate() {
        synchronized (lifecycleLock) {
            if (stopped) {
                return CompletableFuture.failedFuture(new IllegalStateException("bridgeruntime instance is stopped"));
            }
            active = true;
            cachedCredentials = loadStoredCredentials();
        }
        return CompletableFuture.completedFuture(
            new ActivationResult(BridgeRuntimeAdapterFactory.capabilities(), accountKey()));
    }

    @Override
    public CompletionStage<Void> deactivate(StopReason reason) {
        synchronized (lifecycleLock) {
            if (stopped) {
                return CompletableFuture.completedFuture(null);
            }
            active = false;
            stopped = true;
        }
        try {
            if (sidecar.isRunning()) {
                sidecar.request("runtime.stop", Json.obj(), 5_000).toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            }
        } catch (Exception ignored) {
            // best effort stop
        } finally {
            workspaceLabels.clear();
            sessionLabels.clear();
            selectedTargetByUser.clear();
            sidecar.close();
        }
        return CompletableFuture.completedFuture(null);
    }

    // ---------------------------------------------------------------- ConnectionPort

    @Override
    public CompletionStage<ConnectResult> connect(ConnectionAttempt attempt) {
        this.currentGeneration = attempt.generation();
        Credentials creds = cachedCredentials != null ? cachedCredentials : loadStoredCredentials();
        if (creds == null) {
            // 尚未完成扫码授权：保持可等待扫码状态，不报错阻塞 AuthPort
            log.info("WeLink entry {} awaiting QR code authorization before connecting", entryRef());
            return CompletableFuture.completedFuture(new ConnectResult.Connecting());
        }
        this.cachedCredentials = creds;
        return startSidecarRuntime(creds, attempt.timeoutMs())
            .thenApply(ignored -> (ConnectResult) new ConnectResult.Connected(accountKey()));
    }

    @Override
    public CompletionStage<Void> disconnect(long generation, StopReason reason) {
        workspaceLabels.clear();
        sessionLabels.clear();
        selectedTargetByUser.clear();
        if (!sidecar.isRunning()) {
            return CompletableFuture.completedFuture(null);
        }
        return sidecar.request("runtime.stop", Json.obj(), 5_000)
            .handle((res, err) -> null);
    }

    @Override
    public CompletionStage<ProbeResult> probe(ConnectionAttempt attempt) {
        if (cachedCredentials == null) {
            return CompletableFuture.completedFuture(ProbeResult.unknown("awaiting WeLink QR authorization"));
        }
        if (!sidecar.isRunning()) {
            return CompletableFuture.completedFuture(ProbeResult.unhealthy(
                ChannelError.of(ChannelErrorCode.UNAVAILABLE, "sidecar is not running")));
        }
        return sidecar.request("runtime.status", Json.obj(), Math.max(attempt.timeoutMs(), 3_000))
            .thenApply(res -> {
                String state = res.path("state").asText("idle");
                this.lastRuntimeState = state;
                if ("ready".equals(state)) {
                    return ProbeResult.healthy();
                }
                if ("starting".equals(state) || "reconnecting".equals(state)) {
                    return ProbeResult.unknown("runtime is " + state);
                }
                return ProbeResult.unhealthy(ChannelError.of(
                    ChannelErrorCode.UNAVAILABLE,
                    res.path("failureReason").asText("runtime state: " + state)));
            })
            .exceptionally(err -> ProbeResult.unhealthy(
                ChannelError.of(ChannelErrorCode.UNAVAILABLE, err.getMessage())));
    }

    // ---------------------------------------------------------------- AuthPort

    @Override
    public CompletionStage<AuthSession> beginAuth() {
        return CompletableFuture.supplyAsync(() -> {
            ensureSidecarStarted();
            String authRef = "wl-auth-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16);
            Credentials existing = cachedCredentials != null ? cachedCredentials : loadStoredCredentials();
            if (existing != null) {
                this.cachedCredentials = existing;
                try {
                    startSidecarRuntime(existing, 15_000).get(16, TimeUnit.SECONDS);
                    AuthSession reused = new AuthSession(authRef, AuthSession.Status.COMPLETED,
                        null, accountKey(), null, null);
                    authSessions.put(authRef, reused);
                    log.info("WeLink entry {} reused stored credentials (assistant={}) without re-scanning QR",
                        entryRef(), accountKey());
                    return reused;
                } catch (Exception e) {
                    Throwable cause = unwrap(e);
                    log.warn("WeLink entry {} failed to reuse stored credentials, falling back to QR auth: {}",
                        entryRef(), cause.getMessage());
                }
            }
            AuthSession initial = new AuthSession(authRef, AuthSession.Status.PENDING,
                Instant.now().plusSeconds(300), null, null, null);
            authSessions.put(authRef, initial);
            CompletableFuture<AuthSession> qrReady = new CompletableFuture<>();
            initialQrWaiters.put(authRef, qrReady);

            JsonNode settings = config.settings();
            String env = settings.path(BridgeRuntimeAdapterFactory.SETTING_ENV).asText("prod");
            String channel = settings.path(BridgeRuntimeAdapterFactory.SETTING_CHANNEL).asText("NetLIVE Cowork");
            String mac = settings.path(BridgeRuntimeAdapterFactory.SETTING_MAC).asText("");
            if (mac.isBlank()) {
                mac = "cowork-" + entryRef();
            }

            ObjectNode payload = Json.obj()
                .put("authRef", authRef)
                .put("environment", env)
                .put("channel", channel)
                .put("mac", mac)
                .put("refreshOnExpired", true)
                .put("maxRefreshCount", 3);

            sidecar.request("auth.qrcode.run", payload, 300_000).whenComplete((res, err) -> {
                if (err != null) {
                    Throwable cause = unwrap(err);
                    AuthSession current = authSessions.get(authRef);
                    if (current == null || current.status() == AuthSession.Status.PENDING) {
                        AuthSession failed = new AuthSession(authRef, AuthSession.Status.FAILED, null, null, null,
                            ChannelError.of(ChannelErrorCode.UNAVAILABLE,
                                cause.getMessage() == null ? "QR authorization failed" : cause.getMessage()));
                        authSessions.put(authRef, failed);
                        qrReady.complete(failed);
                    }
                }
            });

            try {
                return qrReady.get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                return authSessions.getOrDefault(authRef, initial);
            } finally {
                initialQrWaiters.remove(authRef);
            }
        });
    }

    @Override
    public CompletionStage<AuthSession> authStatus(String authRef) {
        AuthSession session = authSessions.get(authRef);
        if (session == null) {
            return CompletableFuture.failedFuture(new ChannelContractException(
                ChannelErrorCode.REQUEST_NOT_FOUND, "unknown WeLink authRef"));
        }
        return CompletableFuture.completedFuture(session);
    }

    @Override
    public CompletionStage<Void> cancelAuth(String authRef) {
        AuthSession existing = authSessions.get(authRef);
        if (existing != null && existing.status() == AuthSession.Status.PENDING) {
            authSessions.put(authRef, new AuthSession(authRef, AuthSession.Status.CANCELLED,
                null, existing.externalAccountKey(), null, null));
        }
        CompletableFuture<AuthSession> waiter = initialQrWaiters.remove(authRef);
        if (waiter != null) {
            waiter.cancel(false);
        }
        if (sidecar.isRunning()) {
            return sidecar.request("auth.qrcode.cancel", Json.obj().put("authRef", authRef), 5_000)
                .handle((r, e) -> null);
        }
        return CompletableFuture.completedFuture(null);
    }

    // ---------------------------------------------------------------- Sidecar notifications (public for tests)

    public void handleSidecarNotification(String method, JsonNode data) {
        if (data == null) return;
        switch (method) {
            case "auth.qrcode.snapshot" -> handleQrSnapshot(data);
            case "runtime.state" -> handleRuntimeState(data);
            case "log" -> {
                String level = data.path("level").asText("info");
                String msg = data.path("msg").asText("");
                if ("error".equals(level)) log.error("[welink-sidecar:{}] {}", entryRef(), msg);
                else if ("warn".equals(level)) log.warn("[welink-sidecar:{}] {}", entryRef(), msg);
                else if ("debug".equals(level)) log.debug("[welink-sidecar:{}] {}", entryRef(), msg);
                else log.info("[welink-sidecar:{}] {}", entryRef(), msg);
            }
            default -> log.debug("Unhandled sidecar notification: {}", method);
        }
    }

    private void handleQrSnapshot(JsonNode snap) {
        String authRef = snap.path("authRef").asText("");
        if (authRef.isBlank()) {
            // Fallback to the latest pending auth session
            authRef = authSessions.values().stream()
                .filter(s -> s.status() == AuthSession.Status.PENDING)
                .map(AuthSession::authRef)
                .findFirst().orElse("");
        }
        if (authRef.isBlank()) return;

        String type = snap.path("type").asText("");
        AuthSession prev = authSessions.get(authRef);
        AuthSession updated;
        switch (type) {
            case "qrcode_generated" -> {
                String qrVal = snap.path("display").path("weUrl").asText("");
                if (qrVal.isBlank()) qrVal = snap.path("display").path("pcUrl").asText("");
                if (qrVal.isBlank()) qrVal = snap.path("display").path("qrcode").asText("");
                if (qrVal.isBlank()) qrVal = snap.path("qrcode").asText("");
                Instant expiresAt = parseInstant(snap.path("expiresAt").asText(null), Instant.now().plusSeconds(300));
                AuthSession.Presentation presentation = qrVal.isBlank() ? null : new AuthSession.Presentation.Qr(qrVal);
                updated = new AuthSession(authRef, AuthSession.Status.PENDING, expiresAt, null, presentation, null);
                authSessions.put(authRef, updated);
                CompletableFuture<AuthSession> waiter = initialQrWaiters.remove(authRef);
                if (waiter != null) waiter.complete(updated);
            }
            case "scanned" -> {
                updated = new AuthSession(authRef, AuthSession.Status.PENDING,
                    prev == null ? Instant.now().plusSeconds(120) : prev.expiresAt(),
                    null, prev == null ? null : prev.presentation(), null);
                authSessions.put(authRef, updated);
            }
            case "expired" -> {
                // SDK may automatically refresh; keep pending until final failed(timeout) or new qrcode_generated
                if (prev != null && prev.status() == AuthSession.Status.PENDING) {
                    authSessions.put(authRef, prev);
                }
            }
            case "cancelled" -> {
                updated = new AuthSession(authRef, AuthSession.Status.CANCELLED, null, null, null, null);
                authSessions.put(authRef, updated);
                CompletableFuture<AuthSession> waiter = initialQrWaiters.remove(authRef);
                if (waiter != null) waiter.complete(updated);
            }
            case "confirmed" -> {
                JsonNode credNode = snap.path("credentials");
                String ak = credNode.path("ak").asText("");
                String sk = credNode.path("sk").asText("");
                JsonNode info = snap.path("assistantInfo");
                String assistantName = info.path("name").asText("");
                String assistantAccount = info.path("account").asText(assistantName);
                if (ak.isBlank() || sk.isBlank()) {
                    updated = new AuthSession(authRef, AuthSession.Status.FAILED, null, null, null,
                        ChannelError.of(ChannelErrorCode.AUTH_REQUIRED, "WeLink confirmed without AK/SK"));
                    authSessions.put(authRef, updated);
                    return;
                }
                Credentials creds = new Credentials(ak, sk, assistantAccount, assistantName);
                this.cachedCredentials = creds;
                persistCredentials(creds);
                String extAccountKey = accountKey();
                updated = new AuthSession(authRef, AuthSession.Status.COMPLETED, null, extAccountKey, null, null);
                authSessions.put(authRef, updated);
                CompletableFuture<AuthSession> waiter = initialQrWaiters.remove(authRef);
                if (waiter != null) waiter.complete(updated);
                // Stop any previously running runtime before starting with newly issued AK/SK
                // so sidecar never silently stays on stale credentials via already_started.
                sidecar.request("runtime.stop", Json.obj(), 5_000)
                    .handle((r, e) -> null)
                    .thenCompose(ignored -> startSidecarRuntime(creds, 15_000))
                    .whenComplete((r, err) -> {
                        if (err != null) {
                            log.warn("WeLink entry {} failed to start runtime after QR auth: {}",
                                entryRef(), err.getMessage());
                            host.events().report(new ConnectionEvent.Error(currentGeneration, eventSeq.incrementAndGet(),
                                ChannelError.of(ChannelErrorCode.UNAVAILABLE, "Runtime start failed: " + err.getMessage())));
                        }
                    });
            }
            case "failed" -> {
                String reasonCode = snap.path("reasonCode").asText("auth_service_error");
                AuthSession.Status st = "timeout".equals(reasonCode)
                    ? AuthSession.Status.EXPIRED : AuthSession.Status.FAILED;
                String errMsg = snap.path("serviceError").path("message").asText(reasonCode);
                updated = new AuthSession(authRef, st, null, null, null,
                    ChannelError.of(ChannelErrorCode.AUTH_REQUIRED, errMsg));
                authSessions.put(authRef, updated);
                CompletableFuture<AuthSession> waiter = initialQrWaiters.remove(authRef);
                if (waiter != null) waiter.complete(updated);
            }
            default -> log.debug("Unknown qrcode snapshot type: {}", type);
        }
    }

    private void handleRuntimeState(JsonNode data) {
        String state = data.path("state").asText("idle");
        this.lastRuntimeState = state;
        long seq = eventSeq.incrementAndGet();
        switch (state) {
            case "ready" -> host.events().report(
                new ConnectionEvent.Connected(currentGeneration, seq, accountKey()));
            case "reconnecting" -> host.events().report(
                new ConnectionEvent.Disconnected(currentGeneration, seq,
                    ChannelError.of(ChannelErrorCode.UNAVAILABLE, "reconnecting to WeLink gateway")));
            case "failed" -> {
                String code = data.path("code").asText("");
                String reason = data.path("failureReason").asText("WeLink runtime failed");
                if ("gateway_auth_rejected".equals(code)) {
                    host.events().report(new ConnectionEvent.AuthRequired(currentGeneration, seq,
                        ChannelError.of(ChannelErrorCode.AUTH_REQUIRED, reason)));
                } else {
                    host.events().report(new ConnectionEvent.Error(currentGeneration, seq,
                        ChannelError.of(ChannelErrorCode.UNAVAILABLE, reason)));
                }
            }
            default -> {
                // idle / starting / stopping
            }
        }
    }

    private void handleSidecarExit() {
        if (!active || stopped) return;
        host.events().report(new ConnectionEvent.Error(currentGeneration, eventSeq.incrementAndGet(),
            ChannelError.of(ChannelErrorCode.UNAVAILABLE, "WeLink sidecar exited unexpectedly")));
    }

    // ---------------------------------------------------------------- Provider SPI requests (public for tests)

    public JsonNode handleProviderRequest(String method, JsonNode data) {
        return switch (method) {
            case "provider.health" -> Json.obj().put("online", active && !stopped);
            case "provider.createSession" -> handleCreateSession(data);
            case "provider.listSlashCommands" -> handleListSlashCommands(data);
            case "provider.runMessage" -> handleRunMessage(data);
            case "provider.replyQuestion" -> handleReplyQuestion(data);
            case "provider.replyPermission" -> handleReplyPermission(data);
            case "provider.closeSession" -> handleCloseSession(data);
            case "provider.abortSession" -> handleAbortSession(data);
            default -> throw new BridgeRuntimeSidecarClient.SidecarRpcException(
                "not_supported", "unsupported provider method: " + method);
        };
    }

    private JsonNode handleCreateSession(JsonNode data) {
        String toolSessionId = "ses_" + UUID.randomUUID();
        SessionRoute route = parseSessionRoute(toolSessionId, data.path("extParameters"));
        sessionRoutes.put(toolSessionId, route);
        ObjectNode out = Json.obj().put("toolSessionId", toolSessionId);
        String title = data.path("title").asText("");
        if (!title.isBlank()) {
            out.put("title", title);
        }
        return out;
    }

    private JsonNode handleListSlashCommands(JsonNode data) {
        ObjectNode out = Json.obj();
        ArrayNode arr = out.putArray("slashCommands");
        if (parseSessionRoute("", data.path("extParameters")).isGroup()) return out;
        ChannelLocale locale = resolveLocale(null);
        for (ChannelMessages.SlashCommand cmd : ChannelMessages.welinkSlashCommands(locale)) {
            arr.add(Json.obj().put("command", cmd.command()).put("description", cmd.description()));
        }
        return out;
    }

    private JsonNode handleRunMessage(JsonNode data) {
        String runId = data.path("runId").asText("");
        String toolSessionId = data.path("toolSessionId").asText("");
        String rawText = data.path("text").asText("");
        JsonNode ext = data.path("extParameters");
        JsonNode ctx = data.path("context");

        if (runId.isBlank() || toolSessionId.isBlank()) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("invalid_input", "runId and toolSessionId are required");
        }

        SessionRoute route = mergeRoute(toolSessionId, ext);
        boolean suppressReply = ctx.path("suppressReply").asBoolean(false);
        if (suppressReply) {
            return immediateCompleted(null, null, null);
        }

        JsonNode bizExt = ext.path("businessExtParam");
        String businessMessageId = bizExt.path("businessMessageId").asText("");
        boolean isGroup = route.isGroup();
        String groupId = bizExt.path("imGroupId").asText("");
        if (isGroup && groupId.isBlank()) {
            groupId = route.sessionId();
        }
        if (isGroup && (!"im".equals(route.domain()) || groupId.isBlank() || businessMessageId.isBlank()
            || !mentionsAssistant(ctx, bizExt))) {
            return immediateCompleted(null, null, null);
        }

        String sendUserAccount = ctx.path("sendUserAccount").textValue();
        requireSender(sendUserAccount);
        if (!isGroup && !toolSessionId.isBlank()) {
            latestDirectToolSessionByUser.put(sendUserAccount, toolSessionId);
        }
        if (isGroup && !isGroupChatEnabled()) {
            return immediateText(
                ChannelMessages.groupChatDisabled(resolveLocale(sendUserAccount)),
                businessMessageId,
                sendUserAccount,
                true
            );
        }

        String effectiveText = rawText.trim();
        if (effectiveText.isBlank()) {
            return immediateCompleted(null, null, null);
        }

        String groupCommandText = isGroup ? stripLeadingMentions(effectiveText) : effectiveText;
        if (isGroup && groupCommandText.startsWith("/group-bind ")) {
            ChannelLocale locale = resolveLocale(sendUserAccount);
            try {
                host.ingress().connectWeLinkGroup(groupId, sendUserAccount,
                    groupCommandText.substring("/group-bind ".length()).strip()).toCompletableFuture().join();
                return immediateText(ChannelMessages.groupBindSuccess(locale), businessMessageId, sendUserAccount, true);
            } catch (RuntimeException ignored) {
                return immediateText(ChannelMessages.groupBindFailed(locale), businessMessageId, sendUserAccount, true);
            }
        }
        if (isGroup && groupCommandText.startsWith("/group-join ")) {
            ChannelLocale locale = resolveLocale(sendUserAccount);
            try {
                host.ingress().confirmWeLinkGroupMember(groupId, sendUserAccount,
                    groupCommandText.substring("/group-join ".length()).strip()).toCompletableFuture().join();
                return immediateText(ChannelMessages.groupJoinSuccess(locale), businessMessageId, sendUserAccount, true);
            } catch (RuntimeException ignored) {
                return immediateText(ChannelMessages.groupJoinFailed(locale), businessMessageId, sendUserAccount, true);
            }
        }

        String submittedText = (isGroup && config.settings().path(BridgeRuntimeAdapterFactory.SETTING_GROUP_INCLUDE_CHAT_HISTORY).asBoolean(false))
            ? enrichGroupPromptWithHistory(effectiveText, bizExt.path("chatHistory"))
            : effectiveText;

        String requestId = isGroup ? "wl-group-" + Digests.sha256(groupId + "\u0000" + businessMessageId) : "wl-" + runId;
        ObjectNode protocolData = isGroup ? groupDestinationData(groupId)
            : buildProtocolData(route, "", sendUserAccount);

        VerifiedIngress.ExternalScope scope = isGroup
            ? new VerifiedIngress.ExternalScope("welink-group", groupId)
            : new VerifiedIngress.ExternalScope("welink-direct", toolSessionId);

        VerifiedIngress.ExternalReplyTarget replyTarget = isGroup
            ? new VerifiedIngress.ExternalReplyTarget(
                VerifiedIngress.Audience.SHARED, "group:" + groupId, protocolData)
            : new VerifiedIngress.ExternalReplyTarget(
                VerifiedIngress.Audience.PERSONAL, "direct:" + toolSessionId, protocolData);

        VerifiedIngress verified = new VerifiedIngress(
            requestId,
            accountKey(),
            new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, sendUserAccount),
            scope,
            replyTarget,
            isGroup ? requestId : businessMessageId.isBlank() ? null : businessMessageId,
            null,
            isGroup ? new VerifiedIngress.WeLinkRun(runId, toolSessionId, businessMessageId) : null
        );

        ActiveRun run = new ActiveRun(runId, route, businessMessageId, sendUserAccount);
        if (runsById.putIfAbsent(runId, run) != null) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("invalid_input", "WeLink run is already active");
        }

        try {
            IngressResolution resolution = host.ingress().resolve(verified).toCompletableFuture().join();
            if (run.ended) {
                if (run.group) host.ingress().closeWeLinkRun(run.runId, run.toolSessionId).toCompletableFuture().join();
                return immediateCompleted(Json.arr(), null, "aborted");
            }
            IngressRequest req = new IngressRequest(
                IngressRequest.SUPPORTED_VERSION,
                requestId,
                resolution.identity(),
                resolution.routing(),
                new ChannelOperation.InputSubmit(
                    null,
                    isGroup ? ChannelOperation.Interpretation.LITERAL : ChannelOperation.Interpretation.COMMAND_AWARE,
                    List.of(new ContentPart.Text("p1", submittedText)),
                    null
                )
            );
            ChannelResponse response = host.ingress().submit(resolution.admissionRef(), req).toCompletableFuture().join();
            return mapIngressResponse(run, response);
        } catch (RuntimeException e) {
            closeRun(run);
            Throwable cause = unwrap(e);
            ChannelLocale locale = resolveLocale(sendUserAccount);
            return immediateText(ChannelMessages.processingFailed(locale, cause.getMessage()),
                isGroup ? businessMessageId : null,
                isGroup ? sendUserAccount : null, isGroup);
        }
    }

    private JsonNode mapIngressResponse(ActiveRun run, ChannelResponse response) {
        if (response instanceof ChannelResponse.Completed completed) {
            closeRun(run);
            String text = renderOperationResult(completed.result(), run.sendUserAccount);
            return immediateText(text, run.group ? run.businessMessageId : null,
                run.group ? run.sendUserAccount : null, run.group);
        }
        if (response instanceof ChannelResponse.Rejected rejected) {
            closeRun(run);
            String msg = rejected.error() == null
                ? ChannelMessages.requestRejected(resolveLocale(run.sendUserAccount))
                : rejected.error().message();
            return immediateText(msg, run.group ? run.businessMessageId : null,
                run.group ? run.sendUserAccount : null, run.group);
        }
        if (response instanceof ChannelResponse.Accepted accepted) {
            synchronized (run) {
                if (!run.ended) {
                    if (runsByOperation.putIfAbsent(accepted.operationRef(), run) != null) {
                        closeRun(run);
                        return immediateCompleted(null, null, null);
                    }
                    run.taskRef = accepted.taskRef();
                    run.operationRef = accepted.operationRef();
                    run.operationRefs.add(accepted.operationRef());
                }
            }
            return Json.obj();
        }
        // Unknown
        closeRun(run);
        return immediateText(ChannelMessages.messageSubmittedUnknown(resolveLocale(run.sendUserAccount)),
            run.group ? run.businessMessageId : null,
            run.group ? run.sendUserAccount : null, run.group);
    }

    private JsonNode handleReplyQuestion(JsonNode data) {
        String questionId = data.path("questionId").asText("");
        PendingInteraction pending = pendingCard(pendingQuestions, questionId);
        if (pending == null) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("not_found",
                ChannelMessages.interactionAlreadyHandled(resolveLocale(data.path("context").path("sendUserAccount").textValue()), true));
        }
        if (!(pending.prompt() instanceof InteractionPrompt.Questions qPrompt)) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("invalid_input", "interaction is not a question");
        }
        JsonNode answersNode = data.path("answers");
        List<QuestionAnswer> answers = new ArrayList<>();
        List<QuestionItem> items = qPrompt.questions();
        for (int i = 0; i < items.size(); i++) {
            QuestionItem item = items.get(i);
            JsonNode row = answersNode.isArray() && i < answersNode.size() ? answersNode.get(i) : Json.arr();
            List<String> selected = new ArrayList<>();
            if (row.isArray()) {
                row.forEach(n -> {
                    if (n.isTextual() && !n.asText().isBlank()) selected.add(n.asText());
                });
            } else if (row.isTextual() && !row.asText().isBlank()) {
                selected.add(row.asText());
            }
            if (item.input() instanceof QuestionItem.Input.ChoiceInput choice) {
                List<String> optionIds = new ArrayList<>();
                List<String> otherTexts = new ArrayList<>();
                for (String label : selected) {
                    String matchedId = choice.options().stream()
                        .filter(opt -> opt.label().equals(label) || opt.optionId().equals(label))
                        .map(QuestionItem.ChoiceOption::optionId)
                        .findFirst().orElse(null);
                    if (matchedId != null) optionIds.add(matchedId);
                    else otherTexts.add(label);
                }
                String other = otherTexts.isEmpty() ? null : String.join(", ", otherTexts);
                if (!optionIds.isEmpty() || other != null) {
                    answers.add(new QuestionAnswer.ChoiceAnswer(item.questionId(), optionIds, other));
                }
            } else {
                String text = String.join("\n", selected);
                if (!text.isBlank()) {
                    answers.add(new QuestionAnswer.TextAnswer(item.questionId(),
                        List.of(new ContentPart.Text("a" + i, text))));
                }
            }
        }
        if (answers.isEmpty()) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("invalid_input", "answers cannot be empty");
        }
        submitInteractionResponse(pending, new InteractionResponse.Answer(answers), data, pendingQuestions, questionId);
        return Json.obj().put("applied", true);
    }

    private JsonNode handleReplyPermission(JsonNode data) {
        String permissionId = data.path("permissionId").asText("");
        String reply = data.path("reply").asText("reject");
        PendingInteraction pending = pendingCard(pendingPermissions, permissionId);
        if (pending == null) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("not_found",
                ChannelMessages.interactionAlreadyHandled(resolveLocale(data.path("context").path("sendUserAccount").textValue()), false));
        }
        if (pending.route() != null && pending.route().isGroup() && !java.util.Set.of("once", "reject").contains(reply))
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("permission_denied", "Group approval must be a single approve or reject");
        InteractionResponse response = ("once".equalsIgnoreCase(reply) || "always".equalsIgnoreCase(reply))
            ? InteractionResponse.Approve.plain()
            : new InteractionResponse.Reject("Rejected from WeLink");
        submitInteractionResponse(pending, response, data, pendingPermissions, permissionId);
        return Json.obj().put("applied", true);
    }

    private static void requireSender(String account) {
        if (account == null || account.isBlank() || "host-welink".equals(account) || "host-web".equals(account))
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("permission_denied", "Verified WeLink sender required");
    }

    private void submitInteractionResponse(PendingInteraction pending, InteractionResponse response, JsonNode data,
                                           Map<String,PendingInteraction> cards, String cardId) {
        SessionRoute route = pending.route();
        boolean isGroup = route != null && route.isGroup();
        String contextSender = data.path("context").path("sendUserAccount").textValue();
        String sender;
        if (contextSender != null && !contextSender.isBlank()) {
            sender = contextSender;
        } else if (!isGroup && pending.sendUserAccount() != null && !pending.sendUserAccount().isBlank()) {
            // @wecode/bridge-runtime-sdk replyQuestion/replyPermission inputs omit context.sendUserAccount;
            // direct-chat cards are bound to the verified sender captured when the card was issued.
            sender = pending.sendUserAccount();
        } else {
            sender = contextSender;
        }
        requireSender(sender);
        if (pending.accountBindingEpoch() != config.accountBindingEpoch()
            || !accountKey().equals(pending.externalAccountKey())) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("permission_denied",
                "WeLink account binding changed since this card was issued");
        }
        if (isGroup && !route.imGroupId().equals(data.path("context").path("imGroupId").textValue()))
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("permission_denied", "Verified card group is required");
        if (!isGroup && pending.sendUserAccount() != null && !pending.sendUserAccount().isBlank()
            && !pending.sendUserAccount().equals(sender)) {
            throw new BridgeRuntimeSidecarClient.SidecarRpcException("permission_denied",
                "Verified WeLink sender does not match card owner");
        }
        String requestId = "wl-ir-" + com.netlivecowork.channel.infra.Digests.sha256(
            cardId + "\0" + sender + "\0" + pending.revision() + "\0"
                + Json.write(com.netlivecowork.channel.contract.json.ContentJson.encode(response)));
        String toolSessionId = pending.toolSessionId();
        ObjectNode protocolData = isGroup ? groupDestinationData(route.imGroupId()) : buildProtocolData(route, "", sender);
        VerifiedIngress verified = new VerifiedIngress(
            requestId,
            accountKey(),
            new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, sender),
            isGroup
                ? new VerifiedIngress.ExternalScope("welink-group", route.effectiveBusinessId(toolSessionId))
                : new VerifiedIngress.ExternalScope("welink-direct", toolSessionId),
            isGroup
                ? new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.SHARED,
                    "group:" + route.effectiveBusinessId(toolSessionId), protocolData)
                : new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.PERSONAL,
                    "direct:" + toolSessionId, protocolData),
            null,
            null
        );
        IngressResolution res = host.ingress().resolve(verified).toCompletableFuture().join();
        IngressRequest req = new IngressRequest(
            IngressRequest.SUPPORTED_VERSION,
            requestId,
            res.identity(),
            res.routing(),
            new ChannelOperation.InteractionRespond(
                new InteractionRespondPayload(pending.interactionRef(), pending.revision(), response))
        );
        synchronized (pending) {
            if (cards.get(cardId) != pending)
                throw new BridgeRuntimeSidecarClient.SidecarRpcException("not_found",
                    ChannelMessages.interactionAlreadyHandled(resolveLocale(sender), cards == pendingQuestions));
            var result = host.ingress().submit(res.admissionRef(), req).toCompletableFuture().join();
            if (isGroup) {
                long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
                while (result instanceof ChannelResponse.Accepted && System.nanoTime() < deadline) {
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                    result = host.ingress().lookup(res.admissionRef(), requestId).toCompletableFuture().join();
                }
                if (result instanceof ChannelResponse.Completed completed
                    && completed.result() instanceof com.netlivecowork.channel.contract.OperationResult.InteractionRespond decision
                    && pending.interactionRef().equals(decision.interactionRef())) {
                    removeCard(cards, cardId, pending);
                    return;
                }
            }
            if (result instanceof ChannelResponse.Rejected rejected) {
                if (rejected.error() != null
                    && rejected.error().errorCode() == ChannelErrorCode.INTERACTION_STALE) {
                    removeCard(cards, cardId, pending);
                    throw new BridgeRuntimeSidecarClient.SidecarRpcException("rejected",
                        ChannelMessages.interactionAlreadyHandled(resolveLocale(sender), cards == pendingQuestions));
                }
                throw new BridgeRuntimeSidecarClient.SidecarRpcException("rejected", rejected.error().message());
            }
            if (isGroup)
                throw new BridgeRuntimeSidecarClient.SidecarRpcException("outcome_unknown", "Host has not confirmed this group decision");
            if (result instanceof ChannelResponse.Unknown)
                throw new BridgeRuntimeSidecarClient.SidecarRpcException("outcome_unknown", "Interaction outcome is unknown");
            if (result instanceof ChannelResponse.Accepted accepted && pending.runId() != null) {
                bindOperationToRun(runsById.get(pending.runId()), accepted.operationRef());
            }
            removeCard(cards, cardId, pending);
        }
    }

    private void bindOperationToRun(ActiveRun run, String operationRef) {
        if (run == null || operationRef == null || operationRef.isBlank()) return;
        synchronized (run) {
            if (!run.ended) {
                run.operationRefs.add(operationRef);
                runsByOperation.put(operationRef, run);
            }
        }
    }

    private PendingInteraction pendingCard(Map<String, PendingInteraction> cards, String cardId) {
        if (cardId == null || !cardId.matches("(que|perm)_[a-zA-Z0-9_]{12,80}")) return cards.get(cardId == null ? "" : cardId);
        var found = cards.get(cardId);
        if (found != null) return found;
        var stored = host.protocolState().get("welink-card-" + cardId).toCompletableFuture().join();
        if (stored == null) return null;
        var data = stored.value();
        long epoch = data.has("accountBindingEpoch") ? data.path("accountBindingEpoch").asLong(-1L) : config.accountBindingEpoch();
        String storedAccount = data.has("externalAccountKey") ? data.path("externalAccountKey").asText("") : accountKey();
        if (epoch != config.accountBindingEpoch() || !accountKey().equals(storedAccount)) {
            return null;
        }
        var toolSessionId = data.path("toolSessionId").asText();
        var mode = data.path("mode").asText("");
        var group = data.path("group").asText("");
        SessionRoute route;
        if ("direct".equals(mode) || group.isBlank()) {
            route = new SessionRoute(toolSessionId, data.path("domain").asText("im"), "direct",
                data.path("sessionId").asText(toolSessionId), "");
        } else {
            route = new SessionRoute(toolSessionId, data.path("domain").asText("im"), "group", group, group);
        }
        String runId = data.path("runId").asText("");
        String sendUserAccount = data.path("sendUserAccount").asText("");
        var pending = new PendingInteraction(data.path("interaction").asText(), data.path("revision").asLong(),
            toolSessionId, route, com.netlivecowork.channel.contract.json.ContentJson.decodePrompt(data.path("prompt")),
            runId.isBlank() ? null : runId, sendUserAccount.isBlank() ? null : sendUserAccount,
            epoch, storedAccount);
        var previous = cards.putIfAbsent(cardId, pending);
        return previous != null ? previous : pending;
    }

    private void saveCard(Map<String, PendingInteraction> cards, String id, PendingInteraction pending) {
        var route = pending.route();
        boolean isGroup = route != null && route.isGroup();
        var data = Json.obj()
            .put("interaction", pending.interactionRef())
            .put("revision", pending.revision())
            .put("toolSessionId", pending.toolSessionId())
            .put("mode", isGroup ? "group" : "direct")
            .put("domain", route == null ? "im" : route.domain())
            .put("accountBindingEpoch", pending.accountBindingEpoch())
            .put("externalAccountKey", pending.externalAccountKey());
        if (isGroup) {
            data.put("group", route.imGroupId());
        } else {
            data.put("sessionId", route == null ? pending.toolSessionId() : route.sessionId());
            if (pending.runId() != null && !pending.runId().isBlank()) {
                data.put("runId", pending.runId());
            }
            if (pending.sendUserAccount() != null && !pending.sendUserAccount().isBlank()) {
                data.put("sendUserAccount", pending.sendUserAccount());
            }
        }
        data.set("prompt", com.netlivecowork.channel.contract.json.ContentJson.encode(pending.prompt()));
        host.protocolState().put("welink-card-" + id, null, data).toCompletableFuture().join();
        cards.put(id, pending);
    }

    private void removeCard(Map<String, PendingInteraction> cards, String cardId, PendingInteraction pending) {
        cards.remove(cardId, pending);
        removeCardState(cardId);
    }

    private void removeCardState(String cardId) {
        try {
            var stored = host.protocolState().get("welink-card-" + cardId).toCompletableFuture().join();
            if (stored != null) {
                host.protocolState().remove("welink-card-" + cardId, stored.revision()).toCompletableFuture().join();
            }
        } catch (Exception ignored) {
            // Best-effort cleanup of completed/stale card state.
        }
    }

    private record ClearedCard(String cardId, boolean permission, PendingInteraction pending) {}

    private List<ClearedCard> findCardsForInteraction(String interactionRef) {
        if (interactionRef == null || interactionRef.isBlank()) return List.of();
        List<ClearedCard> matched = new ArrayList<>();
        findCardsFrom(pendingQuestions, interactionRef, false, matched);
        findCardsFrom(pendingPermissions, interactionRef, true, matched);
        return matched;
    }

    private void findCardsFrom(Map<String, PendingInteraction> cards, String interactionRef,
                               boolean permission, List<ClearedCard> matched) {
        cards.forEach((id, pending) -> {
            if (interactionRef.equals(pending.interactionRef())) {
                matched.add(new ClearedCard(id, permission, pending));
            }
        });
    }

    private void removeClearedCards(List<ClearedCard> cleared) {
        for (ClearedCard card : cleared) {
            removeCard(card.permission() ? pendingPermissions : pendingQuestions, card.cardId(), card.pending());
        }
    }

    private boolean hasPendingCardForRun(String runId) {
        if (runId == null || runId.isBlank()) return false;
        for (PendingInteraction pending : pendingQuestions.values()) {
            if (runId.equals(pending.runId())) return true;
        }
        for (PendingInteraction pending : pendingPermissions.values()) {
            if (runId.equals(pending.runId())) return true;
        }
        return false;
    }

    private static String interactionTerminalRef(EventPayload payload) {
        if (payload instanceof EventPayload.InteractionResolved r) return r.interactionRef();
        if (payload instanceof EventPayload.InteractionCancelled c) return c.interactionRef();
        if (payload instanceof EventPayload.InteractionExpired e) return e.interactionRef();
        return null;
    }

    private static String interactionTerminalKind(EventPayload payload) {
        if (payload instanceof EventPayload.InteractionCancelled) return "cancelled";
        if (payload instanceof EventPayload.InteractionExpired) return "expired";
        return "resolved";
    }

    private void appendClearedInteractionFacts(ArrayNode facts, List<ClearedCard> cleared, EventPayload payload,
                                               ActiveRun run, String sourceContext,
                                               String quoteId, String atUser, ChannelLocale locale) {
        String reasonKind = interactionTerminalKind(payload);
        boolean noticedQuestion = false;
        for (ClearedCard card : cleared) {
            if (card.permission()) {
                String reply = (payload instanceof EventPayload.InteractionResolved resolved
                        && resolved.outcome() == EventPayload.Outcome.APPROVED)
                    ? "once" : "reject";
                ObjectNode permReply = Json.obj()
                    .put("type", "permission.reply")
                    .put("permissionId", card.cardId())
                    .put("response", reply);
                if (card.pending().prompt() instanceof InteractionPrompt.Approval appr
                        && appr.operation() != null && appr.operation().name() != null
                        && !appr.operation().name().isBlank()) {
                    permReply.put("permType", appr.operation().name());
                }
                facts.add(permReply);
            } else if (!noticedQuestion) {
                noticedQuestion = true;
                String notice = ChannelMessages.interactionClosedElsewhere(locale, true, reasonKind);
                if (run == null && sourceContext != null && !sourceContext.isBlank()) {
                    notice = sourceContext + "\n" + notice;
                }
                if (run != null) {
                    appendRunText(facts, run, notice);
                } else {
                    appendOutboundTextMessageFacts(facts, notice, quoteId, atUser);
                }
            }
        }
    }

    private JsonNode handleCloseSession(JsonNode data) {
        String toolSessionId = data.path("toolSessionId").asText("");
        if (!toolSessionId.isBlank()) {
            sessionRoutes.remove(toolSessionId);
            for (ActiveRun run : runsById.values()) {
                if (toolSessionId.equals(run.toolSessionId) && run.group) closeGroupRun(run);
            }
        }
        return Json.obj().put("applied", true);
    }

    private JsonNode handleAbortSession(JsonNode data) {
        JsonNode runIds = data.path("runIds");
        if (runIds.isArray()) {
            for (JsonNode n : runIds) {
                String runId = n.asText("");
                ActiveRun run = runsById.get(runId);
                if (run != null) {
                    if (run.group) closeGroupRun(run);
                    else closeRun(run);
                }
            }
        }
        return Json.obj().put("applied", true);
    }

    private void closeGroupRun(ActiveRun run) {
        closeRun(run);
        host.ingress().closeWeLinkRun(run.runId, run.toolSessionId).toCompletableFuture().join();
    }

    private void closeRun(ActiveRun run) {
        synchronized (run) {
            run.ended = true;
            runsById.remove(run.runId, run);
            if (run.operationRef != null) {
                runsByOperation.remove(run.operationRef, run);
                closedOperations.add(run.operationRef);
            }
            for (String op : run.operationRefs) {
                runsByOperation.remove(op, run);
                closedOperations.add(op);
            }
            run.operationRefs.clear();
        }
    }

    // ---------------------------------------------------------------- DeliveryPort

    @Override
    public CompletionStage<DeliveryReceipt> deliver(ChannelDelivery delivery, DeliveryAttempt attempt) {
        if (!active || stopped) {
            return CompletableFuture.completedFuture(new DeliveryReceipt.Failed(
                delivery.deliveryId(), ChannelError.of(ChannelErrorCode.UNAVAILABLE, "WeLink adapter is not active")));
        }
        return host.destinations().resolve(delivery.routing().destinationRef(), delivery.routing().destinationRevision())
            .thenCompose(dest -> deliverResolved(delivery, dest, attempt));
    }

    private CompletionStage<DeliveryReceipt> deliverResolved(ChannelDelivery delivery, ResolvedDestination dest,
                                                             DeliveryAttempt attempt) {
        JsonNode proto = dest.protocolData() == null ? Json.obj() : dest.protocolData();
        String groupId = proto.path("imGroupId").asText("");
        boolean groupDestination = !groupId.isBlank() || "group".equalsIgnoreCase(proto.path("businessSessionType").asText());
        String toolSessionId = proto.path("toolSessionId").asText("");
        if (toolSessionId.isBlank() && !groupDestination) {
            String userAccount = proto.path("sendUserAccount").asText("");
            if (!userAccount.isBlank()) {
                toolSessionId = latestDirectToolSessionByUser.getOrDefault(userAccount, "");
            }
        }
        if (toolSessionId.isBlank()) {
            toolSessionId = "ses_" + dest.destinationRef();
        }
        ChannelDelivery.Notification notice = delivery.presentation().notification();
        if (notice != null && !"request_reply".equals(notice.origin())) {
            if (groupDestination) return groupRunUnavailable(delivery);
            return deliverProactiveOutbound(delivery, toolSessionId, proto, attempt);
        }
        String operationRef = delivery.packet().context().operationRef();
        String taskRef = delivery.packet().context().taskRef();
        ActiveRun run;
        if (operationRef != null) {
            run = runsByOperation.get(operationRef);
            if (run == null && isIngressPending(toolSessionId, groupId)) {
                // L2 can dispatch and enqueue a reply before submit returns its operationRef.
                return CompletableFuture.completedFuture(new DeliveryReceipt.Failed(delivery.deliveryId(),
                    ChannelErrorCode.UNAVAILABLE.error("Waiting for the WeLink request to be accepted")));
            }
            if (run == null) run = runsByOperation.get(operationRef);
        } else {
            run = !groupDestination && taskRef != null ? findRunForTask(toolSessionId, taskRef) : null;
        }
        if (run != null && !run.ended && run.group == groupDestination
            && (groupDestination ? groupId.equals(run.route.imGroupId()) : run.toolSessionId.equals(toolSessionId))) {
            return deliverIntoActiveRun(delivery, run, attempt);
        }
        if (groupDestination) return groupRunUnavailable(delivery);
        if (notice != null && "request_reply".equals(notice.origin())
            && isRedundantRequestReplyTerminal(delivery.packet().payload(), operationRef)) {
            return CompletableFuture.completedFuture(
                new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-noop-" + delivery.deliveryId()));
        }
        return deliverProactiveOutbound(delivery, toolSessionId, proto, attempt);
    }

    private boolean isRedundantRequestReplyTerminal(EventPayload payload, String operationRef) {
        boolean closed = operationRef != null && closedOperations.contains(operationRef);
        if (payload instanceof EventPayload.TaskCompleted completed) {
            return closed || completed.completion() == null;
        }
        if (payload instanceof EventPayload.TaskCancelled cancelled) {
            return closed || cancelled.completion() == null;
        }
        if (payload instanceof EventPayload.TaskFailed) {
            return closed;
        }
        if (payload instanceof EventPayload.TaskWaiting waiting) {
            return closed || waiting.completion() == null;
        }
        return false;
    }

    private CompletionStage<DeliveryReceipt> groupRunUnavailable(ChannelDelivery delivery) {
        return CompletableFuture.completedFuture(new DeliveryReceipt.Unknown(delivery.deliveryId(),
            ChannelErrorCode.OUTCOME_UNKNOWN.error("The original WeLink group run is unavailable")));
    }

    private ActiveRun findRunForTask(String toolSessionId, String taskRef) {
        // Follow-ups can share a task; an ambiguous task reference cannot identify a request run.
        List<ActiveRun> matches = runsById.values().stream()
            .filter(run -> !run.ended && toolSessionId.equals(run.toolSessionId) && taskRef.equals(run.taskRef))
            .limit(2).toList();
        return matches.size() == 1 ? matches.getFirst() : null;
    }

    private boolean isIngressPending(String toolSessionId, String groupId) {
        return runsById.values().stream()
            .anyMatch(run -> !run.ended && run.operationRef == null && (run.group
                ? !groupId.isBlank() && groupId.equals(run.route.imGroupId()) : run.toolSessionId.equals(toolSessionId)));
    }

    private CompletionStage<DeliveryReceipt> deliverIntoActiveRun(ChannelDelivery delivery, ActiveRun run,
                                                                  DeliveryAttempt attempt) {
        EventPayload payload = delivery.packet().payload();
        ArrayNode facts = Json.arr();
        ObjectNode endNode = null;
        boolean includesText = false;
        List<ClearedCard> clearedTerminalCards = List.of();

        if (payload instanceof EventPayload.MessageReady ready) {
            String text = appendSourcesText(renderText(ready.message().content()), ready.message().sources(),
                resolveLocale(run.sendUserAccount), 10, delivery.deliveryId());
            if (!text.isBlank()) {
                appendRunText(facts, run, text);
                includesText = true;
            }
        } else if (payload instanceof EventPayload.TaskProgress progress) {
            if (progress.summary() != null && !progress.summary().isBlank()) {
                String msgId = nextMsgId();
                String partId = nextPartId();
                facts.add(Json.obj().put("type", "message.start").put("messageId", msgId));
                facts.add(Json.obj().put("type", "thinking.done").put("messageId", msgId)
                    .put("partId", partId).put("content", progress.summary()));
                facts.add(Json.obj().put("type", "message.done").put("messageId", msgId));
            }
        } else if (payload instanceof EventPayload.InteractionRequired req) {
            String sourceLabel = delivery.presentation() == null ? null : delivery.presentation().sourceLabel();
            appendInteractionFacts(facts, req.payload(), run.toolSessionId, run.route, run.runId,
                sourceLabel, run.sendUserAccount, resolveLocale(run.sendUserAccount));
        } else if (payload instanceof EventPayload.InteractionResolved
                || payload instanceof EventPayload.InteractionCancelled
                || payload instanceof EventPayload.InteractionExpired) {
            clearedTerminalCards = findCardsForInteraction(interactionTerminalRef(payload));
            if (clearedTerminalCards.isEmpty()) {
                return CompletableFuture.completedFuture(
                    new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-noop-" + delivery.deliveryId()));
            }
            // System sync notices do not count as assistant reply text (must not flip run.emittedText).
            appendClearedInteractionFacts(facts, clearedTerminalCards, payload, run, null, null, null,
                resolveLocale(run.sendUserAccount));
        } else if (payload instanceof EventPayload.TaskCompleted completed) {
            if (!run.emittedText && completed.completion() != null) {
                String fallback = appendSourcesText(completed.completion().result(), completed.completion().sources(),
                    resolveLocale(run.sendUserAccount), 10, delivery.deliveryId());
                if (!fallback.isBlank()) {
                    appendRunText(facts, run, fallback);
                    includesText = true;
                }
            }
            endNode = Json.obj().put("outcome", "completed");
        } else if (payload instanceof EventPayload.TaskFailed failed) {
            ChannelLocale locale = resolveLocale(run.sendUserAccount);
            String errMsg = failed.error() == null ? null : failed.error().message();
            appendRunText(facts, run, ChannelMessages.taskFailed(locale, errMsg));
            endNode = Json.obj().put("outcome", "failed")
                .set("error", Json.obj().put("code", "internal_error")
                    .put("message", errMsg == null || errMsg.isBlank() ? ChannelMessages.taskFailed(locale, null) : errMsg));
        } else if (payload instanceof EventPayload.TaskCancelled cancelled) {
            endNode = Json.obj().put("outcome", "aborted");
        } else if (payload instanceof EventPayload.TaskWaiting waiting) {
            if ("interaction_required".equals(waiting.reason()) && run.emittedText && !hasPendingCardForRun(run.runId)) {
                // Conversational pause (verdict=waiting with text reply and no interactive card):
                // close this run so subsequent chat messages and slash commands do not deadlock in RunOutputQueue.
                endNode = Json.obj().put("outcome", "completed");
            } else {
                return CompletableFuture.completedFuture(
                    new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-noop-" + delivery.deliveryId()));
            }
        } else {
            // TaskStarted etc.: acknowledge without extra noise
            return CompletableFuture.completedFuture(
                new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-noop-" + delivery.deliveryId()));
        }

        if (facts.isEmpty() && endNode == null) {
            return CompletableFuture.completedFuture(
                new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-skip-" + delivery.deliveryId()));
        }

        ObjectNode pushReq = Json.obj()
            .put("runId", run.runId)
            .put("seq", run.seq.incrementAndGet());
        pushReq.set("facts", facts);
        if (endNode != null) {
            pushReq.set("end", endNode);
        }

        boolean terminal = endNode != null;
        boolean sentText = includesText;
        final List<ClearedCard> cardsToClear = clearedTerminalCards;
        return sidecar.request("run.push", pushReq, Math.max(attempt.timeoutMs(), 10_000))
            .handle((res, err) -> {
                if (err == null) {
                    removeClearedCards(cardsToClear);
                    if (sentText) run.emittedText = true;
                    if (terminal) closeRun(run);
                    return (DeliveryReceipt) new DeliveryReceipt.Accepted(delivery.deliveryId(),
                        "wl-run-" + run.runId + "-" + pushReq.path("seq").asLong());
                }
                Throwable cause = unwrap(err);
                if (cause instanceof BridgeRuntimeSidecarClient.SidecarRpcException sre
                        && "run_not_found".equals(sre.rpcCode())) {
                    closeRun(run);
                    if (run.group) return new DeliveryReceipt.Unknown(delivery.deliveryId(),
                        ChannelErrorCode.OUTCOME_UNKNOWN.error("The original WeLink group run has closed"));
                    removeClearedCards(cardsToClear);
                    return new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-closed-" + run.runId);
                }
                if (run.group) return new DeliveryReceipt.Unknown(delivery.deliveryId(),
                    ChannelErrorCode.OUTCOME_UNKNOWN.error("The original WeLink group delivery was not confirmed"));
                return new DeliveryReceipt.Failed(delivery.deliveryId(),
                    ChannelError.of(ChannelErrorCode.UNAVAILABLE, cause.getMessage()));
            });
    }

    private CompletionStage<DeliveryReceipt> deliverProactiveOutbound(ChannelDelivery delivery, String toolSessionId,
                                                                      JsonNode proto, DeliveryAttempt attempt) {
        if (delivery.packet().payload() instanceof EventPayload.TaskProgress
                || delivery.packet().payload() instanceof EventPayload.TaskStarted
                || (delivery.packet().payload() instanceof EventPayload.TaskWaiting
                    && delivery.completionReceipt() == null)) {
            return CompletableFuture.completedFuture(
                new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-out-progress-" + delivery.deliveryId()));
        }
        List<ClearedCard> clearedTerminalCards = List.of();
        if (delivery.packet().payload() instanceof EventPayload.InteractionResolved
                || delivery.packet().payload() instanceof EventPayload.InteractionCancelled
                || delivery.packet().payload() instanceof EventPayload.InteractionExpired) {
            clearedTerminalCards = findCardsForInteraction(interactionTerminalRef(delivery.packet().payload()));
            if (clearedTerminalCards.isEmpty()) {
                return CompletableFuture.completedFuture(
                    new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-out-noop-" + delivery.deliveryId()));
            }
        }
        ArrayNode facts = Json.arr();
        ChannelDelivery.CompletionReceipt receipt = delivery.completionReceipt();
        String businessType = proto.path("businessSessionType").asText("direct");
        boolean isGroup = "group".equalsIgnoreCase(businessType) || !proto.path("imGroupId").asText("").isBlank();
        String quoteId = isGroup ? proto.path("businessMessageId").asText(null) : null;
        String atUser = isGroup ? proto.path("sendUserAccount").asText(null) : null;
        String userAccount = proto.path("sendUserAccount").asText("");
        ChannelLocale locale = resolveLocale(userAccount);

        if (receipt != null) {
            cacheSourceLabels(userAccount, delivery.packet().context().targetRef(), delivery.presentation());
            StringBuilder sb = new StringBuilder();
            sb.append(ChannelMessages.proactiveReceiptHeader(locale, receipt.location(), receipt.hostLabel(),
                receipt.workspaceLabel(), receipt.sessionLabel(),
                receipt.taskScopeLabel(locale), receipt.statusLabel(locale)));
            if (receipt.result() != null && !receipt.result().isBlank()) {
                sb.append("\n").append(receipt.result());
            }
            String sourcesBlock = formatSourcesBlock(receipt.sources(), locale, 5, delivery.deliveryId());
            if (!sourcesBlock.isEmpty()) {
                sb.append("\n\n").append(sourcesBlock);
            }
            if (!isGroup && ("session_subscription".equals(receipt.origin())
                    || "task_subscription".equals(receipt.origin()))) {
                boolean alreadySelected = isSelectedTarget(userAccount, receipt.targetRef());
                sb.append("\n\n").append(ChannelMessages.switchHint(locale, alreadySelected));
            }
            appendOutboundTextMessageFacts(facts, sb.toString(), quoteId, atUser);
        } else if (delivery.packet().payload() instanceof EventPayload.MessageReady ready) {
            String text = appendSourcesText(renderText(ready.message().content()), ready.message().sources(),
                locale, 10, delivery.deliveryId());
            if (!text.isBlank()) appendOutboundTextMessageFacts(facts, text, quoteId, atUser);
        } else if (delivery.packet().payload() instanceof EventPayload.InteractionRequired req) {
            cacheSourceLabels(userAccount, delivery.packet().context().targetRef(), delivery.presentation());
            String sourceContext = interactionSourceContext(delivery.presentation(), locale);
            appendInteractionFacts(facts, req.payload(), toolSessionId, parseProtocolRoute(toolSessionId, proto),
                null, sourceContext, userAccount, locale);
        } else if (!clearedTerminalCards.isEmpty()) {
            String sourceContext = interactionSourceContext(delivery.presentation(), locale);
            appendClearedInteractionFacts(facts, clearedTerminalCards, delivery.packet().payload(), null,
                sourceContext, quoteId, atUser, locale);
        } else {
            String fallback = PlainTextRenderer.body(delivery, locale);
            if (fallback != null && !fallback.isBlank()) {
                appendOutboundTextMessageFacts(facts, fallback, quoteId, atUser);
            }
        }

        if (facts.isEmpty()) {
            return CompletableFuture.completedFuture(
                new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-out-empty-" + delivery.deliveryId()));
        }

        String outRunId = "run_" + UUID.randomUUID();
        ObjectNode outReq = Json.obj()
            .put("toolSessionId", toolSessionId)
            .put("runId", outRunId)
            .put("trigger", receipt != null ? "scheduled" : "system");
        outReq.set("facts", facts);

        String domain = proto.path("businessSessionDomain").asText("im");
        String businessId = isGroup
            ? proto.path("imGroupId").asText(proto.path("businessSessionId").asText(""))
            : proto.path("sendUserAccount").asText(proto.path("businessSessionId").asText(""));
        if (!businessId.isBlank()) {
            outReq.putObject("businessPush")
                .put("businessSessionDomain", domain)
                .put("businessType", isGroup ? "group" : "direct")
                .put("businessId", businessId);
        }

        final List<ClearedCard> cardsToClear = clearedTerminalCards;
        return sidecar.request("outbound.emit", outReq, Math.max(attempt.timeoutMs(), 10_000))
            .handle((res, err) -> {
                if (err == null) {
                    removeClearedCards(cardsToClear);
                    return (DeliveryReceipt) new DeliveryReceipt.Accepted(delivery.deliveryId(), "wl-out-" + outRunId);
                }
                Throwable cause = unwrap(err);
                return new DeliveryReceipt.Failed(delivery.deliveryId(),
                    ChannelError.of(ChannelErrorCode.UNAVAILABLE, cause.getMessage()));
            });
    }

    /** 供控制面直接触发主动推送（走 SDK emitOutboundRun + businessPush）。 */
    public CompletionStage<JsonNode> emitProactiveText(String toolSessionId, String businessType, String businessId,
                                                       String text, List<String> atList, String quoteMessageId) {
        if (!active || stopped) {
            return CompletableFuture.failedFuture(new ChannelContractException(
                ChannelErrorCode.UNAVAILABLE, "WeLink adapter is not active"));
        }
        SessionRoute knownRoute = toolSessionId == null ? null : sessionRoutes.get(toolSessionId);
        if ("group".equalsIgnoreCase(businessType) || (knownRoute != null && knownRoute.isGroup())) {
            return CompletableFuture.failedFuture(new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "Proactive WeLink group delivery is unavailable"));
        }
        String tsId = knownRoute == null ? "ses_" + UUID.randomUUID() : toolSessionId;
        String runId = "run_" + UUID.randomUUID();
        ArrayNode facts = Json.arr();
        appendSegmentedTextFacts(facts, text == null ? "" : text, quoteMessageId, atList, false);

        ObjectNode req = Json.obj()
            .put("toolSessionId", tsId)
            .put("runId", runId)
            .put("trigger", "system");
        req.set("facts", facts);
        if (businessId != null && !businessId.isBlank()) {
            req.putObject("businessPush")
                .put("businessSessionDomain", "im")
                .put("businessType", "direct")
                .put("businessId", businessId);
        }
        return sidecar.request("outbound.emit", req, 15_000)
            .thenApply(r -> (JsonNode) Json.obj().put("toolSessionId", tsId).put("runId", runId));
    }

    /** 仅在 L2 已校验群聊授权与披露状态后，按 bridge-runtime-sdk §5.13 emitOutboundRun(businessPush) 发送群主动推送。 */
    public CompletionStage<JsonNode> emitGroupProactiveText(String groupId, String text,
                                                            List<String> atList, String quoteMessageId) {
        if (!active || stopped) {
            return CompletableFuture.failedFuture(new ChannelContractException(
                ChannelErrorCode.UNAVAILABLE, "WeLink adapter is not active"));
        }
        if (!isGroupChatEnabled()) {
            return CompletableFuture.failedFuture(new ChannelContractException(
                ChannelErrorCode.PERMISSION_DENIED, "WeLink group chat is disabled for this entry"));
        }
        if (groupId == null || groupId.isBlank() || text == null || text.isBlank()) {
            return CompletableFuture.failedFuture(new ChannelContractException(
                ChannelErrorCode.INVALID_ARGUMENT, "groupId and content are required"));
        }
        String tsId = sessionRoutes.values().stream()
            .filter(r -> r.isGroup() && groupId.equals(r.effectiveBusinessId("")))
            .map(SessionRoute::toolSessionId)
            .findFirst()
            .orElse("ses_" + UUID.randomUUID());
        String runId = "run_" + UUID.randomUUID();
        ArrayNode facts = Json.arr();
        String msgId = nextMsgId();
        String partId = nextPartId();
        facts.add(Json.obj().put("type", "message.start").put("messageId", msgId));
        ObjectNode textDone = Json.obj()
            .put("type", "text.done")
            .put("messageId", msgId)
            .put("partId", partId)
            .put("content", text);
        ObjectNode bizExt = buildUpstreamBizExt(quoteMessageId, atList);
        if (bizExt != null) {
            textDone.putObject("extParameters").set("businessExtParam", bizExt);
        }
        facts.add(textDone);
        facts.add(Json.obj().put("type", "message.done").put("messageId", msgId));

        ObjectNode req = Json.obj()
            .put("toolSessionId", tsId)
            .put("runId", runId)
            .put("trigger", "system");
        req.set("facts", facts);
        req.putObject("businessPush")
            .put("businessSessionDomain", "im")
            .put("businessType", "group")
            .put("businessId", groupId);
        return sidecar.request("outbound.emit", req, 15_000)
            .thenApply(r -> (JsonNode) Json.obj().put("toolSessionId", tsId).put("runId", runId));
    }

    // ---------------------------------------------------------------- Helpers

    private CompletableFuture<Void> startSidecarRuntime(Credentials creds, long timeoutMs) {
        ensureSidecarStarted();
        JsonNode settings = config.settings();
        String env = settings.path(BridgeRuntimeAdapterFactory.SETTING_ENV).asText("prod");
        String gatewayUrl = settings.path(BridgeRuntimeAdapterFactory.SETTING_GATEWAY_URL).asText("");
        String channel = settings.path(BridgeRuntimeAdapterFactory.SETTING_CHANNEL).asText("NetLIVE Cowork");
        String toolVersion = settings.path(BridgeRuntimeAdapterFactory.SETTING_TOOL_VERSION).asText("1.0.0");
        String pluginVersion = settings.path(BridgeRuntimeAdapterFactory.SETTING_PLUGIN_VERSION).asText("");
        String runPolicy = settings.path(BridgeRuntimeAdapterFactory.SETTING_REQUEST_RUN_POLICY).asText("reject");

        ObjectNode payload = Json.obj()
            .put("env", env)
            .put("ak", creds.ak())
            .put("sk", creds.sk())
            .put("channel", channel)
            .put("toolVersion", toolVersion)
            .put("requestRunPolicy", runPolicy);
        if (!gatewayUrl.isBlank()) payload.put("gatewayUrl", gatewayUrl);
        if (!pluginVersion.isBlank()) payload.put("pluginVersion", pluginVersion);

        return sidecar.request("runtime.start", payload, Math.max(timeoutMs, 15_000))
            .thenAccept(res -> this.lastRuntimeState = "ready")
            .exceptionallyCompose(err -> {
                Throwable cause = unwrap(err);
                if (cause instanceof BridgeRuntimeSidecarClient.SidecarRpcException sre
                        && "already_started".equals(sre.rpcCode())) {
                    return CompletableFuture.completedFuture(null);
                }
                return CompletableFuture.failedFuture(cause);
            });
    }

    private void ensureSidecarStarted() {
        if (!sidecar.isRunning()) {
            sidecar.start();
        }
    }

    private Credentials loadStoredCredentials() {
        try {
            SecretValue sv = host.secrets().read(BridgeRuntimeAdapterFactory.SECRET_CREDENTIALS)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (sv == null || sv.value() == null || sv.value().isBlank()) return null;
            JsonNode n = Json.read(sv.value());
            String ak = n.path("ak").asText("");
            String sk = n.path("sk").asText("");
            if (ak.isBlank() || sk.isBlank()) return null;
            return new Credentials(ak, sk, n.path("assistantAccount").asText(""), n.path("assistantName").asText(""));
        } catch (Exception e) {
            return null;
        }
    }

    private void persistCredentials(Credentials creds) {
        try {
            long expectedRev = 0L;
            try {
                SecretValue existing = host.secrets().read(BridgeRuntimeAdapterFactory.SECRET_CREDENTIALS)
                    .toCompletableFuture().get(5, TimeUnit.SECONDS);
                if (existing != null) expectedRev = existing.revision();
            } catch (Exception ignored) {
                expectedRev = 0L;
            }
            ObjectNode payload = Json.obj()
                .put("ak", creds.ak())
                .put("sk", creds.sk())
                .put("assistantAccount", creds.assistantAccount() == null ? "" : creds.assistantAccount())
                .put("assistantName", creds.assistantName() == null ? "" : creds.assistantName());
            host.secrets().replace(BridgeRuntimeAdapterFactory.SECRET_CREDENTIALS, expectedRev, Json.write(payload))
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("Failed to persist WeLink credentials for entry {} (continuing with in-memory credentials): {}",
                entryRef(), e.getMessage());
        }
    }

    private String accountKey() {
        String expected = config.expectedExternalAccountKey();
        return (expected != null && !expected.isBlank()) ? expected : ("welink:" + config.entryRef());
    }

    private boolean isGroupChatEnabled() {
        return config.settings().path(BridgeRuntimeAdapterFactory.SETTING_GROUP_CHAT_ENABLED).asBoolean(false);
    }

    private SessionRoute mergeRoute(String toolSessionId, JsonNode ext) {
        SessionRoute parsed = parseSessionRoute(toolSessionId, ext);
        return sessionRoutes.compute(toolSessionId, (key, existing) -> {
            if (existing == null) return parsed;
            if (!existing.imGroupId().isBlank() && !parsed.imGroupId().isBlank()
                && !existing.imGroupId().equals(parsed.imGroupId())) {
                throw new BridgeRuntimeSidecarClient.SidecarRpcException("invalid_input", "WeLink group routing changed");
            }
            return new SessionRoute(toolSessionId, parsed.domain(),
                ext.path("platformExtParam").path("businessSessionType").asText("").isBlank()
                    && parsed.imGroupId().isBlank() ? existing.sessionType() : parsed.sessionType(),
                parsed.sessionId().isBlank() ? existing.sessionId() : parsed.sessionId(),
                parsed.imGroupId().isBlank() ? existing.imGroupId() : parsed.imGroupId());
        });
    }

    private static SessionRoute parseSessionRoute(String toolSessionId, JsonNode ext) {
        JsonNode platform = ext == null ? Json.obj() : ext.path("platformExtParam");
        JsonNode biz = ext == null ? Json.obj() : ext.path("businessExtParam");
        String domain = platform.path("businessSessionDomain").asText("im");
        String type = platform.path("businessSessionType").asText("");
        String sessionId = platform.path("businessSessionId").asText("");
        String imGroupId = biz.path("imGroupId").asText("");
        if (type.isBlank() && !imGroupId.isBlank()) {
            type = "group";
        }
        if (type.isBlank()) {
            type = "direct";
        }
        return new SessionRoute(toolSessionId, domain, type, sessionId, imGroupId);
    }

    private static SessionRoute parseProtocolRoute(String toolSessionId, JsonNode proto) {
        return new SessionRoute(
            toolSessionId,
            proto.path("businessSessionDomain").asText("im"),
            proto.path("businessSessionType").asText("direct"),
            proto.path("businessSessionId").asText(""),
            proto.path("imGroupId").asText("")
        );
    }

    private static ObjectNode buildProtocolData(SessionRoute route, String businessMessageId, String sendUserAccount) {
        ObjectNode node = Json.obj();
        if (route != null) {
            node.put("toolSessionId", route.toolSessionId());
            node.put("businessSessionDomain", route.domain());
            node.put("businessSessionType", route.sessionType());
            if (!route.sessionId().isBlank()) node.put("businessSessionId", route.sessionId());
            if (!route.imGroupId().isBlank()) node.put("imGroupId", route.imGroupId());
        }
        if (businessMessageId != null && !businessMessageId.isBlank()) {
            node.put("businessMessageId", businessMessageId);
        }
        if (sendUserAccount != null && !sendUserAccount.isBlank()) {
            node.put("sendUserAccount", sendUserAccount);
        }
        return node;
    }

    private static ObjectNode groupDestinationData(String groupId) {
        return Json.obj().put("businessSessionDomain", "im").put("businessSessionType", "group").put("imGroupId", groupId);
    }

    private boolean mentionsAssistant(JsonNode context, JsonNode businessExt) {
        String assistant = context.path("assistantAccount").asText("");
        if (assistant.isBlank() && cachedCredentials != null && cachedCredentials.assistantAccount() != null) {
            assistant = cachedCredentials.assistantAccount();
        }
        JsonNode mentions = businessExt.path("atList");
        if (assistant.isBlank() || !mentions.isArray()) return false;
        for (JsonNode mention : mentions) {
            if (assistant.equals(mention.textValue())) return true;
        }
        return false;
    }

    private static String stripLeadingMentions(String text) {
        String cur = text == null ? "" : text.replace('\u2005', ' ').trim();
        while (cur.startsWith("@")) {
            int space = cur.indexOf(' ');
            if (space < 0) return "";
            cur = cur.substring(space + 1).trim();
        }
        return cur;
    }

    private static String enrichGroupPromptWithHistory(String userText, JsonNode chatHistory) {
        if (chatHistory == null || !chatHistory.isArray() || chatHistory.isEmpty()) {
            return userText;
        }
        int total = chatHistory.size();
        int start = Math.max(0, total - 10);
        StringBuilder history = new StringBuilder();
        int count = 0;
        for (int i = start; i < total; i++) {
            JsonNode item = chatHistory.get(i);
            String content = item.path("content").asText("").trim();
            if (content.isEmpty()) continue;
            String sender = item.path("senderName").asText("").trim();
            if (sender.isEmpty()) sender = item.path("senderAccount").asText("").trim();
            if (sender.isEmpty()) sender = "成员";
            if (content.length() > 300) content = content.substring(0, 300) + "...";
            String line = "- " + sender + ": " + content + "\n";
            if (history.length() + line.length() > 2000) break;
            history.append(line);
            count++;
        }
        if (count == 0) return userText;
        return "[群聊最近上下文]\n" + history + "\n[当前消息]\n" + userText;
    }

    private void appendRunText(ArrayNode facts, ActiveRun run, String text) {
        String quoteId = run.group ? run.businessMessageId : null;
        String atUser = run.group ? run.sendUserAccount : null;
        appendTextMessageFacts(facts, text, quoteId, atUser);
    }

    private int textSegmentByteLimit() {
        return Math.max(4, config.settings().path(BridgeRuntimeAdapterFactory.SETTING_GROUP_TEXT_SEGMENT_BYTES)
            .asInt(BridgeRuntimeAdapterFactory.DEFAULT_GROUP_TEXT_SEGMENT_BYTES));
    }

    private static int utf8Width(int codePoint) {
        if (codePoint <= 0x7f) return 1;
        if (codePoint <= 0x7ff) return 2;
        return codePoint <= 0xffff ? 3 : 4;
    }

    private void appendTextMessageFacts(ArrayNode facts, String text, String quoteMessageId, String atUser) {
        appendTextMessageFacts(facts, text, quoteMessageId, atUser, false);
    }

    private void appendOutboundTextMessageFacts(ArrayNode facts, String text, String quoteMessageId, String atUser) {
        appendTextMessageFacts(facts, text, quoteMessageId, atUser, true);
    }

    private void appendTextMessageFacts(ArrayNode facts, String text, String quoteMessageId, String atUser,
                                        boolean activePush) {
        List<String> atList = (atUser != null && !atUser.isBlank()) ? List.of(atUser) : List.of();
        appendSegmentedTextFacts(facts, text, quoteMessageId, atList, activePush);
    }

    private void appendSegmentedTextFacts(ArrayNode facts, String text, String quoteMessageId,
                                          List<String> atList, boolean activePush) {
        if (text == null || text.isEmpty()) {
            appendSingleTextMessageFacts(facts, "", quoteMessageId, atList, activePush);
            return;
        }
        int limit = textSegmentByteLimit();
        int start = 0;
        int bytes = 0;
        int lastNewlineEnd = -1;
        int bytesAfterNewline = 0;
        for (int index = 0; index < text.length();) {
            int codePoint = text.codePointAt(index);
            int width = utf8Width(codePoint);
            if (bytes > limit - width) {
                if (lastNewlineEnd > start) {
                    appendSingleTextMessageFacts(facts, text.substring(start, lastNewlineEnd),
                        quoteMessageId, atList, activePush);
                    start = lastNewlineEnd;
                    bytes = bytesAfterNewline;
                    lastNewlineEnd = -1;
                    bytesAfterNewline = 0;
                    if (bytes > limit - width) {
                        appendSingleTextMessageFacts(facts, text.substring(start, index),
                            quoteMessageId, atList, activePush);
                        start = index;
                        bytes = 0;
                    }
                } else {
                    appendSingleTextMessageFacts(facts, text.substring(start, index),
                        quoteMessageId, atList, activePush);
                    start = index;
                    bytes = 0;
                }
            }
            bytes += width;
            index += Character.charCount(codePoint);
            if (codePoint == '\n') {
                lastNewlineEnd = index;
                bytesAfterNewline = 0;
            } else if (lastNewlineEnd > start) {
                bytesAfterNewline += width;
            }
        }
        if (start < text.length()) {
            appendSingleTextMessageFacts(facts, text.substring(start), quoteMessageId, atList, activePush);
        }
    }

    private void appendSingleTextMessageFacts(ArrayNode facts, String text, String quoteMessageId,
                                              List<String> atList, boolean activePush) {
        String msgId = nextMsgId();
        String partId = nextPartId();
        facts.add(Json.obj().put("type", "message.start").put("messageId", msgId));
        ObjectNode textDone = Json.obj()
            .put("type", "text.done")
            .put("messageId", msgId)
            .put("partId", partId)
            .put("content", text);
        ObjectNode bizExt = buildUpstreamBizExt(quoteMessageId, atList);
        if (activePush) {
            if (bizExt == null) bizExt = Json.obj();
            bizExt.put("messageType", "TEXT_MSG");
        }
        if (bizExt != null) {
            textDone.putObject("extParameters").set("businessExtParam", bizExt);
        }
        facts.add(textDone);
        facts.add(Json.obj().put("type", "message.done").put("messageId", msgId));
    }

    private void appendInteractionFacts(ArrayNode facts,
                                        com.netlivecowork.channel.contract.InteractionRequiredPayload req,
                                        String toolSessionId, SessionRoute route, String runId,
                                        String sourceLabel, String sendUserAccount, ChannelLocale locale) {
        InteractionPrompt prompt = req.prompt();
        String owner = (sendUserAccount == null || sendUserAccount.isBlank()) ? null : sendUserAccount;
        if (prompt instanceof InteractionPrompt.Questions qPrompt) {
            String msgId = nextMsgId();
            String partId = nextPartId();
            String questionId = "que_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            saveCard(pendingQuestions, questionId,
                new PendingInteraction(req.interactionRef(), req.revision(), toolSessionId, route, qPrompt, runId,
                    owner, config.accountBindingEpoch(), accountKey()));

            facts.add(Json.obj().put("type", "message.start").put("messageId", msgId));
            ObjectNode ask = Json.obj()
                .put("type", "question.ask")
                .put("messageId", msgId)
                .put("partId", partId)
                .put("questionId", questionId);
            ArrayNode questionsArr = ask.putArray("questions");
            boolean prependSource = runId == null && sourceLabel != null && !sourceLabel.isBlank();
            for (int i = 0; i < qPrompt.questions().size(); i++) {
                QuestionItem item = qPrompt.questions().get(i);
                String qText = renderText(item.content());
                if (prependSource && i == 0) {
                    qText = sourceLabel + "\n" + qText;
                }
                ObjectNode qObj = Json.obj().put("question", qText);
                if (item.input() instanceof QuestionItem.Input.ChoiceInput choice) {
                    qObj.put("multiSelect", choice.multiple());
                    ArrayNode opts = qObj.putArray("options");
                    for (QuestionItem.ChoiceOption opt : choice.options()) {
                        ObjectNode o = Json.obj().put("label", opt.label());
                        if (opt.description() != null) o.put("description", opt.description());
                        opts.add(o);
                    }
                }
                questionsArr.add(qObj);
            }
            facts.add(ask);
            facts.add(Json.obj().put("type", "message.done").put("messageId", msgId));
        } else if (prompt instanceof InteractionPrompt.Approval approval) {
            boolean allowApprove = approval.allowedResponses() == null
                || approval.allowedResponses().contains(InteractionPrompt.AllowedResponse.APPROVE);
            if (!allowApprove) {
                // INV-38/40: 不允许批准的审批不发带「同意」按钮的 permission.ask，诚实降级为文本提示。
                String opName = approval.operation() == null ? null : approval.operation().name();
                String body = renderText(approval.content());
                String text = ChannelMessages.desktopOnlyApproval(locale, sourceLabel, opName, body);
                if (runId == null) {
                    appendOutboundTextMessageFacts(facts, text, null, null);
                } else {
                    appendTextMessageFacts(facts, text, null, null);
                }
                return;
            }
            String partId = nextPartId();
            String permissionId = "perm_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            saveCard(pendingPermissions, permissionId,
                new PendingInteraction(req.interactionRef(), req.revision(), toolSessionId, route, approval, runId,
                    owner, config.accountBindingEpoch(), accountKey()));
            String titleText = renderText(approval.content());
            if (runId == null && sourceLabel != null && !sourceLabel.isBlank()) {
                titleText = titleText.isBlank() ? sourceLabel : sourceLabel + "\n" + titleText;
            }
            ObjectNode ask = Json.obj()
                .put("type", "permission.ask")
                .put("partId", partId)
                .put("permissionId", permissionId)
                .put("permType", approval.operation() == null ? "operation" : approval.operation().name())
                .put("title", titleText);
            if ((route == null || !route.isGroup()) && approval.operation() != null && approval.operation().arguments() != null
                    && approval.operation().arguments().isObject()) {
                ask.set("metadata", approval.operation().arguments());
            }
            facts.add(ask);
        }
    }

    private ObjectNode immediateText(String text, String quoteMessageId, String atUser, boolean group) {
        ArrayNode facts = Json.arr();
        if (text != null && !text.isBlank()) {
            appendTextMessageFacts(facts, text, group ? quoteMessageId : null, group ? atUser : null);
        }
        return immediateCompleted(facts, null, null);
    }

    private static ObjectNode immediateCompleted(ArrayNode facts, ObjectNode error, String outcome) {
        ObjectNode out = Json.obj();
        if (facts != null && !facts.isEmpty()) {
            out.set("facts", facts);
        }
        ObjectNode end = out.putObject("immediateEnd")
            .put("outcome", outcome == null ? "completed" : outcome);
        if (error != null) {
            end.set("error", error);
        }
        return out;
    }

    private static ObjectNode buildUpstreamBizExt(String quoteMessageId, List<String> atList) {
        boolean hasQuote = quoteMessageId != null && !quoteMessageId.isBlank();
        boolean hasAt = atList != null && !atList.isEmpty();
        if (!hasQuote && !hasAt) return null;
        ObjectNode bizExt = Json.obj();
        if (hasQuote) bizExt.put("quoteMessageId", quoteMessageId);
        if (hasAt) {
            ArrayNode arr = bizExt.putArray("atList");
            atList.forEach(arr::add);
        }
        return bizExt;
    }

    private static String appendSourcesText(String baseText, List<WebSource> sources, ChannelLocale locale,
                                            int maxItems, String deliveryId) {
        String body = baseText == null ? "" : baseText;
        String block = formatSourcesBlock(sources, locale, maxItems, deliveryId);
        if (block.isEmpty()) return body;
        return body.isBlank() ? block : body + "\n\n" + block;
    }

    static String formatSourcesBlock(List<WebSource> sources, ChannelLocale locale, int maxItems, String deliveryId) {
        if (sources == null || sources.isEmpty() || maxItems <= 0) return "";
        int total = sources.size();
        int shown = Math.min(total, maxItems);
        boolean truncated = total > shown;
        StringBuilder sb = new StringBuilder(ChannelMessages.sourcesHeader(locale));
        for (int i = 0; i < shown; i++) {
            WebSource s = sources.get(i);
            String safeTitle = escapeMarkdownLinkText(s.title());
            String safeUrl = s.url().replace("(", "%28").replace(")", "%29");
            sb.append("\n- [").append(safeTitle).append("](").append(safeUrl).append(")");
        }
        if (truncated) {
            sb.append("\n").append(ChannelMessages.sourcesMore(locale, total - shown));
        }
        if (log.isDebugEnabled()) {
            log.debug("Rendered WeLink web sources deliveryId={} totalSources={} renderedSources={} truncated={}",
                deliveryId, total, shown, truncated);
        }
        return sb.toString();
    }

    private static String escapeMarkdownLinkText(String title) {
        if (title == null) return "";
        return title.replace("\r", " ").replace("\n", " ")
            .replace("\\", "\\\\").replace("[", "\\[").replace("]", "\\]").trim();
    }

    private static String renderText(List<ContentPart> parts) {
        if (parts == null || parts.isEmpty()) return "";
        StringBuilder sb = new StringBuilder();
        for (ContentPart part : parts) {
            if (part instanceof ContentPart.Text t && t.text() != null) {
                if (!sb.isEmpty()) sb.append("\n");
                sb.append(t.text());
            }
        }
        return sb.toString();
    }

    private ChannelLocale resolveLocale(String sendUserAccount) {
        try {
            ChannelLocale resolved = host.ingress().resolveLocale(sendUserAccount).toCompletableFuture().join();
            return resolved == null ? ChannelLocale.ZH : resolved;
        } catch (RuntimeException ignored) {
            return ChannelLocale.ZH;
        }
    }

    private String renderOperationResult(OperationResult result, String userAccount) {
        if (result instanceof OperationResult.CommandHelp help) {
            return help.text();
        }
        if (result instanceof OperationResult.LocaleSet localeSet) {
            ChannelLocale effective = ChannelLocale.parseOrDefault(localeSet.locale(), ChannelLocale.ZH);
            return localeSet.updated()
                ? ChannelMessages.langUpdated(effective)
                : ChannelMessages.langCurrent(effective);
        }
        ChannelLocale locale = resolveLocale(userAccount);
        if (result == null) return ChannelMessages.operationDone(locale);
        if (result instanceof OperationResult.SessionList list) {
            if (list.items().isEmpty()) return ChannelMessages.emptySessions(locale);
            StringBuilder sb = new StringBuilder(ChannelMessages.sessionsHeader(locale));
            for (int i = 0; i < list.items().size(); i++) {
                var item = list.items().get(i);
                cacheSessionLabel(userAccount, item);
                String display = formatSessionDisplay(item, locale);
                sb.append(i + 1).append(". ")
                    .append(display.isBlank() ? ChannelMessages.unnamedSession(locale) : display).append("\n");
            }
            sb.append(ChannelMessages.sessionsFooter(locale));
            return sb.toString();
        }
        if (result instanceof OperationResult.SessionSelect sel) {
            rememberSelectedTarget(userAccount, sel.targetRef());
            String display = cachedDisplay(sessionLabels, userAccount, sel.targetRef(), locale);
            return ChannelMessages.sessionSelected(locale, display);
        }
        if (result instanceof OperationResult.SessionCreate created) {
            if (created.session() != null) {
                cacheSessionLabel(userAccount, created.session());
                rememberSelectedTarget(userAccount, created.session().targetRef());
            }
            String display = created.session() == null ? "" : formatSessionDisplay(created.session(), locale);
            return ChannelMessages.sessionCreated(locale, display);
        }
        if (result instanceof OperationResult.SessionGet get) {
            SessionSummary session = get.session();
            cacheSessionLabel(userAccount, session);
            if (session != null) rememberSelectedTarget(userAccount, session.targetRef());
            String wsDisplay = session.workspace() == null ? null : formatWorkspaceDisplay(session.workspace(), locale);
            String sessionDisplay = formatSessionDisplay(session, locale);
            int pendingCount = get.interactions() == null ? 0 : get.interactions().size();
            return ChannelMessages.sessionStatus(locale, wsDisplay, sessionDisplay, session.execution(), pendingCount);
        }
        if (result instanceof OperationResult.WorkspaceList ws) {
            if (ws.items().isEmpty()) return ChannelMessages.emptyWorkspaces(locale);
            StringBuilder sb = new StringBuilder(ChannelMessages.workspacesHeader(locale));
            for (int i = 0; i < ws.items().size(); i++) {
                var item = ws.items().get(i);
                cacheWorkspaceLabel(userAccount, item);
                String display = formatWorkspaceDisplay(item, locale);
                sb.append(i + 1).append(". ")
                    .append(display.isBlank() ? ChannelMessages.unnamedWorkspace(locale) : display).append("\n");
            }
            sb.append(ChannelMessages.workspacesFooter(locale));
            return sb.toString();
        }
        if (result instanceof OperationResult.WorkspaceSelect wsSel) {
            rememberSelectedTarget(userAccount, wsSel.selection() == null ? null : wsSel.selection().targetRef());
            String wsRef = wsSel.selection() == null ? null : wsSel.selection().sessionWorkspaceRef();
            if (wsRef == null || wsRef.isBlank()) return ChannelMessages.workspaceUpdated(locale);
            String display = cachedDisplay(workspaceLabels, userAccount, wsRef, locale);
            return ChannelMessages.workspaceSelected(locale, display);
        }
        if (result instanceof OperationResult.SelectionGet sel) {
            String cur = sel.selection() == null ? null : sel.selection().targetRef();
            rememberSelectedTarget(userAccount, cur);
            if (cur == null || cur.isBlank()) {
                boolean hasWorkspace = sel.selection() != null
                    && sel.selection().sessionWorkspaceRef() != null
                    && !sel.selection().sessionWorkspaceRef().isBlank();
                return ChannelMessages.noSessionSelected(locale, hasWorkspace);
            }
            String display = cachedDisplay(sessionLabels, userAccount, cur, locale);
            return ChannelMessages.currentSelection(locale, display);
        }
        return ChannelMessages.operationDone(locale);
    }

    private void cacheWorkspaceLabel(String userAccount, SessionWorkspace workspace) {
        if (workspace != null && workspace.sessionWorkspaceRef() != null
                && workspace.label() != null && !workspace.label().isBlank()) {
            workspaceLabels.put(labelCacheKey(userAccount, workspace.sessionWorkspaceRef()),
                new CachedLabel(workspace.label(), workspace.location()));
        }
    }

    private void cacheSessionLabel(String userAccount, SessionSummary session) {
        if (session == null) return;
        String location = session.workspace() == null ? null : session.workspace().location();
        if (session.targetRef() != null && session.label() != null && !session.label().isBlank()) {
            sessionLabels.put(labelCacheKey(userAccount, session.targetRef()),
                new CachedLabel(session.label(), location));
        }
        if (session.workspace() != null) {
            cacheWorkspaceLabel(userAccount, session.workspace());
        }
    }

    private void cacheSourceLabels(String userAccount, String targetRef, ChannelDelivery.Presentation presentation) {
        if (presentation == null) return;
        var source = presentation.source();
        String location = source == null ? null : source.location();
        String sessionLabel = source != null && source.sessionLabel() != null && !source.sessionLabel().isBlank()
            ? source.sessionLabel() : presentation.sourceLabel();
        if (targetRef != null && !targetRef.isBlank() && sessionLabel != null && !sessionLabel.isBlank()) {
            sessionLabels.put(labelCacheKey(userAccount, targetRef), new CachedLabel(sessionLabel, location));
        }
        if (source != null && source.sessionWorkspaceRef() != null && !source.sessionWorkspaceRef().isBlank()
                && source.workspaceLabel() != null && !source.workspaceLabel().isBlank()) {
            workspaceLabels.put(labelCacheKey(userAccount, source.sessionWorkspaceRef()),
                new CachedLabel(source.workspaceLabel(), location));
        }
    }

    private static String interactionSourceContext(ChannelDelivery.Presentation presentation, ChannelLocale locale) {
        if (presentation == null) return null;
        var source = presentation.source();
        if (source == null) return presentation.sourceLabel();
        String sessionLabel = (source.sessionLabel() == null || source.sessionLabel().isBlank())
            ? presentation.sourceLabel() : source.sessionLabel();
        return ChannelMessages.sourceContextLine(locale, source.location(), source.hostLabel(),
            source.workspaceLabel(), sessionLabel);
    }

    private void rememberSelectedTarget(String userAccount, String targetRef) {
        if (userAccount == null || userAccount.isBlank()) return;
        if (targetRef == null || targetRef.isBlank()) {
            selectedTargetByUser.remove(userAccount);
        } else {
            selectedTargetByUser.put(userAccount, targetRef);
        }
    }

    private boolean isSelectedTarget(String userAccount, String targetRef) {
        if (userAccount == null || userAccount.isBlank() || targetRef == null || targetRef.isBlank()) {
            return false;
        }
        return targetRef.equals(selectedTargetByUser.get(userAccount));
    }

    private static String cachedDisplay(Map<String, CachedLabel> cache, String userAccount, String ref,
                                        ChannelLocale locale) {
        if (ref == null || ref.isBlank()) return null;
        CachedLabel cached = cache.get(labelCacheKey(userAccount, ref));
        if (cached == null || cached.label() == null || cached.label().isBlank()) return null;
        String tag = ChannelMessages.locationTag(locale, cached.location());
        return tag.isEmpty() ? cached.label() : cached.label() + " " + tag;
    }

    private static String formatWorkspaceDisplay(SessionWorkspace workspace, ChannelLocale locale) {
        if (workspace == null || workspace.label() == null || workspace.label().isBlank()) return "";
        String tag = ChannelMessages.locationTag(locale, workspace.location());
        return tag.isEmpty() ? workspace.label() : workspace.label() + " " + tag;
    }

    private static String formatSessionDisplay(SessionSummary session, ChannelLocale locale) {
        if (session == null || session.label() == null || session.label().isBlank()) return "";
        String tag = session.workspace() == null ? "" : ChannelMessages.locationTag(locale, session.workspace().location());
        return tag.isEmpty() ? session.label() : session.label() + " " + tag;
    }

    private static String nextMsgId() {
        return "msg_" + UUID.randomUUID();
    }

    private static String nextPartId() {
        return "prt_" + UUID.randomUUID();
    }

    private static Instant parseInstant(String value, Instant fallback) {
        if (value == null || value.isBlank()) return fallback;
        try {
            return Instant.parse(value);
        } catch (RuntimeException e) {
            return fallback;
        }
    }

    private static Throwable unwrap(Throwable t) {
        Throwable cur = t;
        while ((cur instanceof java.util.concurrent.CompletionException
                || cur instanceof java.util.concurrent.ExecutionException) && cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur;
    }
}
