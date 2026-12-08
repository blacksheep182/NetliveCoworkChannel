package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.contract.FileMetadata;
import com.netlivecowork.channel.contract.port.ApplicationIntakePort;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * L3 后端访问层装配入口（l3-backend.md）。L2 只经 {@link #access()} 调用，事件经
 * {@link #events()} 接入；服务地址与凭证不出本层（INV-11、52）。
 *
 * <p>生命周期：{@link #start()} 启动虚拟线程回传泵；{@link #close()} 只停止本模块自有的后台线程与
 * 执行器，不关闭注入的数据库或 L2 端口。
 */
public final class L3Module implements AutoCloseable {

    private final Clock clock;
    private final Db db;
    private final ApplicationIntakePort intake;
    private final L3Settings settings;
    private final BackendProtocol protocol;
    private final DeviceRegistry devices;
    private final ConnectorHub connectors;
    public DeviceRegistry devices(){return devices;}
    public ConnectorHub connectors(){return connectors;}
    private final DispatchStore dispatches;
    private final BackendRegistry registry;
    private final EventIngestService events;
    private final BackendAccessService access;
    private final L3LiteClient lite;
    private final HostCutoverService cutover;
    private final InteractionStore interactions;
    private final ExecutorService executor;
    private final java.util.concurrent.atomic.AtomicBoolean litePolling = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile long lastLitePollMs = 0L;

    public L3Module(Db db, Clock clock, L3Settings settings, ApplicationIntakePort intake) {
        this(db, clock, settings, intake, ServiceCredentialResolver.NOOP);
    }

    public L3Module(Db db, Clock clock, L3Settings settings, ApplicationIntakePort intake,
                    ServiceCredentialResolver credentials) {
        this(db, clock, settings, intake, credentials, BackendIdentityResolver.UNAVAILABLE);
    }

    public L3Module(Db db, Clock clock, L3Settings settings, ApplicationIntakePort intake,
                    ServiceCredentialResolver credentials, BackendIdentityResolver identities) {
        this(db,clock,settings,intake,credentials,identities,DeviceSecrets.DISABLED);
    }

    public L3Module(Db db,Clock clock,L3Settings settings,ApplicationIntakePort intake,
                    ServiceCredentialResolver credentials,BackendIdentityResolver identities,DeviceSecrets secrets) {
        Objects.requireNonNull(db, "db");
        this.db = db;
        this.intake = intake;
        L3Schema.apply(db);
        this.clock = Objects.requireNonNull(clock, "clock");
        this.registry = new BackendRegistry(db, clock);
        L3Settings resolvedSettings = settings == null ? L3Settings.defaults() : settings;
        this.settings = resolvedSettings;
        this.executor = Executors.newVirtualThreadPerTaskExecutor();
        this.dispatches = new DispatchStore(db, clock);
        this.interactions = new InteractionStore(db, clock, registry);
        this.events = new EventIngestService(db, resolvedSettings, registry, dispatches, intake);
        this.devices = new DeviceRegistry(db,clock,registry,secrets);
        this.connectors = new ConnectorHub(devices,registry,events,credentials,clock,resolvedSettings);
        BackendTransport client = new RoutedBackendTransport(new PythonBackendClient(resolvedSettings, credentials),connectors);
        this.protocol = new BackendProtocol(client, identities, clock, db);
        this.access = new BackendAccessService(db, clock, resolvedSettings, registry, dispatches, interactions,
            client, executor, protocol);
        this.lite = new L3LiteClient(db, client, identities, this.events);
        this.protocol.bindLite(this.lite);
        this.cutover = new HostCutoverService(db, this.lite);
        this.access.bindInteractionEvents(this.events);
        this.access.bindDevices(this.devices,this.connectors);
        this.access.bindLite(this.lite);
    }

    public L3LiteClient lite() { return lite; }
    public HostCutoverService cutover() { return cutover; }
    public SessionCursorStore cursors() { return events.cursors(); }

    public com.fasterxml.jackson.databind.JsonNode registerRemoteSink(String serviceRef, String sinkRef,
            String requestKey, long expectedRevision, String receiverId, String callbackUrl,
            String callbackAuthBindingRef, boolean enabled) {
        try { return protocol.registerSink(registry.service(serviceRef), sinkRef, requestKey, expectedRevision,
            receiverId, callbackUrl, callbackAuthBindingRef, enabled); }
        catch (java.io.IOException e) { throw new IllegalStateException("backend sink registration unavailable"); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException("backend sink registration interrupted"); }
    }

    public com.fasterxml.jackson.databind.JsonNode replayEvents(String operationRef,
            com.netlivecowork.channel.contract.TrustedCall call, String replayKey, String afterCursor, int limit) {
        Dispatch row = dispatches.load(operationRef);
        if (row == null) throw new IllegalArgumentException("unknown operation");
        try { return protocol.replay(registry.service(row.serviceRef()), row, call, replayKey, afterCursor, limit); }
        catch (java.io.IOException e) { throw new IllegalStateException("backend replay outcome unknown"); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new IllegalStateException("backend replay interrupted"); }
    }

    public BackendAccessPort access() {
        return access;
    }

    public BackendRegistry registry() {
        return registry;
    }

    public EventIngestService events() {
        return events;
    }

    /** 周期维护连接器心跳、拉取 L3-Lite 会话事件并排空升级前遗留在旧表 backend_events 中的待转发事件。 */
    public int forwardOnce(int limit) {
        connectors.tick();
        triggerLiteEventPoll();
        if (limit < 1 || intake == null || db.isOpenGauss()) {
            return 0;
        }
        if (db.queryOne("SELECT name FROM sqlite_master WHERE type='table' AND name='backend_events'",
                rs -> rs.getString(1)) == null) {
            return 0;
        }
        var pending = db.query("""
            SELECT backend_event_ref, verified_json FROM backend_events
            WHERE forward_status IN ('pending', 'sending') AND COALESCE(next_attempt_at, 0) <= ?
            ORDER BY COALESCE(next_attempt_at, 0), updated_at, backend_event_ref LIMIT ?
            """, rs -> new String[]{rs.getString(1), rs.getString(2)}, clock.millis(), limit);
        int acked = 0;
        for (String[] row : pending) {
            try {
                var event = com.netlivecowork.channel.contract.json.PacketJson.decVerifiedEvent(row[1]);
                var ack = intake.receiveEvent(event).toCompletableFuture()
                    .get(Math.max(1_000L, settings.httpTimeoutMs()), java.util.concurrent.TimeUnit.MILLISECONDS);
                if (ack != null && ack.accepted()) {
                    db.update("UPDATE backend_events SET forward_status='acked', acked_at=? WHERE backend_event_ref=?",
                        java.time.Instant.now().toString(), row[0]);
                    acked++;
                    continue;
                }
            } catch (Exception ignored) {
                // Retry failed deliveries in the same order as unacknowledged ones.
            }
            db.update("""
                UPDATE backend_events SET next_attempt_at=?
                WHERE backend_event_ref=? AND forward_status IN ('pending', 'sending')
                """, clock.millis() + settings.forwardInitialBackoffMs(), row[0]);
        }
        return acked;
    }

    private void triggerLiteEventPoll() {
        if (intake == null) return;
        long now = System.currentTimeMillis();
        if (now - lastLitePollMs < 1500L) return;
        if (!litePolling.compareAndSet(false, true)) return;
        lastLitePollMs = now;
        executor.execute(() -> {
            try {
                for (BackendService service : registry.liteServices()) {
                    if (service.accessType() == AccessType.CONNECTOR
                            && !"online".equals(connectors.state(service.deviceRef()))) {
                        continue;
                    }
                    for (TargetRegistration target : registry.enabledTargetsForService(service.serviceRef())) {
                        try {
                            lite.reconcileGapIfNeeded(service, target);
                            for (int page = 0; page < 10; page++) {
                                var pulled = lite.pullEventsPage(service, target, 100, false);
                                if (!pulled.hasMore() || pulled.cursorExpired()) break;
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        } catch (Exception e) {
                            System.err.println("[L3-lite poll] service=" + service.serviceRef()
                                + " target=" + target.targetRef() + " failed: " + e);
                        }
                    }
                }
            } finally {
                litePolling.set(false);
            }
        });
    }

    public void start() {
        // Single-process direct L3->L2 intake requires no background forward pump thread.
    }

    /** 登记 L2 签发的 fileRef 到不透明后端文件关联（INV-42）；读取经 {@code access().readFile}。 */
    public void registerFile(String fileRef, String targetRef, String backendFileId, FileMetadata metadata) {
        registry.registerFile(fileRef, targetRef, backendFileId, metadata);
    }

    /**
     * 登记内部 interactionRef → 后端事项身份与 revision（INV-59、61）：后端只认自己的
     * backendInteractionId，L2 只认内部引用，这一步是 {@code interaction.respond} 的必要衔接。
     */
    public void registerInteraction(String interactionRef, String targetRef, String backendInteractionId,
                                    long revision) {
        interactions.register(interactionRef, targetRef, backendInteractionId, revision);
    }

    @Override
    public void close() {
        connectors.close();
        executor.shutdownNow();
    }
}
