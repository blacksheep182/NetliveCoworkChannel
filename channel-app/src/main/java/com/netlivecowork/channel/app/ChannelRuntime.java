package com.netlivecowork.channel.app;

import com.netlivecowork.channel.contract.IntakeAck;
import com.netlivecowork.channel.contract.ReceiptPacket;
import com.netlivecowork.channel.contract.TargetSummary;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.adapter.ConnectionPolicy;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.ApplicationIntakePort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l1.L1Registry;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterFactory;
import com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeSidecarClient;
import com.netlivecowork.channel.l1.fake.FakeAdapterFactory;
import com.netlivecowork.channel.l1.web.WebAdapterFactory;
import com.netlivecowork.channel.l2.L2Module;
import com.netlivecowork.channel.l2.L2Settings;
import com.netlivecowork.channel.l2.SecretBox;
import com.netlivecowork.channel.l3.AccessType;
import com.netlivecowork.channel.l3.BackendService;
import com.netlivecowork.channel.l3.L3Module;
import com.netlivecowork.channel.l3.L3Settings;
import com.netlivecowork.channel.l3.TargetRegistration;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 进程内装配：按 L1 → L2 → L3 的装配顺序构造三层，并把 L2 的持久接管端口回交给 L3。
 * 层间只经公共契约协作，装配层不实现业务规则（INV-47）。
 */
public final class ChannelRuntime implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ChannelRuntime.class);

    private final ChannelProperties properties;
    private final Db db;
    private final L1Registry l1;
    private final L2Module l2;
    private final L3Module l3;
    private final java.util.List<ChannelProperties.Sink> pendingConnectorSinks=new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile long nextSinkRetry;
    private W3BackendIdentityResolver identities;
    private DeploymentCredentials credentials;
    private SecretBox secretBox;

    private String resolveDynamicServiceToken(String serviceRef) {
        String raw = db.queryOne("SELECT payload FROM l2_kv_store WHERE kind='AUTO_SERVICE' AND k1=? AND k2='' AND k3=''",
            rs -> rs.getString(1), serviceRef);
        if (raw == null || secretBox == null) return null;
        var node = com.netlivecowork.channel.contract.json.Json.read(raw);
        String sealed = node.path("sealedToken").asText("");
        return sealed.isBlank() ? null : secretBox.decrypt(sealed, secretBox.keyId());
    }

    private void loadDynamicServices() {
        for (String raw : db.query("SELECT payload FROM l2_kv_store WHERE kind='AUTO_SERVICE' AND k2='' AND k3=''",
                rs -> rs.getString(1))) {
            try {
                var n = com.netlivecowork.channel.contract.json.Json.read(raw);
                String serviceRef = n.path("serviceRef").asText("");
                String deviceRef = n.path("deviceRef").asText("");
                String uid = n.path("uid").asText("");
                String backendId = n.path("backendId").asText("netlivecowork-desktop");
                String clientId = n.path("clientId").asText(serviceRef);
                if (serviceRef.isBlank() || deviceRef.isBlank()) continue;
                var principals = uid.isBlank()
                    ? List.<ChannelProperties.Principal>of()
                    : List.of(new ChannelProperties.Principal("user-" + uid, "w3", uid, "desktop-runtime"));
                identities.registerDynamicService(new ChannelProperties.Service(
                    serviceRef, n.path("label").asText(serviceRef), "", "CONNECTOR",
                    "db:" + serviceRef, true, backendId, clientId,
                    "tenant-local", "workspace-local", "w3-desktop-session", principals, deviceRef));
            } catch (RuntimeException ignored) {
                // Skip malformed legacy rows safely.
            }
        }
        loadUserIdentities();
    }

    private void loadUserIdentities() {
        for (String[] row : db.query(
                "SELECT k1, meta FROM l2_kv_store WHERE kind='USER_IDENTITY' AND k2='' AND k3=''",
                rs -> new String[]{rs.getString(1), rs.getString(2)})) {
            try {
                if (row[0] != null && !row[0].isBlank() && row[1] != null && !row[1].isBlank()) {
                    identities.rememberCloudSubject(row[0], row[1]);
                }
            } catch (RuntimeException ignored) {
                // Skip malformed identity rows safely.
            }
        }
    }

    void recordUserIdentity(String principalRef, String username, String surrogateId) {
        if (principalRef == null || principalRef.isBlank() || surrogateId == null || surrogateId.isBlank()) return;
        String p = principalRef.trim();
        String s = surrogateId.trim();
        db.tx(c -> {
            String owner = db.queryOne(
                "SELECT k1 FROM l2_kv_store WHERE kind='USER_IDENTITY' AND k2='' AND k3='' AND meta=? AND k1<>?",
                rs -> rs.getString(1), s, p);
            if (owner != null && !owner.isBlank()) {
                throw new com.netlivecowork.channel.contract.ChannelContractException(
                    com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED,
                    "Cloud surrogate identity is already bound to another account");
            }
            var payload = com.netlivecowork.channel.contract.json.Json.obj()
                .put("username", username == null ? "" : username.trim())
                .put("surrogateId", s)
                .put("updatedAt", java.time.Instant.now().toString());
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('USER_IDENTITY', ?, '', '', 1, ?, ?, NULL)
                ON CONFLICT(kind, k1, k2, k3) DO UPDATE SET meta=excluded.meta, payload=excluded.payload
                """, p, s, com.netlivecowork.channel.contract.json.Json.write(payload));
            return null;
        });
        identities.rememberCloudSubject(p, s);
    }

    com.fasterxml.jackson.databind.node.ObjectNode autoEnrollDesktop(String authorization, String installId, String backendId) {
        String jwtSecret = com.netlivecowork.channel.infra.SubstrateJwtVerifier.configuredSecret();
        if (jwtSecret.isBlank()) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.UNSUPPORTED_CAPABILITY,
                "Auto-enrollment requires CHANNEL_JWT_SECRET or JWT_SECRET on the Channel server");
        }
        if (secretBox == null) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.UNSUPPORTED_CAPABILITY,
                "Auto-enrollment requires CHANNEL_MASTER_KEY to protect generated service tokens");
        }
        if (authorization == null || !authorization.startsWith("Bearer ")) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.AUTH_REQUIRED,
                "W3 Substrate Bearer token is required");
        }
        var verified = com.netlivecowork.channel.infra.SubstrateJwtVerifier.verify(authorization.substring(7).trim());
        String uid = verified == null ? null : verified.principalSubject();
        if (uid == null || uid.isBlank()) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.AUTH_REQUIRED,
                "Invalid or expired W3 Substrate token");
        }
        String canonicalUid = uid.trim();
        String uidHash = com.netlivecowork.channel.infra.Digests.sha256(canonicalUid).substring(0, 8);
        String rawSafeUid = canonicalUid.replaceAll("[^A-Za-z0-9._-]", "-");
        String safeUid = rawSafeUid.length() > 32 ? rawSafeUid.substring(0, 32) : rawSafeUid;
        String suffix = (installId != null && !installId.isBlank())
            ? "-" + com.netlivecowork.channel.infra.Digests.sha256(installId.trim()).substring(0, 8)
            : "";
        String serviceRef = "svc-desktop-" + safeUid + "-" + uidHash + suffix;
        String deviceRef = "dev-" + safeUid + "-" + uidHash + suffix;
        String legacyDeviceRef32 = "dev-" + safeUid + suffix;
        String legacyDeviceRef48 = "dev-" + (rawSafeUid.length() > 48 ? rawSafeUid.substring(0, 48) : rawSafeUid) + suffix;
        String rawLegacyDeviceRef = "dev-" + rawSafeUid + suffix;
        if (l3.devices().revoked(legacyDeviceRef32)
                || (!legacyDeviceRef48.equals(legacyDeviceRef32) && l3.devices().revoked(legacyDeviceRef48))
                || (!rawLegacyDeviceRef.equals(legacyDeviceRef48) && l3.devices().revoked(rawLegacyDeviceRef))) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED,
                "This device was revoked by an administrator");
        }
        String effectiveBackendId = (backendId != null && !backendId.isBlank() && backendId.length() <= 64)
            ? backendId.trim() : "netlivecowork-desktop";

        String existingRaw = db.queryOne("SELECT payload FROM l2_kv_store WHERE kind='AUTO_SERVICE' AND k1=? AND k2='' AND k3=''",
            rs -> rs.getString(1), serviceRef);
        if (existingRaw != null) {
            String existingUid = com.netlivecowork.channel.contract.json.Json.read(existingRaw).path("uid").asText("");
            if (!existingUid.isBlank() && !existingUid.equals(canonicalUid)) {
                throw new com.netlivecowork.channel.contract.ChannelContractException(
                    com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED,
                    "Device identity belongs to another account");
            }
        }
        String existingToken = resolveDynamicServiceToken(serviceRef);
        String serviceToken = existingToken != null ? existingToken : java.util.HexFormat.of().formatHex(
            java.security.SecureRandom.getSeed(32));

        var meta = com.netlivecowork.channel.contract.json.Json.obj()
            .put("serviceRef", serviceRef)
            .put("deviceRef", deviceRef)
            .put("uid", canonicalUid)
            .put("label", "CoWork Desktop (" + canonicalUid + ")")
            .put("backendId", effectiveBackendId)
            .put("clientId", serviceRef)
            .put("sealedToken", secretBox.encrypt(serviceToken));

        db.tx(c -> {
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('AUTO_SERVICE', ?, '', '', 1, ?, ?, NULL)
                ON CONFLICT(kind, k1, k2, k3) DO UPDATE SET meta=excluded.meta, payload=excluded.payload
                """, serviceRef, deviceRef, com.netlivecowork.channel.contract.json.Json.write(meta));
            return null;
        });

        l3.registry().upsertLiteConnectorService(new BackendService(
            serviceRef, properties.tenantRef(), properties.workspaceRef(),
            "CoWork Desktop (" + canonicalUid + ")",
            null, AccessType.CONNECTOR, "db:" + serviceRef, true, deviceRef));
        identities.registerDynamicService(new ChannelProperties.Service(
            serviceRef, "CoWork Desktop (" + canonicalUid + ")", "", "CONNECTOR",
            "db:" + serviceRef, true, effectiveBackendId, serviceRef,
            "tenant-local", "workspace-local", "w3-desktop-session",
            List.of(new ChannelProperties.Principal("user-" + canonicalUid, "w3", canonicalUid, "desktop-runtime")),
            deviceRef));

        var cred = l3.devices().autoEnroll(serviceRef, deviceRef, properties.tenantRef(), properties.workspaceRef());
        recordUserIdentity("user-" + canonicalUid, verified.username(), verified.surrogateId());
        return com.netlivecowork.channel.contract.json.Json.obj()
            .put("serviceRef", serviceRef)
            .put("deviceRef", cred.deviceRef())
            .put("deviceToken", cred.token())
            .put("serviceToken", serviceToken);
    }
    void requireServiceToken(String serviceRef, String authorization) {
        var service = l3.registry().service(serviceRef);
        String secret = service == null ? null : credentials.resolve(service.credentialRef());
        if (secret == null || secret.isBlank() || authorization == null
                || !java.security.MessageDigest.isEqual(("Bearer " + secret).getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    authorization.getBytes(java.nio.charset.StandardCharsets.UTF_8))) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.AUTH_REQUIRED,
                "CoWork service authentication is required");
        }
    }

    void verifyCloudHint(String hintAuth, String serviceRef, String sessionId, String kind) {
        var service = l3.registry().service(serviceRef);
        if (service == null || !service.enabled()) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.AUTH_REQUIRED,
                "Unknown or disabled backend service");
        }
        CloudDelegationKeyring keyring;
        try {
            keyring = CloudDelegationKeyring.resolve(credentials);
        } catch (RuntimeException e) {
            keyring = null;
        }
        if (keyring == null) {
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.AUTH_REQUIRED,
                "Cloud hint verification keyring is not configured");
        }
        keyring.verifyHint(hintAuth, serviceRef, sessionId, kind, Clock.systemUTC());
    }

    com.netlivecowork.channel.contract.SessionAccess.Manager coworkManager(String serviceRef,String authorization,String protectedProof) {
        return coworkManager(serviceRef, authorization, protectedProof, null);
    }

    com.netlivecowork.channel.contract.SessionAccess.Manager coworkManager(String serviceRef,String authorization,String protectedProof,String userJwt) {
        requireServiceToken(serviceRef, authorization);
        try {
            var manager=l3.access().verifySessionManager(serviceRef,protectedProof).toCompletableFuture().get(20,java.util.concurrent.TimeUnit.SECONDS);
            identities.useVerifiedDesktopProof(serviceRef,manager,protectedProof);
            String verifiedLiveJwt = null;
            if (userJwt != null && !userJwt.isBlank()
                    && !com.netlivecowork.channel.infra.SubstrateJwtVerifier.configuredSecret().isBlank()) {
                try {
                    String raw = userJwt.startsWith("Bearer ") ? userJwt.substring(7).trim() : userJwt.trim();
                    var claims = com.netlivecowork.channel.infra.SubstrateJwtVerifier.verify(raw);
                    if (claims != null && manager.principalRef().equals(claims.principalRef())) {
                        recordUserIdentity(manager.principalRef(), claims.username(), claims.surrogateId());
                        verifiedLiveJwt = raw;
                    }
                } catch (RuntimeException ignored) {
                    // Optional user JWT refresh never blocks desktop management calls.
                }
            }
            return verifiedLiveJwt == null ? manager : new com.netlivecowork.channel.contract.SessionAccess.Manager(
                manager.principalRef(), manager.authenticationRef(), manager.validUntil(),
                manager.subjectIssuer(), manager.subject(), verifiedLiveJwt);
        }catch(java.util.concurrent.ExecutionException e){if(e.getCause()instanceof RuntimeException r)throw r;throw new IllegalStateException(e);}
        catch(InterruptedException e){Thread.currentThread().interrupt();throw new IllegalStateException("Authentication interrupted");}
        catch(java.util.concurrent.TimeoutException e){throw new com.netlivecowork.channel.contract.ChannelContractException(com.netlivecowork.channel.contract.ChannelErrorCode.UNAVAILABLE,"CoWork authentication unavailable");}
    }

    String groupInvitationPrincipal(String serviceRef, String subject) {
        return identities.principalRef(serviceRef, "w3", subject);
    }

    String completionSink(String serviceRef) {
        String preferred = properties.l3().sinkRef();
        if (l3.events().serves(preferred, serviceRef)) return preferred;
        var configured = properties.sinks().stream().filter(sink -> sink.serviceRef().equals(serviceRef)
            && l3.events().serves(sink.sinkRef(), serviceRef)).toList();
        if (configured.size() == 1) return configured.getFirst().sinkRef();
        throw new com.netlivecowork.channel.contract.ChannelContractException(
            com.netlivecowork.channel.contract.ChannelErrorCode.UNAVAILABLE,
            "No unique registered event receiver for this Cowork host");
    }

    private ChannelRuntime(ChannelProperties properties, Db db, L1Registry l1, L2Module l2, L3Module l3) {
        this.properties = properties;
        this.db = db;
        this.l1 = l1;
        this.l2 = l2;
        this.l3 = l3;
    }

    public static ChannelRuntime create(ChannelProperties properties) {
        ChannelProperties.Database database = properties.database();
        Db db = database != null && database.configured()
            ? Db.openGauss(database.jdbcUrl(), database.user(), database.password(), database.poolSize())
            : Db.file(Path.of(properties.dataFile()));
        try {
            return create(properties, db);
        } catch (RuntimeException | Error e) {
            db.close();
            throw e;
        }
    }

    private static ChannelRuntime create(ChannelProperties properties, Db db) {
        Clock clock = Clock.systemUTC();
        L1Registry l1 = new L1Registry(List.of(
            new WebAdapterFactory(),
            new BridgeRuntimeAdapterFactory(),
            new FakeAdapterFactory()
        ));
        SecretBox secretBox = SecretBox.fromEnvironment("CHANNEL_MASTER_KEY", properties.masterKeyId());

        // L3 需要把已验证事件转交 L2，而 L2 需要 L3 的访问端口：用委托切断构造环。
        DelegatingIntake intake = new DelegatingIntake();
        L3Settings l3Settings = new L3Settings(properties.l3().filesSupported(),
            properties.l3().sessionWatchSupported(), properties.l3().httpTimeoutMs(),
            properties.l3().forwardMaxAttempts(), properties.l3().forwardInitialBackoffMs(),
            properties.l3().forwardMaxBackoffMs(), properties.l3().forwardLeaseSeconds(),
            properties.l3().sinkRef());
        DeploymentCredentials credentials = new DeploymentCredentials();
        W3BackendIdentityResolver identities=new W3BackendIdentityResolver(properties, credentials, clock);
        L3Module l3 = new L3Module(db, clock, l3Settings, intake, credentials,
            identities,secretBox==null?com.netlivecowork.channel.l3.DeviceSecrets.DISABLED:new com.netlivecowork.channel.l3.DeviceSecrets(){
                public String seal(String v){return secretBox.encrypt(v);}
                public String open(String v){return secretBox.decrypt(v,secretBox.keyId());}
            });
        L2Settings l2Settings = new L2Settings(properties.tenantRef(), properties.workspaceRef(), "channel-l2",
            300, 10, 2_000, 60_000, 900, 10_000, 5, 2_000, 300_000, 60, 20, 20,
            properties.autoProvisionIdentities(),
            com.netlivecowork.channel.contract.ChannelLocale.parseOrDefault(
                properties.defaultLocale(), com.netlivecowork.channel.contract.ChannelLocale.ZH));
        L2Module l2 = new L2Module(db, clock, l2Settings, l1, l3.access(), secretBox);
        var welinkDefaults = resolveWelinkDefaults();
        l2.setWelinkDefaultSettings(welinkDefaults, BridgeRuntimeSidecarClient.runtimeAvailable(
            welinkDefaults.path(BridgeRuntimeAdapterFactory.SETTING_NODE_COMMAND).asText("node"),
            BridgeRuntimeSidecarClient.resolveSidecarScript(null)));
        intake.bind(l2.intake());
        l3.connectors().setHintListener((deviceRef, sessionId) -> {
            for (var svc : l3.registry().deviceServices(deviceRef)) {
                var target = l3.registry().targetBySession(svc.serviceRef(), sessionId);
                if (target != null && target.enabled()) {
                    l2.notifySessionCompleted(target.targetRef());
                }
            }
        });
        var runtime=new ChannelRuntime(properties, db, l1, l2, l3);
        runtime.identities=identities;
        runtime.credentials=credentials;
        runtime.secretBox=secretBox;
        credentials.setDynamicResolver(runtime::resolveDynamicServiceToken);
        return runtime;
    }

    private static com.fasterxml.jackson.databind.node.ObjectNode resolveWelinkDefaults() {
        var defaults = Json.obj()
            .put(BridgeRuntimeAdapterFactory.SETTING_ENV, envOrDefault("CHANNEL_WELINK_ENV", "prod"))
            .put(BridgeRuntimeAdapterFactory.SETTING_CHANNEL, envOrDefault("CHANNEL_WELINK_CHANNEL", "netlivecowork"))
            .put(BridgeRuntimeAdapterFactory.SETTING_TOOL_VERSION, envOrDefault("CHANNEL_WELINK_TOOL_VERSION", "1.0.0"))
            .put(BridgeRuntimeAdapterFactory.SETTING_REQUEST_RUN_POLICY, envOrDefault("CHANNEL_WELINK_RUN_POLICY", "forwardToProvider"))
            .put(BridgeRuntimeAdapterFactory.SETTING_GROUP_CHAT_ENABLED,
                Boolean.parseBoolean(envOrDefault("CHANNEL_WELINK_GROUP_CHAT_ENABLED", "true")));
        String gatewayUrl = System.getenv("CHANNEL_WELINK_GATEWAY_URL");
        if (gatewayUrl != null && !gatewayUrl.isBlank()) {
            defaults.put(BridgeRuntimeAdapterFactory.SETTING_GATEWAY_URL, gatewayUrl.trim());
        }
        String nodeCmd = System.getenv("CHANNEL_WELINK_NODE_COMMAND");
        if (nodeCmd != null && !nodeCmd.isBlank()) {
            defaults.put(BridgeRuntimeAdapterFactory.SETTING_NODE_COMMAND, nodeCmd.trim());
        }
        String sidecarScript = System.getenv("CHANNEL_WELINK_SIDECAR_SCRIPT");
        if (sidecarScript != null && !sidecarScript.isBlank()) {
            defaults.put(BridgeRuntimeAdapterFactory.SETTING_SIDECAR_SCRIPT, sidecarScript.trim());
        }
        String activePushUrl = System.getenv("CHANNEL_WELINK_ACTIVE_PUSH_URL");
        if (activePushUrl != null && !activePushUrl.isBlank()) {
            defaults.put(BridgeRuntimeAdapterFactory.SETTING_ACTIVE_PUSH_BASE_URL, activePushUrl.trim());
        }
        return defaults;
    }

    private static String envOrDefault(String name, String fallback) {
        String v = System.getenv(name);
        return (v == null || v.isBlank()) ? fallback : v.trim();
    }

    /** 启动：登记服务/目标/事件接收端，按配置建立接入，再从 L3 同步逻辑目标。 */
    public void start() {
        // 事件接收端引用后端服务身份，必须先登记服务与目标。
        registerServicesAndTargets();
        loadDynamicServices();
        registerSinks();
        registerEntries();
        l3.start();
        l2.start();
        int targets = l2.management().syncTargets();
        log.info("channel started: tenant={} workspace={} entries={} targets={}",
            properties.tenantRef(), properties.workspaceRef(), properties.entries().size(), targets);
    }

    private void registerSinks() {
        String defaultService = properties.services().isEmpty() ? null
            : properties.services().get(0).serviceRef();
        for (ChannelProperties.Sink sink : properties.sinks()) {
            String token = sink.token() == null ? properties.l3().sinkToken() : sink.token();
            if (token == null || token.isBlank()) {
                throw new IllegalStateException("sink " + sink.sinkRef()
                    + " has no token; set CHANNEL_L3_SINK_TOKEN or channel.sinks[].token");
            }
            long revision = 1;
            if (sink.callbackUrl() != null && !sink.callbackUrl().isBlank()
                    && l3.registry().service(sink.serviceRef()).accessType()==AccessType.CONNECTOR) {
                revision=sink.expectedRevision()+1;pendingConnectorSinks.add(sink);
            } else if (sink.callbackUrl() != null && !sink.callbackUrl().isBlank()) {
                var registered = l3.registerRemoteSink(sink.serviceRef(), sink.sinkRef(), sink.requestKey(),
                    sink.expectedRevision(), sink.receiverId(), sink.callbackUrl(),
                    sink.callbackAuthBindingRef(), true);
                revision = registered.path("revision").longValue();
            }
            l3.events().registerSink(sink.sinkRef(), sink.serviceRef(), token, revision);
        }
        String defaultSink = properties.l3().sinkRef();
        boolean registered = properties.sinks().stream()
            .anyMatch(sink -> sink.sinkRef().equals(defaultSink));
        if (!registered) {
            if (defaultService == null) {
                log.warn("no backend service configured; inbound events cannot be verified until registration");
                return;
            }
            if (properties.l3().sinkToken() == null || properties.l3().sinkToken().isBlank()) {
                log.warn("channel.l3.sink-token is not configured; backend event delivery will be rejected");
                return;
            }
            l3.events().registerSink(defaultSink, defaultService, properties.l3().sinkToken());
        }
    }

    private void registerServicesAndTargets() {
        for (ChannelProperties.Service service : properties.services()) {
            boolean isCloudLite = "w3-cloud-lite".equals(service.adapterId());
            String credRef = isCloudLite ? null : service.credentialRef();
            l3.registry().upsertService(new BackendService(service.serviceRef(), properties.tenantRef(),
                properties.workspaceRef(), service.label(), service.baseUrl(),
                parseAccessType(service.accessType()), credRef, service.enabled(), service.deviceRef()));
            if (isCloudLite) {
                l3.lite().setProtocolMode(service.serviceRef(), com.netlivecowork.channel.l3.L3LiteClient.MODE_LITE_V2);
            }
        }
        for (ChannelProperties.Target target : properties.targets()) {
            l3.registry().upsertTarget(new TargetRegistration(target.targetRef(), properties.tenantRef(),
                properties.workspaceRef(), target.ownerPrincipalRef(), target.serviceRef(), target.sessionId(),
                target.resourceEpoch(), target.label(), target.agentRef(), target.capabilities(),
                parseAvailability(target.availability()), target.bindingRevision(), target.enabled()));
        }
    }

    private void registerEntries() {
        for (ChannelProperties.Entry entry : properties.entries()) {
            EntryConfig config = new EntryConfig(properties.tenantRef(), properties.workspaceRef(),
                entry.entryRef(), entry.name(), entry.adapterType(), entry.configVersion(), 1L,
                entry.accountBindingEpoch(), entry.enabled(),
                entry.settings().isEmpty() ? Json.obj()
                    : Json.mapper().valueToTree(entry.settings()),
                entry.credentials(), connectionPolicy(entry), entry.channelPolicyRef());
            EntryConfig existing = l2.management().findEntry(entry.entryRef());
            if (existing == null) {
                l2.management().createEntry(config, entry.expectedExternalAccountKey());
            } else if (!existing.adapterType().equals(config.adapterType())) {
                log.warn("entry {} adapter type changed in configuration; update it through the management API",
                    entry.entryRef());
            }
        }
    }

    private ConnectionPolicy connectionPolicy(ChannelProperties.Entry entry) {
        if (entry.connectionPolicy() == null || entry.connectionPolicy().isEmpty()) {
            return ConnectionPolicy.defaults();
        }
        var node = Json.mapper().valueToTree(entry.connectionPolicy());
        var defaults = ConnectionPolicy.defaults();
        var reconnectNode = node.path("reconnect");
        Integer maxAttempts = reconnectNode.hasNonNull("maxAttempts")
            ? reconnectNode.path("maxAttempts").asInt() : null;
        return new ConnectionPolicy(node.path("connectTimeoutMs").asLong(defaults.connectTimeoutMs()),
            node.path("probeIntervalMs").asLong(defaults.probeIntervalMs()),
            node.path("probeTimeoutMs").asLong(defaults.probeTimeoutMs()),
            new ConnectionPolicy.Reconnect(reconnectNode.path("enabled").asBoolean(true),
                reconnectNode.path("initialDelayMs").asLong(defaults.reconnect().initialDelayMs()),
                reconnectNode.path("maxDelayMs").asLong(defaults.reconnect().maxDelayMs()), maxAttempts));
    }

    private static AccessType parseAccessType(String value) {
        try {
            return AccessType.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown backend access type: "+value,e);
        }
    }

    private static TargetSummary.Availability parseAvailability(String value) {
        try {
            return TargetSummary.Availability.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            return TargetSummary.Availability.UNKNOWN;
        }
    }

    /** 周期任务：L2 派发/投递/重试与连接监督，L3 回传泵。 */
    public int tick() {
        if(!pendingConnectorSinks.isEmpty() && System.currentTimeMillis()>=nextSinkRetry){
            nextSinkRetry=System.currentTimeMillis()+5_000;
            for(var sink:pendingConnectorSinks){
                var service=l3.registry().service(sink.serviceRef());
                if(service==null || !"online".equals(l3.connectors().state(service.deviceRef())))continue;
                try{
                    var result=l3.registerRemoteSink(sink.serviceRef(),sink.sinkRef(),sink.requestKey(),sink.expectedRevision(),
                        sink.receiverId(),sink.callbackUrl(),sink.callbackAuthBindingRef(),true);
                    l3.events().registerSink(sink.sinkRef(),sink.serviceRef(),sink.token()==null?properties.l3().sinkToken():sink.token(),result.path("revision").asLong());
                    pendingConnectorSinks.remove(sink);
                }catch(RuntimeException ignored){ /* Keep the original registration request for recovery. */ }
            }
        }
        int actions = l2.tick();
        actions += l3.forwardOnce(50);
        return actions;
    }

    public ChannelProperties properties() {
        return properties;
    }

    public L1Registry l1() {
        return l1;
    }

    public L2Module l2() {
        return l2;
    }

    public L3Module l3() {
        return l3;
    }

    public Db db() {
        return db;
    }

    @Override
    public void close() {
        l2.close();
        l3.close();
        db.close();
    }

    /** 可注入的委托端口：L3 在启动后才持有 L2 的持久接管实现。 */
    private static final class DelegatingIntake implements ApplicationIntakePort {
        private volatile ApplicationIntakePort delegate;

        void bind(ApplicationIntakePort delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<IntakeAck> receiveEvent(VerifiedBackendEvent event) {
            ApplicationIntakePort target = delegate;
            if (target == null) {
                return CompletableFuture.completedFuture(IntakeAck.rejected(
                    com.netlivecowork.channel.contract.ChannelError.of(
                        com.netlivecowork.channel.contract.ChannelErrorCode.UNAVAILABLE,
                        "application intake is not ready")));
            }
            return target.receiveEvent(event);
        }

        @Override
        public CompletionStage<IntakeAck> receiveReceipt(ReceiptPacket receipt) {
            ApplicationIntakePort target = delegate;
            if (target == null) {
                return CompletableFuture.completedFuture(IntakeAck.rejected(
                    com.netlivecowork.channel.contract.ChannelError.of(
                        com.netlivecowork.channel.contract.ChannelErrorCode.UNAVAILABLE,
                        "application intake is not ready")));
            }
            return target.receiveReceipt(receipt);
        }
    }
}
