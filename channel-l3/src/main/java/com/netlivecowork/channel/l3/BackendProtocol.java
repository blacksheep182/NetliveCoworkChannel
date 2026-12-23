package com.netlivecowork.channel.l3;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Dedicated personal-text-v1 adapter; service metadata and actual actor are independently verified. */
final class BackendProtocol {
    static final String PREFIX = "/api/v1/channel/v1";
    private static final String V1_FEATURES = "input-semantics-v1,input-receipts-v1,session-workspaces-v1,interactions-v1";
    private record CachedCaps(JsonNode node, Instant expiresAt) {}
    private final BackendTransport client;
    private final BackendIdentityResolver identities;
    private final Clock clock;
    private final Db db;
    private final ServiceCredentialResolver credentials;
    private final java.util.concurrent.ConcurrentHashMap<String, CachedCaps> capsCache = new java.util.concurrent.ConcurrentHashMap<>();
    private L3LiteClient lite;
    BackendProtocol(BackendTransport client, BackendIdentityResolver identities, Clock clock, Db db) {
        this(client, identities, clock, db, ServiceCredentialResolver.NOOP);
    }
    BackendProtocol(BackendTransport client, BackendIdentityResolver identities, Clock clock, Db db,
                    ServiceCredentialResolver credentials) {
        this.client = client; this.identities = identities; this.clock = clock; this.db = db; this.credentials = credentials;
    }
    void bindLite(L3LiteClient lite) { this.lite = lite; }
    L3LiteClient lite() { return lite; }
    BackendIdentityResolver.Registration registration(BackendService service) {
        var r = identities.registration(service.serviceRef());
        if (r == null) throw failure("backend identity adapter is unavailable");
        return r;
    }
    JsonNode rawCapabilities(BackendService service) throws IOException, InterruptedException {
        String mode = lite==null ? null : lite.storedProtocolMode(service.serviceRef());
        if (L3LiteClient.MODE_V1_ROLLED_BACK.equals(mode)) return originalCapabilities(service,false);
        if (L3LiteClient.MODE_LITE_V2.equals(mode)) return originalCapabilities(service,true);
        return rawCapabilities(service, V1_FEATURES + "," + L3LiteClient.LITE_FEATURE);
    }
    JsonNode originalCapabilities(BackendService service, boolean originalLite) throws IOException, InterruptedException {
        return rawCapabilities(service, originalLite ? L3LiteClient.LITE_FEATURE : V1_FEATURES);
    }
    private JsonNode rawCapabilities(BackendService service, String features) throws IOException, InterruptedException {
        String cacheKey = service.serviceRef() + "\0" + (service.baseUrl() == null ? "" : service.baseUrl()) + "\0" + service.accessType() + "\0" + features;
        Instant now = clock.instant();
        CachedCaps cached = capsCache.get(cacheKey);
        if (cached != null && cached.expiresAt().isAfter(now)) {
            return cached.node();
        }
        Map<String, String> headers = new java.util.HashMap<>();
        headers.put("X-Channel-Features", features);
        String capPath = PREFIX + "/capabilities";
        var capDelegation = identities.capabilitiesDelegation(service.serviceRef(), capPath);
        if (capDelegation != null && capDelegation.protectedProof() != null && !capDelegation.protectedProof().isBlank()) {
            headers.put("X-Channel-Delegation", capDelegation.protectedProof());
        }
        JsonNode fresh = successful(client.exchange(service, "GET", capPath, null, headers));
        capsCache.put(cacheKey, new CachedCaps(fresh, now.plusSeconds(30)));
        if (lite != null && L3LiteClient.isLiteCapabilities(fresh)) {
            lite.noteWebSourcesCapability(service.serviceRef(),
                fresh.path("operations").path("web_sources").asBoolean(false));
        }
        return fresh;
    }
    boolean isLite(BackendService service, JsonNode rawCaps) {
        return isLite(service, rawCaps, null);
    }

    boolean isLite(BackendService service, JsonNode rawCaps, String excludeOperationRef) {
        if (lite == null) return false;
        if (lite.isLiteEnabled(service.serviceRef())) return true;
        if (!lite.isRolledBackToV1(service.serviceRef()) && L3LiteClient.isLiteCapabilities(rawCaps)) {
            return Boolean.TRUE.equals(db.tx(c -> {
                if (lite.isLiteEnabled(service.serviceRef())) return Boolean.TRUE;
                if (lite.isRolledBackToV1(service.serviceRef())) return Boolean.FALSE;
                Long inFlight = excludeOperationRef == null
                    ? db.queryOne("""
                        SELECT COUNT(*) FROM dispatches
                        WHERE service_ref=? AND ((phase='REGISTERED' AND request_digest IS NOT NULL)
                          OR phase IN ('QUEUED', 'DISPATCHING')
                          OR (phase='SENT_UNKNOWN' AND lease_until IS NOT NULL AND lease_until > ?))
                        """, rs -> rs.getLong(1), service.serviceRef(), clock.instant().toString())
                    : db.queryOne("""
                        SELECT COUNT(*) FROM dispatches
                        WHERE service_ref=? AND operation_ref<>?
                          AND ((phase='REGISTERED' AND request_digest IS NOT NULL)
                            OR phase IN ('QUEUED', 'DISPATCHING')
                            OR (phase='SENT_UNKNOWN' AND lease_until IS NOT NULL AND lease_until > ?))
                        """, rs -> rs.getLong(1), service.serviceRef(), excludeOperationRef, clock.instant().toString());
                if (inFlight != null && inFlight > 0L) {
                    throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,
                        "In-flight legacy dispatches must drain before auto-switching " + service.serviceRef() + " to L3_LITE_V2");
                }
                try {
                    lite.setProtocolMode(service.serviceRef(), L3LiteClient.MODE_LITE_V2);
                } catch (ChannelContractException e) {
                    if (e.code() != ChannelErrorCode.INVALID_ARGUMENT) throw e;
                }
                return Boolean.TRUE;
            }));
        }
        return false;
    }

    boolean hasRegisteredSink(BackendService service) {
        Long count = db.queryOne("SELECT COUNT(*) FROM event_sink_registrations WHERE service_ref=?",
            rs -> rs.getLong(1), service.serviceRef());
        return count != null && count > 0L;
    }

    String dispatchDigest(String operationRef, TrustedCall call) {
        return binding(operationRef, call, "request_digest");
    }
    JsonNode capabilities(BackendService service) throws IOException, InterruptedException {
        return validateV1Capabilities(service, rawCapabilities(service));
    }
    JsonNode validateV1Capabilities(BackendService service, JsonNode n) {
        if (L3LiteClient.isLiteCapabilities(n)) throw failure("V1 capabilities are unavailable");
        var r = registration(service);
        Json.onlyFields(n, "protocol_version", "profile", "backend_id", "features", "limits", "retention", "auth");
        require("1".equals(Json.text(n,"protocol_version")) && "personal-text-v1".equals(Json.text(n,"profile"))
            && r.backendId().equals(Json.text(n,"backend_id")), "backend protocol identity mismatch");
        for (String f : new String[]{"resource_facts","delegated_calls","session_read","message_submit",
            "request_lookup","event_push","event_replay"}) require(n.path("features").path(f).isBoolean()
                && n.path("features").path(f).booleanValue(), "required backend feature is unavailable");
        require("bearer".equals(n.path("auth").path("service").asText())
            && "backend-adapter".equals(n.path("auth").path("delegation").asText())
            && r.adapterId().equals(n.path("auth").path("adapter_id").asText()), "backend authentication adapter mismatch");
        require(n.path("retention").path("request_min_seconds").asLong() > 0
            && n.path("retention").path("acked_event_min_seconds").asLong() > 0,
            "backend retention contract is unavailable");
        return n;
    }
    /** L3-lite 合成归属证据的新鲜度窗口（v2.32）；撤权与断连仍即时生效。 */
    static final java.time.Duration LITE_OWNERSHIP_TTL = java.time.Duration.ofSeconds(180);

    TargetOwnership facts(BackendService service, TargetRegistration target) throws IOException, InterruptedException {
        return facts(service, target, rawCapabilities(service));
    }
    TargetOwnership facts(BackendService service, TargetRegistration target, JsonNode rawCaps) throws IOException, InterruptedException {
        return facts(service, target, rawCaps, isLite(service, rawCaps));
    }
    TargetOwnership facts(BackendService service, TargetRegistration target, JsonNode rawCaps, boolean liteMode) throws IOException, InterruptedException {
        return facts(service, target, rawCaps, liteMode, null);
    }
    TargetOwnership facts(BackendService service, TargetRegistration target, JsonNode rawCaps, boolean liteMode, TrustedCall call) throws IOException, InterruptedException {
        var r = registration(service);
        if (liteMode) {
            var caps = lite.parseCapabilities(rawCaps);
            require(r.backendId().equals(caps.backendId()), "backend protocol identity mismatch");
            var detail = lite.sessionDetail(service, target, call);
            String principal = identities.principalRef(service.serviceRef(), detail.ownerIssuer(), detail.ownerSubject());
            require(principal != null && !principal.isBlank(), "backend owner cannot be mapped");
            return new TargetOwnership(target.targetRef(), principal,
                r.backendId() + "/" + target.sessionId() + "/" + detail.resourceEpoch(),
                detail.resourceEpoch(), detail.resourceEpoch(), clock.instant().plus(LITE_OWNERSHIP_TTL));
        }
        validateV1Capabilities(service, rawCaps);
        JsonNode n = successful(client.exchange(service,"GET",sessionPath(target.sessionId()) + "/facts",null,
            epoch(target.resourceEpoch())));
        Json.onlyFields(n,"backend_id","tenant_id","workspace_id","session_id","resource_epoch","owner",
            "revision","observed_at","valid_until","capabilities","delegation");
        require(r.backendId().equals(Json.text(n,"backend_id")) && r.tenantId().equals(Json.text(n,"tenant_id"))
            && r.workspaceId().equals(Json.text(n,"workspace_id")) && target.sessionId().equals(Json.text(n,"session_id"))
            && target.resourceEpoch() == Json.reqLong(n,"resource_epoch"), "backend resource identity mismatch");
        Instant expiry = Instant.parse(Json.text(n,"valid_until"));
        require(expiry.isAfter(clock.instant()) && !Instant.parse(Json.text(n,"observed_at")).isAfter(expiry),
            "backend facts have expired");
        long revision = Json.reqLong(n,"revision");
        require(revision > 0, "invalid backend ownership revision");
        JsonNode owner = Json.obj(n,"owner");
        Json.onlyFields(owner,"subject_issuer","subject");
        String principal = identities.principalRef(service.serviceRef(),Json.text(owner,"subject_issuer"),Json.text(owner,"subject"));
        require(principal != null && !principal.isBlank(), "backend owner cannot be mapped");
        return new TargetOwnership(target.targetRef(),principal,
            r.backendId() + "/" + target.sessionId() + "/" + target.resourceEpoch() + "/" + revision,
            target.resourceEpoch(),revision,expiry);
    }
    /**
     * 对同一在线 L3-lite 服务的多个目标走单次批量 GET /sessions?include_details=true 核验归属；
     * 若宿主未返回 session_details，则调用方可回退逐目标 facts。返回 null 表示未命中批量快速路径。
     */
    List<TargetOwnership> bulkLiteFacts(BackendService service, List<TargetRegistration> targets,
                                        JsonNode rawCaps, TrustedCall call) throws IOException, InterruptedException {
        if (lite == null || targets == null || targets.isEmpty()) return List.of();
        var r = registration(service);
        var caps = lite.parseCapabilities(rawCaps);
        require(r.backendId().equals(caps.backendId()), "backend protocol identity mismatch");
        if (!caps.sessionRead()) return null;
        var allowed = lite.listAllowed(service, true, call);
        if (!r.backendId().equals(allowed.backendId()) || allowed.sessionDetails() == null) {
            return null;
        }
        Map<String, L3LiteClient.SessionSummaryDetail> bySession = new HashMap<>(allowed.sessionDetails().size());
        for (var detail : allowed.sessionDetails()) {
            bySession.put(detail.sessionId(), detail);
        }
        Instant validUntil = clock.instant().plus(LITE_OWNERSHIP_TTL);
        List<TargetOwnership> facts = new ArrayList<>(targets.size());
        for (var target : targets) {
            var detail = bySession.get(target.sessionId());
            if (detail == null) continue;
            if (!r.backendId().equals(detail.backendId())
                    || !r.tenantId().equals(detail.tenantId())
                    || !r.workspaceId().equals(detail.workspaceId())
                    || target.resourceEpoch() != detail.resourceEpoch()) {
                continue;
            }
            String principal = identities.principalRef(service.serviceRef(), detail.ownerIssuer(), detail.ownerSubject());
            if (principal == null || principal.isBlank()) continue;
            facts.add(new TargetOwnership(target.targetRef(), principal,
                r.backendId() + "/" + target.sessionId() + "/" + detail.resourceEpoch(),
                detail.resourceEpoch(), detail.resourceEpoch(), validUntil));
        }
        return List.copyOf(facts);
    }

    SessionCreationBackend creationBackend(BackendRegistry registry,String sink, LiteEventPump eventPump) {
        return new SessionCreationBackend(db,clock,client,identities,registry,this,sink,eventPump);
    }
    SessionWorkspace workspace(BackendService service,String id,String label,boolean canCreate) {
        if(!id.matches("ws-[a-f0-9]{32}") && !id.matches("ws_[a-f0-9]{24}"))throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid workspace identity");
        String ref="sws-"+com.netlivecowork.channel.infra.Digests.sha256(service.serviceRef()+"\u0000"+registration(service).backendId()+"\u0000"+id);
        String location = service.accessType() == AccessType.CLOUD ? "cloud" : "local";
        return new SessionWorkspace(ref,label,canCreate,location);
    }
    OwnedSessionCatalog.Discovery discoverOwnedSessions(BackendRegistry registry, TrustedCall call)
            throws IOException, InterruptedException {
        return new OwnedSessionCatalog(client,identities,clock,registry,this).discover(call);
    }
    com.netlivecowork.channel.contract.SessionAccess.Manager sessionManager(BackendService service,String proof) throws IOException,InterruptedException {
        if(service==null || !service.enabled() || proof==null || proof.isBlank() || proof.length()>2048)
            throw new com.netlivecowork.channel.contract.ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"Current CoWork W3 authentication is required");
        var rawCaps=rawCapabilities(service);
        if(isLite(service, rawCaps)) {
            var reg=registration(service);
            var caps=lite.parseCapabilities(rawCaps);
            require(reg.backendId().equals(caps.backendId()),"backend protocol identity mismatch");
            var reply=client.exchange(service,"GET",PREFIX+"/principal",null,Map.of("X-Channel-Delegation",proof));
            if(reply.status()==401 || reply.status()==403)
                throw new com.netlivecowork.channel.contract.ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"Current CoWork W3 authentication is required");
            var body=successful(reply);
            Json.onlyFields(body,"backend_id","subject_issuer","subject");
            String issuer=Json.text(body,"subject_issuer"), uid=Json.text(body,"subject");
            if(!reg.backendId().equals(Json.text(body,"backend_id")) || uid.isBlank())
                throw new com.netlivecowork.channel.contract.ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"This actual CoWork user has no registered Channel identity");
            String principal=identities.principalRef(service.serviceRef(),issuer,uid);
            if(principal==null)
                throw new com.netlivecowork.channel.contract.ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"This actual CoWork user has no registered Channel identity");
            return new com.netlivecowork.channel.contract.SessionAccess.Manager(principal,com.netlivecowork.channel.infra.Ids.next("cowork-auth"),clock.instant().plusSeconds(30),issuer,uid);
        }
        var supported=validateV1Capabilities(service, rawCaps);
        require(supported.path("features").path("session_catalog").asBoolean(false),"backend session catalog is unavailable");
        var reply=client.exchange(service,"GET",PREFIX+"/session-catalog",null,Map.of("X-Channel-Delegation",proof));
        if(reply.status()==401 || reply.status()==403)throw new com.netlivecowork.channel.contract.ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"Current CoWork W3 authentication is required");
        var body=successful(reply);Json.onlyFields(body,"backend_id","principal","items","next_cursor");
        var identity=Json.obj(body,"principal");Json.onlyFields(identity,"subject_issuer","subject");
        String issuer=Json.text(identity,"subject_issuer"),subject=Json.text(identity,"subject");
        String principal=identities.principalRef(service.serviceRef(),issuer,subject);
        if(!registration(service).backendId().equals(Json.text(body,"backend_id")) || principal==null)
            throw new com.netlivecowork.channel.contract.ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"This actual CoWork user has no registered Channel identity");
        return new com.netlivecowork.channel.contract.SessionAccess.Manager(principal,com.netlivecowork.channel.infra.Ids.next("cowork-auth"),clock.instant().plusSeconds(30),issuer,subject);
    }
    record Authorized(Map<String,String> headers, String digest) {}

    Authorized authorizeGroup(BackendService service, TrustedCall call, String sessionId, long epoch,
                              String method, String path, JsonNode body, String requestKey) {
        var group = call.group();
        var r = registration(service);
        require(group != null && "w3-desktop-session".equals(r.adapterId())
            && call.principalRef().equals(identities.principalRef(service.serviceRef(), "w3", group.subject())),
            "Invalid WeLink group delegation actor or Host");
        String secret = service.credentialRef() == null ? null : credentials.resolve(service.credentialRef());
        require(secret != null && !secret.isBlank(), "Group Host credential is unavailable");
        long expires = clock.instant().plusSeconds(30).getEpochSecond();
        if (call.deadline() != null) expires = Math.min(expires, call.deadline().getEpochSecond());
        var claims = Json.obj().put("kind", "welink-group-v1").put("backend", r.backendId()).put("client", r.clientId())
            .put("tenant", r.tenantId()).put("workspace", r.workspaceId()).put("session", sessionId).put("epoch", epoch)
            .put("group", group.groupRef()).put("revision", group.revision()).put("owner", group.owner())
            .put("actor", group.subject()).put("action", group.action()).put("method", method).put("path", path)
            .put("key", requestKey).put("body", ProtocolJson.digest(body)).put("expires", expires);
        try {
            byte[] raw = Json.write(claims).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            var mac = javax.crypto.Mac.getInstance("HmacSHA256");
            mac.init(new javax.crypto.spec.SecretKeySpec(secret.getBytes(java.nio.charset.StandardCharsets.UTF_8), "HmacSHA256"));
            String token = java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(raw) + "."
                + java.util.HexFormat.of().formatHex(mac.doFinal(raw));
            claims.remove("expires");
            return new Authorized(Map.of("X-Expected-Resource-Epoch", Long.toString(epoch),
                "X-Channel-Group-Delegation", token), "group:" + ProtocolJson.digest(claims));
        } catch (java.security.GeneralSecurityException error) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Group Host delegation is unavailable");
        }
    }

    OperationLookup lookupGroup(BackendService service, TargetRegistration target, Dispatch row, TrustedCall call,
                                DispatchStore dispatches) throws IOException, InterruptedException {
        require(target != null && row.matches(new TargetResolver.Resolved(target, service)), "Original group resource changed");
        boolean interaction = row.commandType() == CommandType.INTERACTION_RESPOND;
        String action = interaction ? "interaction.respond" : "message.submit";
        String path = PREFIX + "/receipts/" + PythonBackendClient.encode(row.requestKey());
        String subject = call.group().subject();
        var auth = authorizeGroup(service, call, row.sessionId(), row.resourceEpoch(), "GET", path, Json.obj(), row.requestKey());
        JsonNode response = successful(client.exchange(service, "GET", path + "?action=" + action + "&principal="
            + PythonBackendClient.encode(subject) + "&session_id=" + PythonBackendClient.encode(row.sessionId()), null, auth.headers()));
        if (interaction) return liteInteractionResult(response, row, call, subject, dispatches);
        return liteMessageResult(response, row, call, subject, dispatches);
    }
    Authorized authorize(BackendService service, TargetRegistration target, TrustedCall call, String action,
                         String method, String path, JsonNode body, String requestKey) {
        var r = registration(service);
        var binding = new BackendCallBinding(r.backendId(),r.clientId(),r.tenantId(),r.workspaceId(),
            target.sessionId(),target.resourceEpoch(),action,method,path,ProtocolJson.digest(body),requestKey);
        var proof = identities.obtain(call,binding);
        require(proof != null && proof.protectedProof() != null && !proof.protectedProof().isBlank()
            && proof.validUntil() != null && proof.validUntil().isAfter(clock.instant()), "execution delegation is unavailable");
        require(call.principalRef().equals(identities.principalRef(service.serviceRef(),proof.subjectIssuer(),proof.subject())),
            "execution delegation actor does not match trusted call");
        var digestBody = Json.obj().put("backend_id",r.backendId()).put("client_id",r.clientId())
            .put("tenant_id",r.tenantId()).put("workspace_id",r.workspaceId()).put("session_id",target.sessionId())
            .put("resource_epoch",target.resourceEpoch()).put("subject_issuer",proof.subjectIssuer())
            .put("subject",proof.subject()).put("action",action);
        digestBody.set("body",body);
        return new Authorized(Map.of("X-Expected-Resource-Epoch",Long.toString(target.resourceEpoch()),
            "X-Channel-Delegation",proof.protectedProof()),ProtocolJson.digest(digestBody));
    }
    void bind(Dispatch row, TrustedCall call, Authorized auth, String sink, ReceiptPacket accepted) {
        Long registeredRevision = db.queryOne("SELECT revision FROM event_sink_registrations WHERE sink_ref=? AND service_ref=?",
            rs -> rs.getLong(1), sink, row.serviceRef());
        db.update("""
            UPDATE dispatches SET tenant_ref=?, workspace_ref=?, principal_ref=?, request_digest=?,
              sink_ref=?, backend_id=?, client_id=?, accepted_receipt=?, sink_revision=?
            WHERE operation_ref=? AND request_digest IS NULL
            """, call.tenantRef(), call.workspaceRef(), call.principalRef(), auth.digest(), sink,
            registrationFor(row).backendId(), registrationFor(row).clientId(), ReceiptCodec.encode(accepted),
            registeredRevision == null ? 0L : registeredRevision, row.operationRef());
        String digest = binding(row.operationRef(), call, "request_digest");
        require(auth.digest().equals(digest), "original execution identity or request changed");
    }
    // Registration is persisted at first acceptance boundary; lookup never silently switches backend/client.
    private BackendIdentityResolver.Registration registrationFor(Dispatch row) {
        var r = identities.registration(row.serviceRef());
        if (r == null) throw failure("backend identity adapter is unavailable");
        return r;
    }
    private String binding(String operationRef, TrustedCall call, String column) {
        return db.queryOne("SELECT " + column + " FROM dispatches WHERE operation_ref=?"
            + " AND tenant_ref=? AND workspace_ref=? AND principal_ref=?", rs -> rs.getString(1), operationRef,
            call.tenantRef(), call.workspaceRef(), call.principalRef());
    }

    void bindInteraction(String operation, String interaction) {
        db.update("UPDATE dispatches SET interaction_ref=? WHERE operation_ref=? AND (interaction_ref IS NULL OR interaction_ref=?)", interaction, operation, interaction);
    }

    L3LiteClient.SessionDetail requireLiteOwner(BackendService service, TargetRegistration target, TrustedCall call)
            throws IOException, InterruptedException {
        var detail = lite.sessionDetail(service, target, call);
        if (!call.principalRef().equals(identities.principalRef(service.serviceRef(),
                detail.ownerIssuer(), detail.ownerSubject()))) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The CoWork session owner changed");
        }
        return detail;
    }

    Authorized authorizeLiteInteraction(BackendService service, TargetRegistration target,
                                        L3LiteClient.SessionDetail owner, TrustedCall call, String path, JsonNode body) {
        var bound = Json.obj().put("backend_id", owner.backendId()).put("session_id", owner.sessionId())
            .put("resource_epoch", owner.resourceEpoch()).put("subject_issuer", owner.ownerIssuer())
            .put("subject", owner.ownerSubject()).put("path", path);
        bound.set("body", body);
        var headers = lite.liteHeaders(service, call, "interaction.respond", "POST", path,
            owner.resourceEpoch(), target.sessionId(), body);
        return new Authorized(headers, "lite:" + ProtocolJson.digest(bound));
    }

    Authorized authorizeLiteMessage(BackendService service, TargetRegistration target,
                                    L3LiteClient.SessionDetail owner, TrustedCall call, String path, JsonNode body) {
        var bound = Json.obj().put("backend_id", owner.backendId()).put("session_id", owner.sessionId())
            .put("resource_epoch", owner.resourceEpoch()).put("subject_issuer", owner.ownerIssuer())
            .put("subject", owner.ownerSubject()).put("path", path);
        bound.set("body", body);
        var headers = lite.liteHeaders(service, call, "message.submit", "POST", path,
            owner.resourceEpoch(), target.sessionId(), body);
        return new Authorized(headers, "lite:" + ProtocolJson.digest(bound));
    }

    OperationLookup lookupInteraction(BackendService service,TargetRegistration target,Dispatch row,TrustedCall call,DispatchStore dispatches)
            throws IOException,InterruptedException {
        require(target!=null && target.resourceEpoch()==row.resourceEpoch(),"Original interaction resource changed");
        require(target!=null&&row.targetRef().equals(target.targetRef())&&row.sessionId().equals(target.sessionId())&&row.resourceEpoch()==target.resourceEpoch(),"Original interaction resource changed");
        var registration=registration(service);
        require(registration.backendId().equals(binding(row.operationRef(),call,"backend_id"))&&registration.clientId().equals(binding(row.operationRef(),call,"client_id")),"Original backend identity changed");
        String digest = binding(row.operationRef(), call, "request_digest");
        if (digest != null && digest.startsWith("lite:")) {
            var owner = requireLiteOwner(service, target, call);
            var receipt = lite.lookupReceipt(service, row.requestKey(), "interaction.respond",
                owner.ownerSubject(), row.sessionId(), row.resourceEpoch(), call);
            return liteInteractionResult(receipt.raw(), row, call, owner.ownerSubject(), dispatches);
        }
        var path=sessionPath(row.sessionId())+"/interaction-responses/"+PythonBackendClient.encode(row.requestKey());
        var auth=authorize(service,target,call,"session.read","GET",path,Json.obj(),null);
        return interactionResult(successful(client.exchange(service,"GET",path,null,auth.headers())),row,call,dispatches);
    }
    OperationLookup lookupResume(BackendService service,TargetRegistration target,Dispatch row,TrustedCall call,DispatchStore dispatches)
            throws IOException,InterruptedException {
        require(target!=null && row.targetRef().equals(target.targetRef())
            && row.sessionId().equals(target.sessionId()) && row.resourceEpoch()==target.resourceEpoch(),
            "Original resume resource changed");
        var registration=registration(service);
        require(registration.backendId().equals(binding(row.operationRef(),call,"backend_id"))
            && registration.clientId().equals(binding(row.operationRef(),call,"client_id")),
            "Original backend identity changed");
        String path=sessionPath(row.sessionId())+"/resumptions/"+PythonBackendClient.encode(row.requestKey());
        var auth=authorize(service,target,call,"session.read","GET",path,Json.obj(),null);
        return resumeResult(successful(client.exchange(service,"GET",path,null,auth.headers())),row,call,dispatches);
    }
    OperationLookup resumeResult(JsonNode node,Dispatch row,TrustedCall call,DispatchStore dispatches) {
        Json.onlyFields(node,"request_key","status","request_digest");
        require(row.requestKey().equals(Json.text(node,"request_key")),"Resume result correlation mismatch");
        String status=Json.text(node,"status");
        if("unknown".equals(status))return unknown(row.operationRef());
        require("accepted".equals(status),"Invalid resume result status");
        require(java.util.Objects.equals(binding(row.operationRef(),call,"request_digest"),Json.text(node,"request_digest")),
            "Resume request digest mismatch");
        var original=ReceiptCodec.decode(binding(row.operationRef(),call,"accepted_receipt"));
        var receipt=new ReceiptPacket(original.version(),com.netlivecowork.channel.infra.Ids.next("receipt"),clock.instant(),
            original.correlation(),original.context(),original.producer(),
            new ReceiptPayload.Completed(new OperationResult.SessionResume(row.targetRef())));
        dispatches.recordAccepted(row.operationRef(),receipt);
        return new OperationLookup(row.operationRef(),DispatchStatus.AGENT_ACCEPTED,receipt,null);
    }

    OperationLookup interactionResult(JsonNode node,Dispatch row,TrustedCall call,DispatchStore dispatches) {
        Json.onlyFields(node,"request_key","status","request_digest","source_event_id");
        require(row.requestKey().equals(Json.text(node,"request_key")),"Interaction result correlation mismatch");
        String status=Json.text(node,"status");require(java.util.Set.of("applied","unknown").contains(status),"Invalid interaction result status");
        if(!"applied".equals(status))return unknown(row.operationRef());
        require(java.util.Objects.equals(binding(row.operationRef(),call,"request_digest"),Json.text(node,"request_digest")),"Interaction result digest mismatch");
        require(Json.text(node,"source_event_id").matches("[A-Za-z0-9._~-]{1,128}"),"Interaction decision evidence is missing");
        return completeInteraction(row, call, dispatches);
    }

    OperationLookup liteInteractionResult(JsonNode node, Dispatch row, TrustedCall call, String subject,
            DispatchStore dispatches) {
        require(row.requestKey().equals(Json.text(node, "request_key"))
            && "interaction.respond".equals(Json.text(node, "action"))
            && row.resourceEpoch() == Json.reqLong(node, "resource_epoch"), "Interaction receipt binding changed");
        String status = Json.text(node, "status");
        if ("unknown".equals(status)) return unknown(row.operationRef());
        require(row.sessionId().equals(Json.text(node, "session_id"))
            && subject.equals(Json.text(node, "principal")), "Interaction receipt owner or session changed");
        JsonNode receipt = Json.obj(node, "receipt");
        require(("channel:" + row.requestKey()).equals(Json.text(receipt, "request_id"))
            && "interaction.respond".equals(Json.text(receipt, "action"))
            && row.sessionId().equals(Json.text(receipt, "session_id"))
            && subject.equals(Json.text(receipt, "owner")), "Native interaction receipt binding changed");
        if ("rejected".equals(status)) {
            require("rejected".equals(Json.text(receipt, "state")), "Native interaction rejection is missing");
            var error = rejectionError(Json.obj(receipt, "error"));
            var original = ReceiptCodec.decode(binding(row.operationRef(), call, "accepted_receipt"));
            var rejected = new ReceiptPacket(original.version(), com.netlivecowork.channel.infra.Ids.next("receipt"),
                clock.instant(), original.correlation(), original.context(), original.producer(),
                new ReceiptPayload.Rejected(error));
            dispatches.recordRejected(row.operationRef(), rejected, error.message());
            return new OperationLookup(row.operationRef(), DispatchStatus.NOT_SENT, rejected, error);
        }
        String reference = binding(row.operationRef(), call, "interaction_ref");
        var expected = db.queryOne("SELECT backend_interaction_id FROM interactions WHERE interaction_ref=? AND target_ref=?",
            rs -> Db.str(rs, "backend_interaction_id"), reference, row.targetRef());
        require("applied".equals(status) && "accepted".equals(Json.text(receipt, "state"))
            && java.util.Set.of("accepted", "rejected").contains(Json.text(receipt, "outcome"))
            && expected != null && expected.equals(Json.text(receipt, "interaction_id"))
            && Json.text(receipt, "source_event_id").matches("[A-Za-z0-9._~-]{1,128}")
            && Json.reqLong(receipt, "interaction_revision") > 0, "Native interaction decision is not confirmed");
        return completeInteraction(row, call, dispatches);
    }

    private OperationLookup completeInteraction(Dispatch row, TrustedCall call, DispatchStore dispatches) {
        var ref=binding(row.operationRef(),call,"interaction_ref");require(ref!=null,"Original interaction binding is missing");
        var original=ReceiptCodec.decode(binding(row.operationRef(),call,"accepted_receipt"));
        var receipt=new ReceiptPacket(original.version(),com.netlivecowork.channel.infra.Ids.next("receipt"),clock.instant(),original.correlation(),original.context(),original.producer(),
            new ReceiptPayload.Completed(new OperationResult.InteractionRespond(ref)));
        dispatches.recordAccepted(row.operationRef(),receipt);
        return new OperationLookup(row.operationRef(),DispatchStatus.AGENT_ACCEPTED,receipt,null);
    }
    OperationLookup lookup(BackendService service, Dispatch row, TrustedCall call, DispatchStore dispatches)
        throws IOException, InterruptedException {
        String digest = binding(row.operationRef(),call,"request_digest");
        require(digest != null,"original execution binding is unavailable");
        var r = registration(service);
        require(r.backendId().equals(binding(row.operationRef(),call,"backend_id"))
            && r.clientId().equals(binding(row.operationRef(),call,"client_id")),"original backend identity changed");
        Map<String,String> headers = new java.util.HashMap<>(epoch(row.resourceEpoch()));
        var caps = rawCapabilities(service);
        if (L3LiteClient.isLiteCapabilities(caps)) {
            var v1 = client.exchange(service,"GET",PREFIX + "/capabilities",null,Map.of("X-Channel-Features","input-receipts-v1"));
            if (v1.status() == 406) return unknown(row.operationRef());
            caps = successful(v1);
            if (L3LiteClient.isLiteCapabilities(caps)) return unknown(row.operationRef());
        }
        if (validateV1Capabilities(service, caps).path("features").path("input_receipts").asBoolean(false))
            headers.put("X-Channel-Features", "input-receipts-v1");
        JsonNode n = successful(client.exchange(service,"GET",sessionPath(row.sessionId()) + "/requests/"
            + PythonBackendClient.encode(row.requestKey()),null,headers));
        return lookupResult(n, row, call, dispatches);
    }
    OperationLookup lookupResult(JsonNode n, Dispatch row, TrustedCall call, DispatchStore dispatches) {
        String digest = binding(row.operationRef(),call,"request_digest");
        require(digest != null,"original execution binding is unavailable");
        require(row.requestKey().equals(Json.text(n,"request_key")), "request lookup correlation mismatch");
        String status = Json.text(n,"status");
        if ("unknown".equals(status)) return unknown(row.operationRef());
        require(digest.equals(Json.text(n,"request_digest")), "request lookup digest mismatch");
        Instant.parse(Json.text(n,"retain_until"));
        if ("accepted".equals(status)) {
            Instant.parse(Json.text(n,"accepted_at"));
            String execution = Json.text(Json.obj(n,"execution"),"state");
            require(java.util.Set.of("pending","accepted","unknown").contains(execution),"invalid execution state");
            ReceiptPacket receipt = ReceiptCodec.decode(binding(row.operationRef(),call,"accepted_receipt"));
            dispatches.recordAccepted(row.operationRef(),receipt);
            return new OperationLookup(row.operationRef(),DispatchStatus.AGENT_ACCEPTED,receipt,null);
        }
        if ("rejected".equals(status)) {
            Json.onlyFields(n,"request_key","request_digest","status","error","retain_until");
            JsonNode error = Json.obj(n,"error");
            ChannelError rejected = rejectionError(error);
            ReceiptPacket original = ReceiptCodec.decode(binding(row.operationRef(),call,"accepted_receipt"));
            ReceiptPacket receipt = new ReceiptPacket(original.version(),
                com.netlivecowork.channel.infra.Ids.next("receipt"),clock.instant(),original.correlation(),
                original.context(),original.producer(),new ReceiptPayload.Rejected(rejected));
            dispatches.recordRejected(row.operationRef(),receipt,rejected.message());
            return new OperationLookup(row.operationRef(),DispatchStatus.NOT_SENT,receipt,rejected);
        }
        // A malformed or unknown response never becomes authority to resend.
        return unknown(row.operationRef());
    }
    OperationLookup lookupLite(BackendService service, TargetRegistration target, Dispatch row, TrustedCall call,
                               DispatchStore dispatches) throws IOException, InterruptedException {
        if (lite == null) return unknown(row.operationRef());
        require(target != null && row.targetRef().equals(target.targetRef())
            && row.sessionId().equals(target.sessionId()) && row.resourceEpoch() == target.resourceEpoch(),
            "Original message resource changed");
        var owner = requireLiteOwner(service, target, call);
        String subject = owner.ownerSubject();
        var looked = lite.lookupReceipt(service, row.requestKey(), "message.submit", subject,
            row.sessionId(), row.resourceEpoch(), call);
        return liteMessageResult(looked.raw(), row, call, subject, dispatches);
    }

    OperationLookup liteMessageResult(JsonNode raw, Dispatch row, TrustedCall call, String subject, DispatchStore dispatches) {
        require(row.requestKey().equals(Json.text(raw, "request_key"))
            && "message.submit".equals(Json.text(raw, "action"))
            && row.resourceEpoch() == Json.reqLong(raw, "resource_epoch"),
            "Message receipt binding changed");
        String status = Json.text(raw, "status");
        if ("unknown".equals(status)) {
            return unknown(row.operationRef());
        }
        require(row.sessionId().equals(Json.text(raw, "session_id"))
            && subject.equals(Json.text(raw, "principal")),
            "Message receipt owner or session changed");
        if ("accepted".equals(status) || "applied".equals(status)) {
            JsonNode nativeReceipt = Json.obj(raw, "receipt");
            require(("channel:" + row.requestKey()).equals(Json.text(nativeReceipt, "request_id"))
                && "message.submit".equals(Json.text(nativeReceipt, "action"))
                && row.sessionId().equals(Json.text(nativeReceipt, "session_id"))
                && subject.equals(Json.text(nativeReceipt, "owner"))
                && java.util.Set.of("accepted", "applied").contains(Json.text(nativeReceipt, "state")),
                "Native message receipt is missing or mismatched");
            String stored = binding(row.operationRef(), call, "accepted_receipt");
            if (stored == null) return unknown(row.operationRef());
            ReceiptPacket receipt = ReceiptCodec.decode(stored);
            dispatches.recordAccepted(row.operationRef(), receipt);
            return new OperationLookup(row.operationRef(), DispatchStatus.AGENT_ACCEPTED, receipt, null);
        }
        if ("rejected".equals(status)) {
            JsonNode nativeReceipt = Json.obj(raw, "receipt");
            require(("channel:" + row.requestKey()).equals(Json.text(nativeReceipt, "request_id"))
                && "message.submit".equals(Json.text(nativeReceipt, "action"))
                && row.sessionId().equals(Json.text(nativeReceipt, "session_id"))
                && subject.equals(Json.text(nativeReceipt, "owner"))
                && "rejected".equals(Json.text(nativeReceipt, "state")),
                "Native message rejection receipt is missing or mismatched");
            JsonNode errNode = Json.obj(nativeReceipt, "error");
            String stored = binding(row.operationRef(), call, "accepted_receipt");
            if (stored == null) return unknown(row.operationRef());
            ChannelError rejected = rejectionError(errNode);
            ReceiptPacket original = ReceiptCodec.decode(stored);
            ReceiptPacket receipt = new ReceiptPacket(original.version(),
                com.netlivecowork.channel.infra.Ids.next("receipt"), clock.instant(), original.correlation(),
                original.context(), original.producer(), new ReceiptPayload.Rejected(rejected));
            dispatches.recordRejected(row.operationRef(), receipt, rejected.message());
            return new OperationLookup(row.operationRef(), DispatchStatus.NOT_SENT, receipt, rejected);
        }
        return unknown(row.operationRef());
    }
    JsonNode registerSink(BackendService service, String sink, String key, long revision, String receiver,
                          String callback, String authBinding, boolean enabled) throws IOException, InterruptedException {
        capabilities(service);
        var body = Json.obj().put("request_key",key).put("expected_revision",revision).put("receiver_id",receiver)
            .put("callback_url",callback).put("callback_auth_binding_ref",authBinding).put("enabled",enabled);
        JsonNode result = successful(client.exchange(service,"PUT",PREFIX + "/event-sinks/" + PythonBackendClient.encode(sink),
            Json.write(body),Map.of()));
        require(sink.equals(Json.text(result,"event_sink_ref")) && receiver.equals(Json.text(result,"receiver_id"))
            && Json.reqLong(result,"revision") > 0,"sink registration correlation mismatch");
        return result;
    }
    JsonNode replay(BackendService service, Dispatch row, TrustedCall call, String replayKey, String cursor, int limit)
        throws IOException, InterruptedException {
        require(binding(row.operationRef(),call,"request_digest") != null,"original execution binding is unavailable");
        require(limit >= 1 && limit <= 1000,"invalid replay page limit");
        var body = Json.obj().put("replay_key",replayKey).put("limit",limit);
        if (cursor != null) body.put("after_cursor",cursor);
        JsonNode result = successful(client.exchange(service,"POST",sessionPath(row.sessionId()) + "/requests/"
            + PythonBackendClient.encode(row.requestKey()) + "/event-replays",Json.write(body),epoch(row.resourceEpoch())));
        require(row.requestKey().equals(Json.text(result,"request_key")) && replayKey.equals(Json.text(result,"replay_key")),
            "replay correlation mismatch");
        return result;
    }
    static boolean accepted(PythonBackendClient.Reply reply, String requestKey) {
        try {
            if (reply.status() == 202) {
                JsonNode n = Json.read(reply.body());
                Json.onlyFields(n,"request_key","status","accepted_at","retain_until");
                return requestKey.equals(Json.text(n,"request_key")) && "accepted".equals(Json.text(n,"status"))
                    && !Instant.parse(Json.text(n,"retain_until")).isBefore(Instant.parse(Json.text(n,"accepted_at")));
            }
            if (reply.status() == 200) {
                JsonNode n = Json.read(reply.body());
                return requestKey.equals(Json.text(n, "request_key"))
                    && "accepted".equals(Json.text(n, "status"))
                    && "message.submit".equals(Json.text(n, "action"))
                    && "accepted".equals(n.path("receipt").path("state").asText(""));
            }
            return false;
        } catch (RuntimeException e) { return false; }
    }
    static boolean definiteRejection(PythonBackendClient.Reply reply, String requestKey) {
        try {
            JsonNode n = Json.read(reply.body());
            Json.onlyFields(n,"error","request_key");
            if (!requestKey.equals(Json.text(n,"request_key"))) return false;
            JsonNode error = Json.obj(n,"error");
            Json.onlyFields(error,"code","message","retryable","retry_after_ms");
            return java.util.Set.of("INVALID_REQUEST","UNSUPPORTED_CONTENT","INTERACTION_PENDING","SESSION_BUSY",
                "CONTENT_TOO_LARGE","UNSUPPORTED_CAPABILITY","RATE_LIMITED","INTERACTION_STALE",
                "INTERACTION_NOT_ACTIONABLE","PERMISSION_DENIED","REQUEST_CONFLICT").contains(Json.text(error,"code"))
                && error.path("retryable").isBoolean() && !Json.text(error,"message").isBlank();
        } catch (RuntimeException e) { return false; }
    }
    /** 仅在关联键/摘要已验证后使用；直接回执与原请求查询必须给出相同的拒绝语义。 */
    static ChannelError rejectionError(JsonNode error) {
        Json.onlyFields(error,"code","message","retryable","retry_after_ms");
        require(error.path("retryable").isBoolean(),"invalid rejection retryability");
        String backendCode = Json.text(error,"code");
        ChannelErrorCode code = switch (backendCode) {
            case "INVALID_REQUEST", "CONTENT_TOO_LARGE" -> ChannelErrorCode.INVALID_ARGUMENT;
            case "INTERACTION_STALE" -> ChannelErrorCode.INTERACTION_STALE;
            case "REQUEST_CONFLICT" -> ChannelErrorCode.REQUEST_CONFLICT;
            case "UNSUPPORTED_CONTENT" -> ChannelErrorCode.UNSUPPORTED_CONTENT;
            case "UNSUPPORTED_CAPABILITY", "INTERACTION_NOT_ACTIONABLE" -> ChannelErrorCode.UNSUPPORTED_CAPABILITY;
            case "SESSION_BUSY", "INTERACTION_PENDING" -> ChannelErrorCode.UNAVAILABLE;
            case "PERMISSION_DENIED", "DELEGATION_UNAVAILABLE" -> ChannelErrorCode.PERMISSION_DENIED;
            case "RATE_LIMITED" -> ChannelErrorCode.RATE_LIMITED;
            default -> throw failure("unrecognized durable rejection");
        };
        String message = Json.text(error,"message");
        if ("INTERACTION_PENDING".equals(backendCode)) message = "会话正在等待人工交互，请先在 CoWork 中完成待处理的交互，再发送消息。";
        if ("SESSION_BUSY".equals(backendCode)) message = "会话仍在运行，暂不接受新一轮消息。请等待本轮完成后再发送。";
        if ("INTERACTION_NOT_ACTIONABLE".equals(backendCode)) message = "该授权出于安全策略不支持在当前渠道批准，请回到 CoWork 桌面端确认，或发送 /reject 拒绝。";
        Long retryAfter = Json.optLong(error,"retry_after_ms",0L);
        require(retryAfter >= 0,"invalid rejection retry delay");
        return new ChannelError(code.name(),message,error.path("retryable").booleanValue(),null,
            retryAfter == 0 ? null : retryAfter);
    }

    static com.netlivecowork.channel.contract.SessionExecutionState sessionExecution(JsonNode body) {
        // Older snapshots may omit execution state; absence must never become an invented idle state.
        if (!body.has("status") && !body.has("revision") && !body.has("observed_at")) return null;
        try {
            Json.onlyFields(body, "session_id", "resource_epoch", "title", "status", "revision", "observed_at", "raw_status", "input", "workspace");
            com.netlivecowork.channel.contract.InputAvailability input = null;
            if (body.has("input")) {
                JsonNode action = Json.obj(body, "input");
                Json.onlyFields(action, "allowed", "mode", "reason");
                require(action.path("allowed").isBoolean(), "invalid input availability");
                input = new com.netlivecowork.channel.contract.InputAvailability(action.path("allowed").booleanValue(),
                    Json.text(action,"mode"), Json.text(action,"reason"));
            }
            return new com.netlivecowork.channel.contract.SessionExecutionState(Json.text(body,"status"),
                Json.reqLong(body,"revision"),Instant.parse(Json.text(body,"observed_at")),Json.optText(body,"raw_status"),input);
        } catch (RuntimeException e) { throw failure("backend session execution snapshot is invalid"); }
    }

    static String sessionPath(String sessionId) { return PREFIX + "/sessions/" + PythonBackendClient.encode(sessionId); }
    static Map<String,String> epoch(long epoch) { return Map.of("X-Expected-Resource-Epoch",Long.toString(epoch)); }
    static JsonNode successful(PythonBackendClient.Reply reply) {
        if (!reply.success()) throw failure("backend protocol request did not succeed");
        return Json.read(reply.body());
    }
    static OperationLookup unknown(String operationRef) {
        return new OperationLookup(operationRef,DispatchStatus.OUTCOME_UNKNOWN,null,
            ChannelErrorCode.OUTCOME_UNKNOWN.error("original backend request remains unresolved"));
    }
    private static void require(boolean condition, String message) { if (!condition) throw failure(message); }
    private static ChannelContractException failure(String message) {
        return new ChannelContractException(ChannelErrorCode.UNAVAILABLE,message);
    }
}
