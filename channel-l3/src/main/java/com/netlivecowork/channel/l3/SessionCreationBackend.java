package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import java.io.IOException;
import java.time.Clock;
import java.util.*;

/** Pre-resource operations. Never guess a backend from a directory or current selection. */
final class SessionCreationBackend {
    private final Db db; private final Clock clock; private final BackendTransport client;
    private final BackendIdentityResolver identities; private final BackendRegistry registry;
    private final BackendProtocol protocol;private final String sink;
    SessionCreationBackend(Db db,Clock clock,BackendTransport client,BackendIdentityResolver identities,
                           BackendRegistry registry,BackendProtocol protocol,String sink) {
        this.db=db;this.clock=clock;this.client=client;this.identities=identities;this.registry=registry;this.protocol=protocol;this.sink=sink;
    }
    private record Workspace(BackendService service,String id,SessionWorkspace summary,long resourceEpoch) {}
    private Map<String,String> headers(BackendService service,TrustedCall call) {
        var identity=identities.catalogIdentity(call,service.serviceRef());
        if(identity==null || identity.validUntil()==null || !identity.validUntil().isAfter(clock.instant())
            || !call.principalRef().equals(identities.principalRef(service.serviceRef(),identity.subjectIssuer(),identity.subject())))
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"Current W3 authentication is required");
        return Map.of("X-Channel-Delegation",identity.protectedProof());
    }
    private List<Workspace> catalog(TrustedCall call) throws IOException,InterruptedException {
        return catalog(call, null);
    }
    private List<Workspace> catalog(TrustedCall call, String serviceRef) throws IOException,InterruptedException {
        var result=new ArrayList<Workspace>();
        for(var service:registry.services(call.tenantRef(),call.workspaceRef())) {
            if (serviceRef != null && !serviceRef.equals(service.serviceRef())) continue;
            if(!service.enabled() || identities.catalogIdentity(call,service.serviceRef())==null)continue;
            var rawCaps=protocol.rawCapabilities(service);
            if(protocol.isLite(service, rawCaps)) {
                var lite=protocol.lite();
                var caps=lite.parseCapabilities(rawCaps);
                if(!protocol.registration(service).backendId().equals(caps.backendId()) || !caps.sessionCreate()) continue;
                var allowed=lite.listAllowed(service);
                if(!protocol.registration(service).backendId().equals(allowed.backendId()))
                    throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid creation workspace catalog");
                var seen=new HashSet<String>();
                for(var ws:allowed.workspaces()) {
                    String id=ws.workspaceId();
                    if((!id.matches("ws-[a-f0-9]{32}") && !id.matches("ws_[a-f0-9]{24}")) || !seen.add(id))
                        throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid workspace identity");
                    result.add(new Workspace(service,id,protocol.workspace(service,id,ws.label(),true),allowed.resourceEpoch()));
                }
                continue;
            }
            if(!protocol.validateV1Capabilities(service, rawCaps).path("features").path("session_create").asBoolean(false))continue;
            var body=BackendProtocol.successful(client.exchange(service,"GET",BackendProtocol.PREFIX+"/creation-workspaces",null,headers(service,call)));
            Json.onlyFields(body,"backend_id","items");
            if(!protocol.registration(service).backendId().equals(Json.text(body,"backend_id")) || !body.path("items").isArray() || body.path("items").size()>200)
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid creation workspace catalog");
            var seen=new HashSet<String>();
            for(var item:body.path("items")) {
                Json.onlyFields(item,"workspace_id","label");String id=Json.text(item,"workspace_id");
                if(!id.matches("ws-[a-f0-9]{32}") || !seen.add(id))throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid workspace identity");
                result.add(new Workspace(service,id,protocol.workspace(service,id,Json.text(item,"label"),true),0L));
            }
        }
        return List.copyOf(result);
    }
    List<SessionWorkspace> workspaces(TrustedCall call) throws IOException,InterruptedException {
        return catalog(call).stream().map(Workspace::summary).toList();
    }
    List<SessionWorkspace> workspaces(TrustedCall call, String service) throws IOException,InterruptedException {
        return catalog(call, service).stream().map(Workspace::summary).toList();
    }
    SessionCreation.Created create(TrustedCall call,String request,String workspace,String prompt,boolean lookupOnly) throws IOException,InterruptedException {
        String key="create-"+Digests.sha256(String.join("\u0000",call.tenantRef(),call.workspaceRef(),call.principalRef(),request));
        String digest=Digests.sha256(Json.write(Json.obj().put("workspace",workspace).put("prompt",prompt)));
        var original=db.queryOne("SELECT service_ref,workspace_id,workspace_ref,digest FROM backend_session_creations WHERE request_key=?",
            r->List.of(r.getString(1),r.getString(2),r.getString(3),r.getString(4)),key);
        if(original!=null && (!original.get(2).equals(workspace)||!original.get(3).equals(digest)))
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,"Original session creation parameters differ");
        Workspace chosen;
        Map<String,String> delegation;
        Long sinkRevision = null;
        boolean liteMode = false;
        try {
            chosen=catalog(call).stream().filter(w->workspace.equals(w.summary().sessionWorkspaceRef())).findFirst()
                .orElseThrow(()->new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Workspace is not authorized for session creation"));
            if(original!=null && (!original.get(0).equals(chosen.service().serviceRef()) || !original.get(1).equals(chosen.id())))
                throw new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT,"Original creation backend changed");
            liteMode = original==null && !lookupOnly ? chosen.resourceEpoch()>0
                : protocol.isLite(chosen.service(), protocol.rawCapabilities(chosen.service()));
            delegation=headers(chosen.service(),call);
            if (!liteMode) {
                sinkRevision=db.queryOne("SELECT revision FROM event_sink_registrations WHERE sink_ref=? AND service_ref=?",r->r.getLong(1),sink,chosen.service().serviceRef());
                if(sinkRevision==null)throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Creation event sink is not registered");
            }
            if(call.deadline()!=null && !clock.instant().isBefore(call.deadline()))
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Creation deadline passed before dispatch");
        } catch(ChannelContractException error) {
            if(original==null && !lookupOnly)throw new SessionCreation.NotStarted(error.code(),error.getMessage());
            throw error;
        } catch(IOException | InterruptedException error) {
            if(original==null && !lookupOnly) {
                if(error instanceof InterruptedException)Thread.currentThread().interrupt();
                throw new SessionCreation.NotStarted(ChannelErrorCode.UNAVAILABLE,"Creation preflight could not reach the host; no creation was dispatched");
            }
            throw error;
        }
        if(original==null && lookupOnly)
            throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN,"No backend dispatch is confirmed; do not resend the creation request");
        boolean register=original==null;
        try (var guard = register && protocol.lite()!=null ? protocol.lite().reserveCreation(chosen.service().serviceRef(), liteMode) : null) {
            return sendOrLookup(call,request,workspace,prompt,key,digest,chosen,delegation,sinkRevision,liteMode,register);
        }
    }

    private SessionCreation.Created sendOrLookup(TrustedCall call,String request,String workspace,String prompt,String key,String digest,
            Workspace chosen,Map<String,String> delegation,Long sinkRevision,boolean liteMode,boolean register)
            throws IOException,InterruptedException {
        boolean send=false;
        Long pinnedEpoch = liteMode ? (chosen.resourceEpoch() > 0L ? chosen.resourceEpoch() : 1L) : null;
        if(register) {
            send = db.update("""
                INSERT INTO backend_session_creations(request_key,service_ref,workspace_id,workspace_ref,digest,resource_epoch)
                VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """, key, chosen.service().serviceRef(), chosen.id(), workspace, digest, pinnedEpoch) == 1;
        }
        var pinned=db.queryOne("SELECT service_ref,workspace_id,workspace_ref,digest FROM backend_session_creations WHERE request_key=?",r->List.of(r.getString(1),r.getString(2),r.getString(3),r.getString(4)),key);
        if(pinned==null || !pinned.equals(List.of(chosen.service().serviceRef(),chosen.id(),workspace,digest)))
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,"Concurrent creation parameters differ from the original request");
        if (liteMode) {
            String session;
            long epoch;
            if (send) {
                var liteBody = Json.obj().put("request_key", key).put("workspace_id", chosen.id()).put("prompt", prompt);
                var liteHeaders = new java.util.HashMap<>(delegation);
                liteHeaders.put("X-Channel-Features", L3LiteClient.LITE_FEATURE);
                liteHeaders.put("X-Expected-Resource-Epoch", String.valueOf(pinnedEpoch));
                liteHeaders.put("Content-Type", "application/json");
                var reply = client.exchange(chosen.service(), "POST", BackendProtocol.PREFIX + "/sessions",
                    Json.write(liteBody), liteHeaders);
                if (!reply.success()) {
                    if (reply.status() >= 400 && reply.status() < 500) {
                        ChannelErrorCode code = switch (reply.status()) {
                            case 401 -> ChannelErrorCode.AUTH_REQUIRED;
                            case 403 -> ChannelErrorCode.PERMISSION_DENIED;
                            case 409 -> ChannelErrorCode.REQUEST_CONFLICT;
                            default -> ChannelErrorCode.INVALID_ARGUMENT;
                        };
                        throw new SessionCreation.NotStarted(code, "宿主确认尚未创建会话，请检查登录、工作空间授权和默认模型配置。");
                    }
                    throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN, "创建结果尚未确认；请核对原请求。");
                }
                var result = Json.read(reply.body());
                session = Json.text(result, "session_id");
                epoch = result.path("resource_epoch").asLong(1L);
            } else {
                var id = identities.catalogIdentity(call, chosen.service().serviceRef());
                String subject = id != null ? id.subject() : call.principalRef();
                Long savedEpoch = db.queryOne("SELECT resource_epoch FROM backend_session_creations WHERE request_key=?",
                    r -> { long v = r.getLong(1); return r.wasNull() ? null : v; }, key);
                long lookupEpoch = (savedEpoch != null && savedEpoch > 0) ? savedEpoch : 0L;
                if (lookupEpoch <= 0L) {
                    try {
                        lookupEpoch = protocol.lite().listAllowed(chosen.service()).resourceEpoch();
                    } catch (RuntimeException ignored) {
                        lookupEpoch = 1L;
                    }
                }
                if (lookupEpoch <= 0L) lookupEpoch = 1L;
                var lookup = protocol.lite().lookupReceipt(chosen.service(), key, "session.create", subject, null, lookupEpoch);
                if ("rejected".equals(lookup.status())) {
                    throw new SessionCreation.NotStarted(ChannelErrorCode.INVALID_ARGUMENT,
                        "宿主确认尚未创建会话，请检查登录、工作空间授权和默认模型配置。");
                }
                if (!"accepted".equals(lookup.status()) && !"applied".equals(lookup.status())) {
                    throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN, "创建结果尚未确认；请核对原请求。");
                }
                session = lookup.sessionId();
                epoch = lookup.raw().path("resource_epoch").asLong(lookupEpoch);
            }
            if (session == null || session.isBlank()) {
                throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN, "Invalid original creation evidence");
            }
            String title = prompt.length() > 60 ? prompt.substring(0, 60) : prompt;
            var registration = registry.discoveredTarget(call, chosen.service(), session, epoch, title);
            if (!registration.enabled()) throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Created resource registration is disabled");
            String target = registration.targetRef();
            var ownership = protocol.facts(chosen.service(), registration);
            if (!call.principalRef().equals(ownership.ownerPrincipalRef()))
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Created session owner does not match the actual caller");
            long finalEpoch = epoch;
            db.tx(c -> {
                db.update("UPDATE backend_session_creations SET target_ref=COALESCE(target_ref,?), operation_ref=COALESCE(operation_ref,?), resource_epoch=COALESCE(resource_epoch,?) WHERE request_key=?",
                    target, request, finalEpoch, key);
                registry.upsertTarget(registration);
                return null;
            });
            return new SessionCreation.Created(new SessionSummary(target, title, null, true, null, chosen.summary()), ownership);
        }
        var body=Json.obj().put("request_key",key).put("workspace_id",chosen.id()).put("user_prompt",prompt);
        var reply=client.exchange(chosen.service(),send?"POST":"GET",BackendProtocol.PREFIX+(send?"/sessions":"/session-creations/"+key),
            send?Json.write(body):null,delegation);
        if(!reply.success()) {
            var error=Json.read(reply.body());
            ChannelErrorCode code=reply.status()==401?ChannelErrorCode.AUTH_REQUIRED:reply.status()==403?ChannelErrorCode.PERMISSION_DENIED:ChannelErrorCode.INVALID_ARGUMENT;
            if("not_started".equals(error.path("creation_outcome").asText()))
                throw new SessionCreation.NotStarted(code,"宿主确认尚未创建会话，请检查登录、工作空间授权和默认模型配置。");
            throw new ChannelContractException(reply.status()==401 || reply.status()==403?code:ChannelErrorCode.OUTCOME_UNKNOWN,
                "创建结果尚未确认；请恢复登录或授权后核对原请求。");
        }
        var result=Json.read(reply.body());Json.onlyFields(result,"backend_id","request_key","session_id","resource_epoch","workspace_id","title","status");
        if(!key.equals(Json.text(result,"request_key")) || !protocol.registration(chosen.service()).backendId().equals(Json.text(result,"backend_id"))
            || !chosen.id().equals(Json.text(result,"workspace_id")) || !"completed".equals(Json.text(result,"status")))
            throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN,"Invalid original creation evidence");
        String session=Json.text(result,"session_id"),title=Json.text(result,"title");long epoch=Json.reqLong(result,"resource_epoch");
        var registration=registry.discoveredTarget(call,chosen.service(),session,epoch,title);
        if(!registration.enabled())throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Created resource registration is disabled");
        String target=registration.targetRef();
        var ownership=protocol.facts(chosen.service(),registration);
        if(!call.principalRef().equals(ownership.ownerPrincipalRef()))throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Created session owner does not match the actual caller");
        registry.upsertTarget(registration);
        db.update("UPDATE backend_session_creations SET target_ref=COALESCE(target_ref,?), operation_ref=COALESCE(operation_ref,?), sink_ref=COALESCE(sink_ref,?), sink_revision=COALESCE(sink_revision,?), resource_epoch=COALESCE(resource_epoch,?) WHERE request_key=?",
            target, request, sink, sinkRevision, epoch, key);
        var observed=client.exchange(chosen.service(),"POST",BackendProtocol.PREFIX+"/session-creations/"+key+"/observe",
            Json.write(Json.obj().put("event_sink_ref",sink)),headers(chosen.service(),call));
        if(!observed.success() || !"committed".equals(Json.read(observed.body()).path("status").asText()))
            throw new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN,"Created session observation is not confirmed; query the original request");
        return new SessionCreation.Created(new SessionSummary(target,title,null,true,null,chosen.summary()),ownership);
    }
}
