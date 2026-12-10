package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import java.io.IOException;
import java.time.Clock;
import java.util.*;

/** Pre-resource operations. Never guess a backend from a directory or current selection. */
final class SessionCreationBackend {
    private final LiteEventPump eventPump;
    private final Db db; private final Clock clock; private final BackendTransport client;
    private final BackendIdentityResolver identities; private final BackendRegistry registry;
    private final BackendProtocol protocol;private final String sink;
    SessionCreationBackend(Db db,Clock clock,BackendTransport client,BackendIdentityResolver identities,
                           BackendRegistry registry,BackendProtocol protocol,String sink, LiteEventPump eventPump) {
        this.eventPump = eventPump;
        this.db=db;this.clock=clock;this.client=client;this.identities=identities;this.registry=registry;this.protocol=protocol;this.sink=sink;
    }
    private record Workspace(BackendService service,String id,SessionWorkspace summary,long resourceEpoch,JsonNode capabilities) {}
    // Only a routing hint. The chosen service must still authorize the workspace on every call.
    private final Map<String,Set<String>> workspaceRefs = new java.util.concurrent.ConcurrentHashMap<>();
    private BackendIdentityResolver.Delegation creationIdentity(BackendService service,TrustedCall call) {
        var identity=identities.catalogIdentity(call,service.serviceRef());
        if(identity==null || identity.validUntil()==null || !identity.validUntil().isAfter(clock.instant())
            || !call.principalRef().equals(identities.principalRef(service.serviceRef(),identity.subjectIssuer(),identity.subject())))
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"Current W3 authentication is required");
        return identity;
    }
    private Map<String,String> headers(BackendService service,TrustedCall call) {
        return Map.of("X-Channel-Delegation",creationIdentity(service,call).protectedProof());
    }
    private List<Workspace> catalog(TrustedCall call) throws IOException,InterruptedException {
        return catalog(call, null);
    }
    private List<Workspace> catalog(TrustedCall call, String serviceRef) throws IOException,InterruptedException {
        var result=new ArrayList<Workspace>();
        int attempted = 0;
        int succeeded = 0;
        Exception lastError = null;
        for(var service:registry.services(call.tenantRef(),call.workspaceRef())) {
            if (serviceRef != null && !serviceRef.equals(service.serviceRef())) continue;
            if (!service.enabled() || identities.catalogIdentity(call, service.serviceRef()) == null) continue;
            attempted++;
            try {
                var items=catalogOn(call,service,null);
                workspaceRefs.put(service.serviceRef(),items.stream().map(w->w.summary().sessionWorkspaceRef()).collect(java.util.stream.Collectors.toUnmodifiableSet()));
                result.addAll(items);
                succeeded++;
            } catch (IOException | ChannelContractException error) {
                if (serviceRef != null) throw error;
                lastError = error;
            }
        }
        if (attempted > 0 && succeeded == 0 && lastError != null) {
            if (lastError instanceof IOException io) throw io;
            if (lastError instanceof ChannelContractException cce) throw cce;
        }
        return List.copyOf(result);
    }
    private List<Workspace> catalogOn(TrustedCall call, BackendService service, Boolean originalLite) throws IOException,InterruptedException {
        var result=new ArrayList<Workspace>();
        if(!service.enabled() || identities.catalogIdentity(call,service.serviceRef())==null)return List.of();
        var rawCaps=originalLite==null ? protocol.rawCapabilities(service) : protocol.originalCapabilities(service,originalLite);
        if(originalLite==null ? protocol.isLite(service, rawCaps) : originalLite) {
            var lite=protocol.lite();
            var caps=lite.parseCapabilities(rawCaps);
            if(!protocol.registration(service).backendId().equals(caps.backendId()) || !caps.sessionCreate()) return List.of();
            var allowed=lite.listAllowed(service, false, call);
            if(!protocol.registration(service).backendId().equals(allowed.backendId()))
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid creation workspace catalog");
            var seen=new HashSet<String>();
            for(var ws:allowed.workspaces()) {
                String id=ws.workspaceId();
                if((!id.matches("ws-[a-f0-9]{32}") && !id.matches("ws_[a-f0-9]{24}")) || !seen.add(id))
                    throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid workspace identity");
                result.add(new Workspace(service,id,protocol.workspace(service,id,ws.label(),true),allowed.resourceEpoch(),rawCaps));
            }
            return result;
        }
        if(!protocol.validateV1Capabilities(service, rawCaps).path("features").path("session_create").asBoolean(false))return List.of();
        var body=BackendProtocol.successful(client.exchange(service,"GET",BackendProtocol.PREFIX+"/creation-workspaces",null,headers(service,call)));
        Json.onlyFields(body,"backend_id","items");
        if(!protocol.registration(service).backendId().equals(Json.text(body,"backend_id")) || !body.path("items").isArray() || body.path("items").size()>200)
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid creation workspace catalog");
        var seen=new HashSet<String>();
        for(var item:body.path("items")) {
            Json.onlyFields(item,"workspace_id","label");String id=Json.text(item,"workspace_id");
            if((!id.matches("ws-[a-f0-9]{32}") && !id.matches("ws_[a-f0-9]{24}")) || !seen.add(id))throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid workspace identity");
            result.add(new Workspace(service,id,protocol.workspace(service,id,Json.text(item,"label"),true),0L,rawCaps));
        }
        return result;
    }
    private Workspace findWorkspace(TrustedCall call,String ref,String pinnedService,Boolean originalLite) throws IOException,InterruptedException {
        Exception unavailable=null;
        var services=registry.services(call.tenantRef(),call.workspaceRef());
        if(pinnedService==null) {
            for(var service:services) if(workspaceRefs.getOrDefault(service.serviceRef(),Set.of()).contains(ref)) {
                pinnedService=service.serviceRef();
                break;
            }
        }
        for(var service:services) {
            if(pinnedService!=null && !pinnedService.equals(service.serviceRef())) continue;
            try {
                for(var item:catalogOn(call,service,originalLite))
                    if(ref.equals(item.summary().sessionWorkspaceRef())) return item;
            } catch(IOException | ChannelContractException error) {
                if(pinnedService!=null) throw error;
                if(unavailable==null) unavailable=error;
            }
        }
        if(unavailable instanceof IOException io) throw io;
        if(unavailable instanceof ChannelContractException contract) throw contract;
        throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Workspace is not authorized for session creation");
    }
    List<SessionWorkspace> workspaces(TrustedCall call) throws IOException,InterruptedException {
        return catalog(call).stream().map(Workspace::summary).toList();
    }
    List<SessionWorkspace> workspaces(TrustedCall call, String service) throws IOException,InterruptedException {
        return catalog(call, service).stream().map(Workspace::summary).toList();
    }
    SessionCreation.Created create(TrustedCall call,String request,String workspace,String prompt,boolean lookupOnly) throws IOException,InterruptedException {
        String key="create-"+Digests.sha256(String.join("\u0000",call.tenantRef(),call.workspaceRef(),call.principalRef(),request));
        var shape = Json.obj().put("workspace", workspace).put("prompt", prompt);
        if (call.group() != null) shape.put("group", call.group().groupRef()).put("revision", call.group().revision());
        String digest=Digests.sha256(Json.write(shape));
        var original=db.queryOne("SELECT service_ref,workspace_id,workspace_ref,digest,protocol_mode,sink_ref,resource_epoch FROM backend_session_creations WHERE request_key=?", r->{
            String mode=r.getString("protocol_mode");
            // Older completed V1 records have a sink. Lite records pinned the epoch before sending.
            if(mode==null && r.getString("sink_ref")!=null) mode=L3LiteClient.MODE_V1;
            if(mode==null && r.getObject("resource_epoch")!=null) mode=L3LiteClient.MODE_LITE_V2;
            return new Original(r.getString(1),r.getString(2),r.getString(3),r.getString(4),mode);
        },key);
        if(original!=null && (!original.workspace().equals(workspace)||!original.digest().equals(digest)))
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,"Original session creation parameters differ");
        if(original==null && lookupOnly) throw invalidCreationEvidence();
        if(original!=null && original.mode()==null) {
            // Pre-migration rows without a sink or epoch may belong to either protocol. Neither path resends.
            try { return dispatch(call,request,workspace,prompt,key,digest,original,false); }
            catch(ChannelContractException e) {
                if(!(e instanceof SessionCreation.NotStarted) && e.code()!=ChannelErrorCode.OUTCOME_UNKNOWN
                    && e.code()!=ChannelErrorCode.UNAVAILABLE && e.code()!=ChannelErrorCode.INVALID_ARGUMENT
                    && e.code()!=ChannelErrorCode.UNSUPPORTED_CAPABILITY) throw e;
            }
            return dispatch(call,request,workspace,prompt,key,digest,original,true);
        }
        return dispatch(call,request,workspace,prompt,key,digest,original,
            original==null ? null : L3LiteClient.MODE_LITE_V2.equals(original.mode()));
    }
    private record Original(String service,String id,String workspace,String digest,String mode) {}
    private SessionCreation.Created dispatch(TrustedCall call,String request,String workspace,String prompt,String key,String digest,
            Original original,Boolean originalLite) throws IOException,InterruptedException {
        Workspace chosen;
        Map<String,String> delegation;
        String subject;
        Long sinkRevision = null;
        boolean liteMode = false;
        try {
            chosen=findWorkspace(call,workspace,original==null?null:original.service(),originalLite);
            if(original!=null && !original.id().equals(chosen.id()))
                throw new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT,"Original creation backend changed");
            liteMode = chosen.resourceEpoch()>0;
            if (call.group() != null && (!liteMode || !chosen.capabilities().path("operations").path("welink_group_v1").asBoolean()))
                throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,"Desktop Host group creation is unavailable");
            var identity=creationIdentity(chosen.service(),call);
            subject=identity.subject();
            delegation=Map.of("X-Channel-Delegation",identity.protectedProof());
            if (!liteMode) {
                sinkRevision=db.queryOne("SELECT revision FROM event_sink_registrations WHERE sink_ref=? AND service_ref=?",r->r.getLong(1),sink,chosen.service().serviceRef());
                if(sinkRevision==null)throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Creation event sink is not registered");
            }
            if(call.deadline()!=null && !clock.instant().isBefore(call.deadline()))
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Creation deadline passed before dispatch");
        } catch(ChannelContractException error) {
            if(original==null)throw new SessionCreation.NotStarted(error.code(),error.getMessage());
            throw error;
        } catch(IOException | InterruptedException error) {
            if(original==null) {
                if(error instanceof InterruptedException)Thread.currentThread().interrupt();
                throw new SessionCreation.NotStarted(ChannelErrorCode.UNAVAILABLE,"Creation preflight could not reach the host; no creation was dispatched");
            }
            throw error;
        }
        boolean send=original==null;
        try (var guard = send && protocol.lite()!=null ? protocol.lite().reserveCreation(chosen.service().serviceRef(), liteMode) : null) {
            return sendOrLookup(call,request,workspace,prompt,key,digest,chosen,delegation,subject,sinkRevision,liteMode,send);
        }
    }

    private SessionCreation.Created sendOrLookup(TrustedCall call,String request,String workspace,String prompt,String key,String digest,
            Workspace chosen,Map<String,String> delegation,String subject,Long sinkRevision,boolean liteMode,boolean send)
            throws IOException,InterruptedException {
        Long pinnedEpoch = liteMode ? chosen.resourceEpoch() : null;
        if(send && db.update("""
                INSERT INTO backend_session_creations(request_key,service_ref,workspace_id,workspace_ref,digest,resource_epoch,protocol_mode)
                VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """, key, chosen.service().serviceRef(), chosen.id(), workspace, digest, pinnedEpoch,
                liteMode ? L3LiteClient.MODE_LITE_V2 : L3LiteClient.MODE_V1)==0) {
            return create(call,request,workspace,prompt,true);
        }
        if (liteMode) {
            JsonNode result;
            long epoch;
            String groupSession = call.group() == null ? null : "ses-" + Digests.sha256(key).substring(0, 32);
            if (send) {
                var liteBody = Json.obj().put("request_key", key).put("workspace_id", chosen.id()).put("prompt", prompt);
                Map<String, String> liteHeaders;
                if (groupSession != null) {
                    liteBody.put("session_id", groupSession);
                    liteHeaders = new java.util.HashMap<>(protocol.authorizeGroup(chosen.service(), call, groupSession, pinnedEpoch,
                        "POST", BackendProtocol.PREFIX + "/sessions", liteBody, key).headers());
                    liteHeaders.put("X-Channel-Features", L3LiteClient.LITE_FEATURE);
                    liteHeaders.put("X-Expected-Resource-Epoch", String.valueOf(pinnedEpoch));
                    liteHeaders.put("Content-Type", "application/json");
                } else if (protocol.lite().isCloudLite(chosen.service())) {
                    liteHeaders = protocol.lite().liteHeaders(chosen.service(), call, "session.create", "POST",
                        BackendProtocol.PREFIX + "/sessions", pinnedEpoch, null, liteBody);
                } else {
                    liteHeaders = new java.util.HashMap<>(delegation);
                    liteHeaders.put("X-Channel-Features", L3LiteClient.LITE_FEATURE);
                    liteHeaders.put("X-Expected-Resource-Epoch", String.valueOf(pinnedEpoch));
                    liteHeaders.put("Content-Type", "application/json");
                }
                var reply = client.exchange(chosen.service(), "POST", BackendProtocol.PREFIX + "/sessions",
                    Json.write(liteBody), liteHeaders);
                if (!reply.success()) throw liteCreationFailure(reply);
                try { result = Json.read(reply.body()); }
                catch (ChannelContractException invalidBody) { throw invalidCreationEvidence(); }
                epoch = pinnedEpoch;
            } else {
                Long savedEpoch = db.queryOne("SELECT resource_epoch FROM backend_session_creations WHERE request_key=?",
                    r -> { long v = r.getLong(1); return r.wasNull() ? null : v; }, key);
                long lookupEpoch = savedEpoch!=null ? savedEpoch : chosen.resourceEpoch();
                if (groupSession == null) {
                    result = protocol.lite().lookupReceipt(chosen.service(), key, "session.create", subject, null, lookupEpoch, call).raw();
                } else {
                    String path = BackendProtocol.PREFIX + "/receipts/" + key;
                    var auth = protocol.authorizeGroup(chosen.service(), call, groupSession, lookupEpoch, "GET", path, Json.obj(), key);
                    result = BackendProtocol.successful(client.exchange(chosen.service(), "GET",
                        path + "?action=session.create&principal=" + PythonBackendClient.encode(subject) + "&session_id=" + groupSession,
                        null, auth.headers()));
                }
                epoch = lookupEpoch;
                if (!"session.create".equals(result.path("action").textValue())
                    || !subject.equals(result.path("principal").textValue())) throw invalidCreationEvidence();
            }
            var receipt = result.path("receipt");
            String status = result.path("status").textValue();
            if (!key.equals(result.path("request_key").textValue()) || !matchesEpoch(result,epoch)
                || !("create:" + key).equals(receipt.path("request_id").textValue()) || !matchesEpoch(receipt,epoch)
                || !"session.create".equals(receipt.path("action").textValue()) || !subject.equals(receipt.path("owner").textValue())
                || status == null || !status.equals(receipt.path("state").textValue())) throw invalidCreationEvidence();
            if (!send && "rejected".equals(status)) {
                var error = BackendProtocol.rejectionError(receipt.path("error"));
                throw new SessionCreation.NotStarted(error.errorCode(), error.message());
            }
            String session = result.path("session_id").textValue();
            if (!"accepted".equals(status) || session == null || session.isBlank()
                || !session.equals(receipt.path("session_id").textValue())) throw invalidCreationEvidence();
            if (groupSession != null && !groupSession.equals(session)) throw invalidCreationEvidence();
            String title = groupSession != null ? "WeLink 群会话" : prompt.length() > 60 ? prompt.substring(0, 60) : prompt;
            var registration = registry.discoveredTarget(call, chosen.service(), session, epoch, title);
            if (!registration.enabled()) throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Created resource registration is disabled");
            String target = registration.targetRef();
            var ownership = protocol.facts(chosen.service(),registration,chosen.capabilities(),true,call);
            if (!call.principalRef().equals(ownership.ownerPrincipalRef()))
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Created session owner does not match the actual caller");
            db.tx(c -> {
                db.update("UPDATE backend_session_creations SET target_ref=COALESCE(target_ref,?), operation_ref=COALESCE(operation_ref,?), resource_epoch=COALESCE(resource_epoch,?) WHERE request_key=?",
                    target, request, epoch, key);
                registry.upsertTarget(registration);
                return null;
            });
            eventPump.targetRegistered(chosen.service(), registration);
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
        var ownership=protocol.facts(chosen.service(),registration,chosen.capabilities(),false);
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
    private static boolean matchesEpoch(JsonNode body,long epoch) {
        var value=body.path("resource_epoch");
        return value.isIntegralNumber() && value.canConvertToLong() && value.longValue()==epoch;
    }
    private static ChannelContractException invalidCreationEvidence() {
        return new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN,"宿主回执未能确认这次创建，请核对原请求。");
    }
    static ChannelContractException liteCreationFailure(PythonBackendClient.Reply reply) {
        var unknown = new ChannelContractException(ChannelErrorCode.OUTCOME_UNKNOWN, "创建结果尚未确认；请核对原请求。");
        if (reply.status() < 400 || reply.status() >= 500) return unknown;
        JsonNode body;
        try { body = Json.read(reply.body()); } catch (ChannelContractException invalidBody) { return unknown; }
        var error = body.path("error");
        // Older Lite Hosts use this exact response for the epoch check before create_session.
        boolean epochPreflight = !body.has("creation_outcome") && reply.status() == 409
            && "RESOURCE_EPOCH_MISMATCH".equals(error.path("code").asText())
            && "Resource incarnation does not match".equals(error.path("message").asText());
        if (!epochPreflight && !"not_started".equals(body.path("creation_outcome").asText())) return unknown;
        ChannelErrorCode code = switch (reply.status()) {
            case 401 -> ChannelErrorCode.AUTH_REQUIRED;
            case 403 -> ChannelErrorCode.PERMISSION_DENIED;
            case 409 -> ChannelErrorCode.REQUEST_CONFLICT;
            case 429 -> ChannelErrorCode.RATE_LIMITED;
            default -> ChannelErrorCode.INVALID_ARGUMENT;
        };
        return new SessionCreation.NotStarted(code, "宿主确认尚未创建会话，请检查登录、工作空间授权和默认模型配置。");
    }
}
