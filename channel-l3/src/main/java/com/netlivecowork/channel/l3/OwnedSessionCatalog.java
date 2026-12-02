package com.netlivecowork.channel.l3;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Ids;
import java.io.IOException;
import java.time.Clock;
import java.util.*;

/** Verified owner catalog; physical identities stop here, before L2/page DTOs. */
final class OwnedSessionCatalog {
    private final BackendTransport client;
    private final BackendIdentityResolver identities;
    private final Clock clock;
    private final BackendRegistry registry;
    private final BackendProtocol protocol;
    OwnedSessionCatalog(BackendTransport client, BackendIdentityResolver identities, Clock clock,
                        BackendRegistry registry, BackendProtocol protocol) {
        this.client=client;this.identities=identities;this.clock=clock;this.registry=registry;this.protocol=protocol;
    }
    record Discovery(SessionAccess.Catalog catalog,TrustedCall call,List<TargetRegistration> registrations) {}
    Discovery discover(TrustedCall call) throws IOException, InterruptedException {
        List<SessionAccess.Candidate> candidates=new ArrayList<>(); List<TargetRegistration> registrations=new ArrayList<>(); boolean authenticated=false;
        for (BackendService service:registry.services(call.tenantRef(),call.workspaceRef())) {
            var identity=identities.catalogIdentity(call,service.serviceRef());
            if(identity==null) continue;
            if(identity.validUntil()==null || !identity.validUntil().isAfter(clock.instant()))
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"W3 authentication has expired");
            JsonNode rawCaps=protocol.rawCapabilities(service);
            if(protocol.isLite(service, rawCaps)) {
                var lite=protocol.lite();
                var registration=protocol.registration(service);
                var caps=lite.parseCapabilities(rawCaps);
                if(!registration.backendId().equals(caps.backendId()))
                    throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Catalog identity does not match the actual caller");
                if(!caps.sessionRead())
                    throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,"backend has no authenticated session catalog");
                var allowed=lite.listAllowed(service, true);
                if(!registration.backendId().equals(allowed.backendId()))
                    throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Catalog identity does not match the actual caller");
                authenticated=true;
                if(allowed.sessionDetails()!=null) {
                    for(var detail:allowed.sessionDetails()) {
                        if(!registration.backendId().equals(detail.backendId())
                                || !registration.tenantId().equals(detail.tenantId())
                                || !registration.workspaceId().equals(detail.workspaceId())
                                || detail.resourceEpoch()!=allowed.resourceEpoch())
                            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Backend session identity mismatch");
                        String ownerPrincipal=identities.principalRef(service.serviceRef(),detail.ownerIssuer(),detail.ownerSubject());
                        if(!call.principalRef().equals(ownerPrincipal))
                            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Catalog item ownership is not verified for the actual caller");
                        String title=detail.title()==null||detail.title().isBlank()?detail.sessionId():detail.title();
                        String workspaceLabel=detail.workspaceLabel()==null||detail.workspaceLabel().isBlank()?"未指定工作空间":detail.workspaceLabel();
                        var registrationRow=registry.discoveredTarget(call,service,detail.sessionId(),detail.resourceEpoch(),title);
                        if(!registrationRow.enabled()) continue;
                        String target=registrationRow.targetRef();
                        TargetOwnership ownership=new TargetOwnership(target,ownerPrincipal,
                            registration.backendId()+"/"+detail.sessionId()+"/"+detail.resourceEpoch()+"/"+detail.revision(),
                            detail.resourceEpoch(),detail.revision(),clock.instant().plusSeconds(30));
                        registrations.add(registrationRow);
                        candidates.add(new SessionAccess.Candidate(new TargetSummary(target,registrationRow.agentRef(),title,
                            registrationRow.capabilities(),TargetSummary.Availability.ONLINE),ownership,
                            workspaceLabel,detail.status()));
                    }
                    continue;
                }
                for(String session:allowed.sessions()) {
                    var probeRow=registry.discoveredTarget(call,service,session,allowed.resourceEpoch(),session);
                    if(!probeRow.enabled()) continue;
                    var detail=lite.sessionDetail(service,probeRow);
                    String ownerPrincipal=identities.principalRef(service.serviceRef(),detail.ownerIssuer(),detail.ownerSubject());
                    if(!call.principalRef().equals(ownerPrincipal))
                        throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Catalog item ownership is not verified for the actual caller");
                    String title=detail.raw().path("title").asText("");
                    if(title.isBlank()) title=session;
                    String workspaceLabel=detail.raw().path("workspace").path("label").asText("");
                    if(workspaceLabel.isBlank()) workspaceLabel="未指定工作空间";
                    var registrationRow=registry.discoveredTarget(call,service,session,detail.resourceEpoch(),title);
                    String target=registrationRow.targetRef();
                    TargetOwnership ownership=new TargetOwnership(target,ownerPrincipal,
                        registration.backendId()+"/"+session+"/"+detail.resourceEpoch()+"/"+detail.revision(),
                        detail.resourceEpoch(),detail.revision(),clock.instant().plusSeconds(30));
                    registrations.add(registrationRow);
                    candidates.add(new SessionAccess.Candidate(new TargetSummary(target,registrationRow.agentRef(),title,
                        registrationRow.capabilities(),TargetSummary.Availability.ONLINE),ownership,
                        workspaceLabel,detail.status()));
                }
                continue;
            }
            JsonNode caps=protocol.validateV1Capabilities(service, rawCaps);
            if(!caps.path("features").path("session_catalog").asBoolean())
                throw new ChannelContractException(ChannelErrorCode.UNSUPPORTED_CAPABILITY,"backend has no authenticated session catalog");
            String cursor=null; Set<String> cursors=new HashSet<>();
            for(int page=0;page<100;page++) {
                String path=BackendProtocol.PREFIX+"/session-catalog"+(cursor==null?"":"?after="+PythonBackendClient.encode(cursor));
                var reply=client.exchange(service,"GET",path,null,Map.of("X-Channel-Delegation",identity.protectedProof()));
                if(reply.status()==401 || reply.status()==403)
                    throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"Current verified W3 session is required");
                JsonNode body=BackendProtocol.successful(reply);
                Json.onlyFields(body,"backend_id","principal","items","next_cursor");
                JsonNode principal=Json.obj(body,"principal");Json.onlyFields(principal,"subject_issuer","subject");
                var registration=protocol.registration(service);
                if(!registration.backendId().equals(Json.text(body,"backend_id"))
                    || !call.principalRef().equals(identities.principalRef(service.serviceRef(),Json.text(principal,"subject_issuer"),Json.text(principal,"subject"))))
                    throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Catalog identity does not match the actual caller");
                authenticated=true;
                JsonNode items=body.get("items");
                if(items==null || !items.isArray() || items.size()>100)
                    throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Invalid backend catalog page");
                for(JsonNode item:items) {
                    Json.onlyFields(item,"session_id","resource_epoch","revision","title","status","workspace_label");
                    String session=Json.text(item,"session_id"), title=Json.text(item,"title");
                    long epoch=Json.reqLong(item,"resource_epoch");
                    var registrationRow=registry.discoveredTarget(call,service,session,epoch,title);
                    if(!registrationRow.enabled())continue;
                    String target=registrationRow.targetRef();
                    TargetOwnership ownership=protocol.facts(service,registrationRow);
                    if(!call.principalRef().equals(ownership.ownerPrincipalRef()))
                        throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,"Catalog item ownership is not verified for the actual caller");
                    registrations.add(registrationRow);
                    candidates.add(new SessionAccess.Candidate(new TargetSummary(target,registrationRow.agentRef(),title,
                        registrationRow.capabilities(),TargetSummary.Availability.ONLINE),ownership,
                        Json.text(item,"workspace_label"),Json.text(item,"status")));
                }
                cursor=Json.optText(body,"next_cursor");
                if(cursor==null) break;
                if(!cursors.add(cursor) || page==99)
                    throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,"Catalog pagination did not complete");
            }
        }
        if(!authenticated) throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED,"No verified W3 identity is configured for this caller");
        return new Discovery(new SessionAccess.Catalog(call.principalRef(),Ids.next("catalog-auth"),clock.instant(),candidates),call,List.copyOf(registrations));
    }
}
