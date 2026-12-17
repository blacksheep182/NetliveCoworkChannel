package com.netlivecowork.channel.app;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import java.util.*;
import java.util.function.Supplier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/** CoWork server-to-server control plane. Service credentials alone never establish user authority. */
@RestController
@RequestMapping("/api/v1/cowork/session-access/{serviceRef}")
final class CoworkSessionAccessController {
    private final ChannelRuntime runtime;
    private final WelinkBrowserLogin browserLogin;
    CoworkSessionAccessController(ChannelRuntime runtime, WelinkBrowserLogin browserLogin) {
        this.runtime = runtime;
        this.browserLogin = browserLogin;
    }
    @PostMapping("/managed-entry")
    ResponseEntity<ObjectNode> registerHostEntry(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body,"entryRef","permissionRef","kind","relayDigest");
            String permissionRef = Json.text(body,"permissionRef");
            String entryRef = Json.optText(body,"entryRef");
            runtime.l2().registerHostEntry(runtime.coworkManager(serviceRef, authorization, proof), serviceRef,
                entryRef == null ? permissionRef : entryRef, permissionRef, Json.text(body,"kind"), Json.text(body,"relayDigest"));
            return Json.obj().put("status", "completed");
        });
    }

    private SessionAccess.Manager manager(String serviceRef, String authorization, String proof, String userJwt) {
        return (userJwt == null || userJwt.isBlank())
            ? runtime.coworkManager(serviceRef, authorization, proof)
            : runtime.coworkManager(serviceRef, authorization, proof, userJwt);
    }

    @GetMapping("/managed-entry/workspaces")
    ResponseEntity<ObjectNode> hostEntryWorkspaces(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt) {
        return respond(() -> {
            var response = Json.obj();
            var items = response.putArray("items");
            var manager=manager(serviceRef, authorization, proof, userJwt);
            var selected=runtime.l2().personalCreationWorkspaces(manager);
            for (var workspace : runtime.l2().hostEntryWorkspaces(manager, null))
                items.add(Json.obj().put("workspaceRef", workspace.sessionWorkspaceRef()).put("label", workspace.label())
                    .put("location", workspace.location())
                    .put("channelAllowed",selected.contains(workspace.sessionWorkspaceRef()))
                    .put("channelGeneration",runtime.l2().personalAccessGeneration(manager,workspace.sessionWorkspaceRef(),true)));
            return response;
        });
    }

    @PostMapping("/managed-entry/completion-destination")
    ResponseEntity<ObjectNode> completionDestination(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "entryRef", "permissionRef", "targetRef", "kind");
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            String targetRef = Json.text(body, "targetRef");
            var target = runtime.l3().registry().target(targetRef);
            if (target == null || !target.enabled() || !serviceRef.equals(target.serviceRef()))
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The session is outside this Cowork host");
            var destination = runtime.l2().completionDestination(manager, serviceRef, Json.text(body, "entryRef"),
                Json.text(body, "permissionRef"), targetRef, Json.text(body, "kind"));
            return Json.obj().put("sessionId", target.sessionId()).put("resourceEpoch", target.resourceEpoch())
                .put("callerRef", destination.callerRef()).put("destinationRef", destination.destinationRef())
                .put("destinationRevision", destination.destinationRevision()).put("sinkRef", runtime.completionSink(serviceRef));
        });
    }
    @GetMapping("/managed-entry/sessions")
    ResponseEntity<ObjectNode> hostEntrySessions(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt) {
        return respond(() -> {
            var response = Json.obj();
            var items = response.putArray("items");
            var manager=manager(serviceRef, authorization, proof, userJwt);
            var view = runtime.l2().hostEntrySessions(manager);
            for (var item : view.items()) {
                var target = runtime.l3().registry().target(item.targetRef());
                if (target != null && !runtime.l2().groupSession(item.targetRef())) {
                    var node = Json.obj().put("targetRef", item.targetRef()).put("label", item.label())
                        .put("workspaceLabel", item.workspaceLabel()).put("state", item.status())
                        .put("location", item.location())
                        .put("channelAllowed",item.selected())
                        .put("channelGeneration",runtime.l2().personalAccessGeneration(manager,item.targetRef(),false));
                    if (item.workspaceRef() != null) node.put("workspaceRef", item.workspaceRef());
                    items.add(node);
                }
            }
            addDegradedSources(response, view.degradedSources());
            return response;
        });
    }
    ResponseEntity<ObjectNode> get(String serviceRef, String authorization, String proof) {
        return get(serviceRef, authorization, proof, null);
    }

    @GetMapping
    ResponseEntity<ObjectNode> get(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false)String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false)String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false)String userJwt) {
        return respond(()->{
            var manager=manager(serviceRef,authorization,proof,userJwt);
            var view=runtime.l2().getSessionAccess(manager);
            var result=Json.obj().put("status","completed").put("revision",view.revision()).put("principalRef",view.principalRef());
            var items=result.putArray("items");
            for(var item:view.items()) {
                var node = Json.obj().put("targetRef",item.targetRef()).put("label",item.label())
                    .put("workspaceLabel",item.workspaceLabel()).put("state",item.status())
                    .put("selected",item.selected()).put("location",item.location());
                if (item.workspaceRef() != null) node.put("workspaceRef", item.workspaceRef());
                var reg = runtime.l3().registry().target(item.targetRef());
                if (reg != null && reg.sessionId() != null) node.put("sessionId", reg.sessionId());
                items.add(node);
            }
            addDegradedSources(result, view.degradedSources());
            return result;
        });
    }

    ResponseEntity<ObjectNode> save(String serviceRef, String authorization, String proof, JsonNode body) {
        return save(serviceRef, authorization, proof, null, body);
    }

    @PostMapping
    ResponseEntity<ObjectNode> save(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false)String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false)String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false)String userJwt,
            @RequestBody JsonNode body) {
        return respond(()->{
            Json.onlyFields(body,"requestId","expectedRevision","targetRefs","workspaceRefs","syncAllEntries");
            if(!body.path("expectedRevision").isIntegralNumber() || !body.path("expectedRevision").canConvertToLong() || !body.path("targetRefs").isArray())throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"Current revision and exact selection are required");
            var refs=new ArrayList<String>();for(var ref:body.path("targetRefs")) {
                if(!ref.isTextual())throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"Logical session references must be strings");refs.add(ref.asText());
            }
            boolean syncAll = body.path("syncAllEntries").asBoolean(false);
            String requestId = Json.text(body,"requestId");
            long expectedRev = body.path("expectedRevision").asLong();
            var manager=manager(serviceRef,authorization,proof,userJwt);
            List<String> explicitWorkspaces = null;
            if(body.has("workspaceRefs")) {
                if(!body.path("workspaceRefs").isArray())throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"Workspace selections must be an array");
                explicitWorkspaces = new ArrayList<>();
                for(var ref:body.path("workspaceRefs")) {
                    if(!ref.isTextual())throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,"Workspace references must be strings");
                    explicitWorkspaces.add(ref.asText());
                }
            }
            SessionAccess.Saved result = explicitWorkspaces != null
                ? runtime.l2().saveSessionAccess(manager, new SessionAccess.Save(requestId, expectedRev, refs, explicitWorkspaces), null)
                : runtime.l2().saveSessionAccess(manager, new SessionAccess.Save(requestId, expectedRev, refs));
            ObjectNode out = saved(result);
            if (syncAll) {
                var sessionView = runtime.l2().hostEntrySessions(manager);
                var creatable = runtime.l2().hostEntryWorkspaces(manager, null).stream()
                    .filter(SessionWorkspace::canCreate).toList();
                Set<String> validWs = new HashSet<>();
                for (var ws : creatable) validWs.add(ws.sessionWorkspaceRef());
                Set<String> selectedSet = new HashSet<>(result.targetRefs());
                LinkedHashSet<String> autoWorkspaces = new LinkedHashSet<>();
                if (explicitWorkspaces != null) {
                    for (String ws : explicitWorkspaces) {
                        if (validWs.contains(ws)) autoWorkspaces.add(ws);
                    }
                }
                Map<String, Long> gens = new HashMap<>();
                List<String> entrySessions = new ArrayList<>();
                for (var item : sessionView.items()) {
                    if (!selectedSet.contains(item.targetRef()) || runtime.l2().groupSession(item.targetRef())) continue;
                    entrySessions.add(item.targetRef());
                    gens.put(item.targetRef(), runtime.l2().personalAccessGeneration(manager, item.targetRef(), false));
                    if (item.workspaceRef() != null && validWs.contains(item.workspaceRef())) {
                        autoWorkspaces.add(item.workspaceRef());
                    } else if (item.workspaceRef() == null) {
                        for (var ws : creatable) {
                            if (ws.label().equals(item.workspaceLabel()) && ws.location().equals(item.location())) {
                                autoWorkspaces.add(ws.sessionWorkspaceRef());
                            }
                        }
                    }
                }
                List<String> wsList = new ArrayList<>(autoWorkspaces);
                List<String> synced = runtime.l2().syncAllManagedEntries(manager, serviceRef, requestId, entrySessions, wsList, gens);
                out.set("syncedEntries", Json.mapper().valueToTree(synced));
                out.set("autoWorkspaceRefs", Json.mapper().valueToTree(wsList));
            }
            return out;
        });
    }
    @GetMapping("/requests/{requestId}")
    ResponseEntity<ObjectNode> lookup(@PathVariable String serviceRef,@PathVariable String requestId,@RequestHeader(value="Authorization",required=false)String authorization,@RequestHeader(value="X-Cowork-Delegation",required=false)String proof) {
        return respond(()->{
            var manager=runtime.coworkManager(serviceRef,authorization,proof);
            return saved(runtime.l2().lookupSessionAccess(manager,requestId));
        });
    }

    @GetMapping("/preferences")
    ResponseEntity<ObjectNode> getPreferences(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt) {
        return respond(() -> {
            var manager = manager(serviceRef, authorization, proof, userJwt);
            ChannelLocale locale = runtime.l2().userLocale(manager.principalRef());
            return Json.obj().put("locale", locale.wire());
        });
    }

    @PostMapping("/preferences")
    ResponseEntity<ObjectNode> savePreferences(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt,
            @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "locale");
            String rawLocale = Json.text(body, "locale");
            ChannelLocale parsed = ChannelLocale.parse(rawLocale);
            if (parsed == null) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT,
                    "Unsupported locale: " + rawLocale);
            }
            var manager = manager(serviceRef, authorization, proof, userJwt);
            ChannelLocale saved = runtime.l2().setUserLocale(manager.principalRef(), parsed);
            return Json.obj().put("locale", saved.wire());
        });
    }

    @GetMapping("/managed-entries")
    ResponseEntity<ObjectNode> listManagedEntries(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> {
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            var out = Json.obj();
            out.set("items", runtime.l2().listManagedEntries(manager, serviceRef));
            return out;
        });
    }

    @GetMapping("/subscriptions")
    ResponseEntity<ObjectNode> listCompletionSubscriptions(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestParam(required=false) String after) {
        return respond(() -> runtime.l2().listCompletionSubscriptions(runtime.coworkManager(serviceRef, authorization, proof),
            serviceRef, after == null ? null : subscriptionRef(after)));
    }

    @GetMapping("/subscriptions/{ref}")
    ResponseEntity<ObjectNode> getCompletionSubscription(@PathVariable String serviceRef, @PathVariable String ref,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> runtime.l2().getCompletionSubscription(runtime.coworkManager(serviceRef, authorization, proof),
            serviceRef, subscriptionRef(ref)));
    }

    @PostMapping("/subscriptions")
    ResponseEntity<ObjectNode> createCompletionSubscription(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt, @RequestBody JsonNode body) {
        return respond(() -> {
            var manager = manager(serviceRef, authorization, proof, userJwt);
            Json.onlyFields(body, "requestId", "targetRef", "entryKind");
            String targetRef = Json.text(body, "targetRef");
            var target = runtime.l3().registry().target(targetRef);
            if (target == null || !target.enabled() || runtime.l2().groupSession(targetRef))
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The session is outside this Cowork host");
            return runtime.l2().createCompletionSubscription(manager, serviceRef, Json.text(body, "entryKind"),
                targetRef, target.resourceEpoch(), subscriptionRequest(body));
        });
    }

    @DeleteMapping("/subscriptions/{ref}")
    ResponseEntity<ObjectNode> cancelCompletionSubscription(@PathVariable String serviceRef, @PathVariable String ref,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return changeCompletionSubscription(serviceRef, ref, authorization, proof, body, false);
    }

    @PostMapping("/subscriptions/{ref}/recover")
    ResponseEntity<ObjectNode> recoverCompletionSubscription(@PathVariable String serviceRef, @PathVariable String ref,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return changeCompletionSubscription(serviceRef, ref, authorization, proof, body, true);
    }

    private ResponseEntity<ObjectNode> changeCompletionSubscription(String serviceRef, String ref, String authorization,
            String proof, JsonNode body, boolean recover) {
        return respond(() -> {
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            Json.onlyFields(body, "requestId", "expectedRevision");
            return runtime.l2().changeCompletionSubscription(manager, serviceRef, subscriptionRef(ref),
                subscriptionRequest(body), Json.reqLong(body, "expectedRevision"), recover);
        });
    }

    private static String subscriptionRef(String ref) {
        if (!ref.matches("sub-[a-f0-9]{32}")) throw Json.invalid("Invalid reminder subscription reference");
        return ref;
    }

    private static String subscriptionRequest(JsonNode body) {
        String request = Json.text(body, "requestId");
        if (!request.matches("[A-Za-z0-9][A-Za-z0-9._~-]{0,127}")) throw Json.invalid("Invalid reminder request ID");
        return request;
    }

    @GetMapping("/managed-entries/{kind}/access")
    ResponseEntity<ObjectNode> getManagedEntryAccess(@PathVariable String serviceRef, @PathVariable String kind,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt) {
        return respond(() -> {
            var manager = manager(serviceRef, authorization, proof, userJwt);
            var sel = runtime.l2().managedEntrySelection(manager, serviceRef, kind);
            Set<String> savedSessions = new HashSet<>();
            sel.path("sessionIds").forEach(n -> savedSessions.add(n.asText()));
            Set<String> savedWorkspaces = new HashSet<>();
            sel.path("workspaceRefs").forEach(n -> savedWorkspaces.add(n.asText()));
            JsonNode gens = sel.path("channelGenerations");

            var out = Json.obj().put("revision", sel.path("revision").asLong(0));
            var items = out.putArray("items");
            var sessionView = runtime.l2().hostEntrySessions(manager);
            for (var item : sessionView.items()) {
                var target = runtime.l3().registry().target(item.targetRef());
                if (target == null || runtime.l2().groupSession(item.targetRef())) continue;
                boolean channelAllowed = item.selected();
                long channelGen = runtime.l2().personalAccessGeneration(manager, item.targetRef(), false);
                boolean selected = savedSessions.contains(item.targetRef());
                boolean effective = selected && channelAllowed && gens.path(item.targetRef()).asLong(0) == channelGen;
                if (channelAllowed || selected) {
                    var node = Json.obj().put("targetRef", item.targetRef()).put("label", item.label())
                        .put("workspaceLabel", item.workspaceLabel()).put("state", item.status())
                        .put("location", item.location())
                        .put("channelAllowed", channelAllowed).put("channelGeneration", channelGen)
                        .put("selected", effective).put("suspended", selected && !effective);
                    if (item.workspaceRef() != null) node.put("workspaceRef", item.workspaceRef());
                    items.add(node);
                }
            }
            var workspaces = out.putArray("workspaces");
            Set<String> suspendedWorkspaces = new HashSet<>();
            sel.path("suspendedWorkspaceRefs").forEach(n -> suspendedWorkspaces.add(n.asText()));
            for (var ws : runtime.l2().hostEntryWorkspaces(manager, null)) {
                if (!ws.canCreate()) continue;
                String ref = ws.sessionWorkspaceRef();
                boolean suspended = suspendedWorkspaces.contains(ref);
                workspaces.add(Json.obj().put("workspaceRef", ref).put("label", ws.label())
                    .put("location", ws.location())
                    .put("selected", savedWorkspaces.contains(ref) && !suspended).put("suspended", suspended));
            }
            addDegradedSources(out, sessionView.degradedSources());
            return out;
        });
    }

    @PostMapping("/managed-entries/{kind}/access")
    ResponseEntity<ObjectNode> saveManagedEntryAccess(@PathVariable String serviceRef, @PathVariable String kind,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestHeader(value="X-Cowork-User-Jwt",required=false) String userJwt, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "requestId", "expectedRevision", "sessionIds", "workspaceRefs");
            String requestId = Json.text(body, "requestId");
            if (!body.path("expectedRevision").isIntegralNumber() || !body.path("sessionIds").isArray() || !body.path("workspaceRefs").isArray()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid entry selection payload");
            }
            long expectedRev = body.path("expectedRevision").asLong();
            List<String> reqSessions = new ArrayList<>();
            body.path("sessionIds").forEach(n -> {
                if (!n.isTextual()) throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid session reference");
                reqSessions.add(n.asText());
            });
            List<String> reqWorkspaces = new ArrayList<>();
            body.path("workspaceRefs").forEach(n -> {
                if (!n.isTextual()) throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid workspace reference");
                reqWorkspaces.add(n.asText());
            });
            if (new HashSet<>(reqSessions).size() != reqSessions.size() || new HashSet<>(reqWorkspaces).size() != reqWorkspaces.size()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Selections must be unique");
            }
            var manager = manager(serviceRef, authorization, proof, userJwt);
            Map<String, Long> allowedSessions = new HashMap<>();
            for (var item : runtime.l2().hostEntrySessions(manager).items()) {
                var target = runtime.l3().registry().target(item.targetRef());
                if (target != null && !runtime.l2().groupSession(item.targetRef()) && item.selected()) {
                    allowedSessions.put(item.targetRef(), runtime.l2().personalAccessGeneration(manager, item.targetRef(), false));
                }
            }
            Set<String> allowedWorkspaces = new HashSet<>();
            for (var ws : runtime.l2().hostEntryWorkspaces(manager, null)) {
                if (ws.canCreate()) allowedWorkspaces.add(ws.sessionWorkspaceRef());
            }
            if (!allowedSessions.keySet().containsAll(reqSessions) || !allowedWorkspaces.containsAll(reqWorkspaces)) {
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "A selected resource is no longer available");
            }
            Map<String, Long> gens = new HashMap<>();
            reqSessions.forEach(s -> gens.put(s, allowedSessions.get(s)));
            return runtime.l2().saveManagedEntrySelection(manager, serviceRef, kind, requestId, expectedRev, reqSessions, reqWorkspaces, gens);
        });
    }

    private static void addDegradedSources(ObjectNode target, List<SessionAccess.DegradedSource> degraded) {
        if (degraded == null || degraded.isEmpty()) return;
        var arr = target.putArray("degradedSources");
        for (var src : degraded) {
            arr.add(Json.obj().put("location", src.location()).put("serviceRef", src.serviceRef()).put("reason", src.reason()));
        }
    }

    @GetMapping("/managed-entries/{kind}/access/requests/{requestId}")
    ResponseEntity<ObjectNode> lookupManagedEntryAccess(@PathVariable String serviceRef, @PathVariable String kind,
            @PathVariable String requestId,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> {
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            return runtime.l2().lookupManagedEntrySelection(manager, serviceRef, kind, requestId);
        });
    }

    @PostMapping("/managed-entries/{kind}/connect")
    ResponseEntity<ObjectNode> connectManagedEntry(@PathVariable String serviceRef, @PathVariable String kind,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> {
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            return runtime.l2().connectManagedEntry(manager, serviceRef, kind);
        });
    }

    @GetMapping("/managed-entries/welink/auth")
    ResponseEntity<ObjectNode> managedWelinkAuth(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> {
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            return runtime.l2().welinkEntryAuth(manager, serviceRef);
        });
    }

    @GetMapping("/group-access")
    ResponseEntity<ObjectNode> welinkGroupAccess(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> runtime.l2().welinkGroupAccess(runtime.coworkManager(serviceRef, authorization, proof), serviceRef));
    }

    @PostMapping("/group-access/entries/{entryRef}/challenge")
    ResponseEntity<ObjectNode> welinkGroupChallenge(@PathVariable String serviceRef, @PathVariable String entryRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        var response = respond(() -> runtime.l2().welinkGroupChallenge(runtime.coworkManager(serviceRef, authorization, proof), serviceRef, entryRef));
        return ResponseEntity.status(response.getStatusCode()).header("Cache-Control", "no-store").body(response.getBody());
    }

    @GetMapping("/group-access/entries/{entryRef}/workspaces")
    ResponseEntity<ObjectNode> welinkGroupWorkspaces(@PathVariable String serviceRef, @PathVariable String entryRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> runtime.l2().welinkGroupWorkspaces(runtime.coworkManager(serviceRef, authorization, proof), serviceRef, entryRef));
    }

    @PostMapping("/group-access/groups")
    ResponseEntity<ObjectNode> registerWelinkGroup(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "entryRef", "groupId", "displayName");
            return runtime.l2().registerWelinkGroup(runtime.coworkManager(serviceRef, authorization, proof), serviceRef,
                Json.optText(body, "entryRef"), Json.text(body, "groupId"), Json.optText(body, "displayName"));
        });
    }

    @DeleteMapping("/group-access/groups/{groupRef}")
    ResponseEntity<ObjectNode> removeWelinkGroup(@PathVariable String serviceRef, @PathVariable String groupRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "expectedRevision");
            return runtime.l2().removeWelinkGroup(runtime.coworkManager(serviceRef, authorization, proof), serviceRef,
                groupRef, Json.reqLong(body, "expectedRevision"));
        });
    }

    @PostMapping("/group-access/grants")
    ResponseEntity<ObjectNode> confirmWelinkGroupDisclosure(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "groupRef", "workspaceRef", "expectedRevision", "audienceRevision", "memberPolicy", "displayName");
            Long audienceRevision = body.hasNonNull("audienceRevision") ? Json.reqLong(body, "audienceRevision") : 0L;
            return runtime.l2().confirmWelinkGroupDisclosure(runtime.coworkManager(serviceRef, authorization, proof), serviceRef,
                Json.text(body, "groupRef"), Json.text(body, "workspaceRef"), Json.reqLong(body, "expectedRevision"),
                audienceRevision, Json.optText(body, "memberPolicy"), Json.optText(body, "displayName"));
        });
    }

    @DeleteMapping("/group-access/grants/{groupRef}")
    ResponseEntity<ObjectNode> revokeWelinkGroupDisclosure(@PathVariable String serviceRef, @PathVariable String groupRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "expectedRevision");
            return runtime.l2().revokeWelinkGroupDisclosure(runtime.coworkManager(serviceRef, authorization, proof), serviceRef,
                groupRef, Json.reqLong(body, "expectedRevision"));
        });
    }

    @PostMapping("/group-access/groups/{groupRef}/members")
    ResponseEntity<ObjectNode> addWelinkMember(@PathVariable String serviceRef, @PathVariable String groupRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "account", "subject", "canSubmit", "canApprove");
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            String account = Json.text(body, "account");
            String subject = Json.optText(body, "subject");
            String resolvedSubject = (subject == null || subject.isBlank()) ? account : subject;
            boolean canSubmit = !body.has("canSubmit") || body.path("canSubmit").asBoolean(true);
            boolean canApprove = body.path("canApprove").asBoolean(false);
            return runtime.l2().addWelinkMember(manager, serviceRef, groupRef, account, resolvedSubject,
                runtime.groupInvitationPrincipal(serviceRef, resolvedSubject), canSubmit, canApprove);
        });
    }

    @PostMapping("/group-access/groups/{groupRef}/push")
    ResponseEntity<ObjectNode> pushWelinkGroupMessage(@PathVariable String serviceRef, @PathVariable String groupRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "content", "atList", "quoteMessageId");
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            var target = runtime.l2().welinkGroupForPush(manager, serviceRef, groupRef);
            var instance = runtime.l2().connections().instance(target.entryRef());
            if (!(instance instanceof com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterInstance welink)) {
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "WeLink adapter instance is not active");
            }
            String content = Json.text(body, "content");
            String quoteMessageId = Json.optText(body, "quoteMessageId");
            List<String> atList = new ArrayList<>();
            if (body.path("atList").isArray()) {
                body.path("atList").forEach(n -> {
                    if (n.isTextual() && !n.asText().isBlank()) atList.add(n.asText());
                });
            }
            JsonNode result = welink.emitGroupProactiveText(target.groupId(), content, atList, quoteMessageId)
                .toCompletableFuture().join();
            return Json.obj()
                .put("status", "accepted")
                .put("entryRef", target.entryRef())
                .put("groupId", target.groupId())
                .put("toolSessionId", result.path("toolSessionId").asText(""))
                .put("runId", result.path("runId").asText(""));
        });
    }

    @PostMapping("/group-access/groups/{groupRef}/invitations")
    ResponseEntity<ObjectNode> inviteWelinkMember(@PathVariable String serviceRef, @PathVariable String groupRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof, @RequestBody JsonNode body) {
        var response = respond(() -> {
            Json.onlyFields(body,"subject","account","canSubmit","canApprove");
            if (!body.path("canSubmit").isBoolean() || !body.path("canApprove").isBoolean()) {
                throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Member actions must be explicit");
            }
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            String subject = Json.text(body, "subject");
            var invitation = runtime.l2().inviteWelinkMember(manager, serviceRef, groupRef, Json.text(body, "account"), subject,
                runtime.groupInvitationPrincipal(serviceRef, subject), body.path("canSubmit").booleanValue(), body.path("canApprove").booleanValue());
            String url = browserLogin.invitationUrl(Json.text(invitation, "invitation"));
            if (url != null) invitation.put("invitationUrl", url);
            return invitation;
        });
        return ResponseEntity.status(response.getStatusCode()).header("Cache-Control", "no-store").body(response.getBody());
    }

    @DeleteMapping("/group-access/groups/{groupRef}/members/{account}")
    ResponseEntity<ObjectNode> revokeWelinkMember(@PathVariable String serviceRef, @PathVariable String groupRef,
            @PathVariable String account, @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof) {
        return respond(() -> runtime.l2().revokeWelinkMember(runtime.coworkManager(serviceRef, authorization, proof), serviceRef, groupRef, account));
    }

    @PostMapping("/group-access/groups/{groupRef}/session")
    ResponseEntity<ObjectNode> changeWelinkGroupSession(@PathVariable String serviceRef, @PathVariable String groupRef,
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestHeader(value = "X-Cowork-Delegation", required = false) String proof, @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "requestId", "expectedRevision");
            return runtime.l2().changeWelinkGroupSession(runtime.coworkManager(serviceRef, authorization, proof), serviceRef,
                groupRef, Json.text(body, "requestId"), Json.reqLong(body, "expectedRevision"));
        });
    }

    @PostMapping("/managed-entries/welink/push")
    ResponseEntity<ObjectNode> pushWelinkMessage(@PathVariable String serviceRef,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestBody JsonNode body) {
        return respond(() -> {
            Json.onlyFields(body, "businessType", "businessId", "content", "toolSessionId", "atList", "quoteMessageId");
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            String entryRef = runtime.l2().connectedWelinkEntryRef(manager, serviceRef);
            var instance = runtime.l2().connections().instance(entryRef);
            if (!(instance instanceof com.netlivecowork.channel.l1.bridgeruntime.BridgeRuntimeAdapterInstance welink)) {
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "WeLink adapter instance is not active");
            }
            String businessType = body.path("businessType").asText("direct");
            String businessId = body.path("businessId").asText(manager.subject() == null ? "" : manager.subject());
            String content = Json.text(body, "content");
            String toolSessionId = Json.optText(body, "toolSessionId");
            String quoteMessageId = Json.optText(body, "quoteMessageId");
            List<String> atList = new ArrayList<>();
            if (body.path("atList").isArray()) {
                body.path("atList").forEach(n -> {
                    if (n.isTextual() && !n.asText().isBlank()) atList.add(n.asText());
                });
            }
            JsonNode result = welink.emitProactiveText(toolSessionId, businessType, businessId, content, atList, quoteMessageId)
                .toCompletableFuture().join();
            return Json.obj()
                .put("status", "accepted")
                .put("entryRef", entryRef)
                .put("toolSessionId", result.path("toolSessionId").asText(""))
                .put("runId", result.path("runId").asText(""));
        });
    }

    ResponseEntity<ObjectNode> disconnectManagedEntry(String serviceRef, String kind, String authorization, String proof) {
        return disconnectManagedEntry(serviceRef, kind, authorization, proof, null);
    }

    @PostMapping("/managed-entries/{kind}/disconnect")
    ResponseEntity<ObjectNode> disconnectManagedEntry(@PathVariable String serviceRef, @PathVariable String kind,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Delegation",required=false) String proof,
            @RequestBody(required=false) JsonNode body) {
        return respond(() -> {
            boolean clearCredentials = false;
            if (body != null && !body.isNull() && !body.isEmpty()) {
                Json.onlyFields(body, "clearCredentials");
                if (body.has("clearCredentials") && !body.path("clearCredentials").isBoolean()) {
                    throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "clearCredentials must be a boolean");
                }
                clearCredentials = body.path("clearCredentials").asBoolean(false);
            }
            var manager = runtime.coworkManager(serviceRef, authorization, proof);
            return runtime.l2().disconnectManagedEntry(manager, serviceRef, kind, clearCredentials);
        });
    }

    @PostMapping("/managed-entries/browser/{kind}/redeem")
    ResponseEntity<ObjectNode> redeemManagedBrowser(@PathVariable String serviceRef, @PathVariable String kind,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestBody JsonNode body) {
        return respond(() -> {
            runtime.requireServiceToken(serviceRef, authorization);
            Json.onlyFields(body, "ticket");
            return runtime.l2().redeemManagedBrowser(serviceRef, kind, Json.text(body, "ticket"));
        });
    }

    @GetMapping("/managed-entries/browser/{kind}/connection")
    ResponseEntity<ObjectNode> verifyManagedBrowser(@PathVariable String serviceRef, @PathVariable String kind,
            @RequestHeader(value="Authorization",required=false) String authorization,
            @RequestHeader(value="X-Cowork-Browser-Token",required=false) String browserToken) {
        return respond(() -> {
            runtime.requireServiceToken(serviceRef, authorization);
            return runtime.l2().verifyManagedBrowser(serviceRef, kind, browserToken);
        });
    }
    private ObjectNode saved(SessionAccess.Saved saved) {
        var body=Json.obj().put("status","committed").put("requestId",saved.requestId()).put("revision",saved.revision());body.set("targetRefs",Json.mapper().valueToTree(saved.targetRefs()));return body;
    }
    private ResponseEntity<ObjectNode> respond(Supplier<ObjectNode> action) {
        try{return ResponseEntity.ok(action.get());}
        catch(RuntimeException error) {
            Throwable actual=error;while(actual instanceof java.util.concurrent.CompletionException && actual.getCause()!=null)actual=actual.getCause();
            var code=actual instanceof ChannelContractException c?c.code():ChannelErrorCode.OUTCOME_UNKNOWN;
            int status=switch(code){case AUTH_REQUIRED,IDENTITY_UNBOUND->401;case PERMISSION_DENIED->403;case GRANT_REVISION_CONFLICT,GRANT_STATE_CONFLICT,DESTINATION_STALE,BINDING_CONFLICT,REQUEST_CONFLICT->409;case INVALID_ARGUMENT->400;case REQUEST_NOT_FOUND->404;default->503;};
            return ResponseEntity.status(status).body(Json.obj().put("status",code==ChannelErrorCode.OUTCOME_UNKNOWN?"unknown":"rejected").set("error",Json.obj().put("code",code.name()).put("message",actual instanceof ChannelContractException?actual.getMessage():"Cannot confirm the configuration operation; look up the original request")));
        }
    }
}
