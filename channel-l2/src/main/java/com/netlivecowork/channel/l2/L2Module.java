package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.VerifiedIngress;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.SessionAccess;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.adapter.StopReason;
import com.netlivecowork.channel.contract.port.AdapterCatalog;
import com.netlivecowork.channel.contract.port.ApplicationIntakePort;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.contract.port.IngressPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DeliveryRepository;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.EntryRepository;
import com.netlivecowork.channel.l2.store.EventRepository;
import com.netlivecowork.channel.l2.store.L2Schema;
import com.netlivecowork.channel.l2.store.RequestRepository;
import java.time.Clock;
import java.time.Duration;

/**
 * L2 装配入口：仓储、受理、派发、事件接管、投递与连接调度。框架无关，可由任意宿主周期调用 tick()。
 */
public final class L2Module implements AutoCloseable {

    private final com.netlivecowork.channel.contract.port.BackendAccessPort backendAccess;
    private final UserSessionAccessService sessionAccess;
    private final Clock managementClock;
    private final L2Settings settings;
    private final Clock clock;
    private final Db db;
    private final EntryRepository entries;
    private final DirectoryRepository directory;
    private final RequestRepository requests;
    private final DeliveryRepository deliveries;
    private final EventRepository events;
    private final ConnectionManager connections;
    private final HostFacilities hosts;
    private final BackendDispatcher dispatcher;
    private final OutboxService outbox;
    private final EventIntakeService intake;
    private final OwnershipRefreshPump ownershipRefresh;
    private final ManagementService management;
    private final SubmitService submit;
    private final GrantService grants;
    private final DurableInboxService durableInbox;
    private final ManagedEntryService managedEntries;
    private final CompletionSubscriptions completionSubscriptions;
    private final AdmissionService admission;
    private final WelinkGroupAccess welinkGroups;

    public L2Module(Db db, Clock clock, L2Settings settings, AdapterCatalog catalog, BackendAccessPort backend,
                    SecretBox secretBox) {
        this.backendAccess=backend;
        this.settings = settings;
        this.clock = clock;
        this.db = db;
        L2Schema.apply(db);
        this.entries = new EntryRepository(db, clock);
        this.directory = new DirectoryRepository(db, clock);
        this.welinkGroups = new WelinkGroupAccess(db, clock, directory);
        this.requests = new RequestRepository(db, clock);
        this.deliveries = new DeliveryRepository(db, clock);
        this.events = new EventRepository(db, clock);
        this.grants = new GrantService(db, clock, backend);
        this.grants.bindWelinkGroups(welinkGroups);
        var hostSubscriptions = new HostSubscriptionDeliveries(db, directory, backend, grants);
        this.grants.bindHostSubscriptions(hostSubscriptions);
        this.dispatcher = new BackendDispatcher(settings, clock, entries, directory, requests, backend, grants);
        this.dispatcher.bindWelinkGroups(welinkGroups);
        CommandInterpreter interpreter = new CommandInterpreter(directory, requests, grants);
        this.submit = new SubmitService(db, clock, settings, directory, requests, deliveries, interpreter,
            dispatcher, grants, catalog, welinkGroups);
        this.admission = new AdmissionService(clock, settings, entries, directory, requests, submit);
        this.admission.bindWelinkGroups(welinkGroups);

        HostFacilities[] hostHolder = new HostFacilities[1];
        ConnectionManager[] managerHolder = new ConnectionManager[1];
        this.connections = new ConnectionManager(clock, entries, catalog,
            entry -> hostHolder[0].hostFor(entry, adapterVersion(catalog, entry)));
        managerHolder[0] = connections;
        InboundDispositionFactory dispositionFactory =
            (entryRef, epoch) -> new com.netlivecowork.channel.l2.store.InboundDispositionStore(db, clock,
                entryRef, epoch);
        this.managementClock=clock;
        this.sessionAccess=new UserSessionAccessService(db,clock,directory,backend,grants);
        this.durableInbox=new DurableInboxService(db,clock,deliveries,directory,grants);
        ManagementService[] managementHolder = new ManagementService[1];
        this.managedEntries=new ManagedEntryService(db,clock,grants.entryPermissions(),new ManagedEntryService.WelinkAuth() {
            @Override public boolean available() {
                return welinkRuntimeAvailable && managementHolder[0] != null && managementHolder[0].supportsWelink();
            }
            @Override public com.netlivecowork.channel.contract.adapter.AuthSession begin(String entryRef) {
                return managementHolder[0].beginEntryAuth(entryRef);
            }
            @Override public com.netlivecowork.channel.contract.adapter.AuthSession status(String entryRef, String authRef) {
                return managementHolder[0].entryAuthStatus(entryRef, authRef);
            }
            @Override public void cancel(String entryRef, String authRef) {
                managementHolder[0].cancelEntryAuth(entryRef, authRef);
            }
            @Override public void disconnect(String entryRef) {
                managementHolder[0].stopManagedEntry(entryRef);
            }
            @Override public boolean isEntryConnected(String entryRef) {
                if (managementHolder[0] == null) return false;
                EntryConfig cfg = managementHolder[0].findEntry(entryRef);
                return cfg != null && cfg.enabled();
            }
            @Override public boolean hasCredentials(String entryRef) {
                EntryRepository.SecretRow row = entries.secretByPurpose(entryRef, "welink_credentials");
                if (row == null) return false;
                if (secretBox == null) return true;
                try {
                    var node = Json.read(secretBox.decrypt(row.cipher(), row.keyId()));
                    return !node.path("ak").asText("").isBlank() && !node.path("sk").asText("").isBlank();
                } catch (RuntimeException e) {
                    return false;
                }
            }
            @Override public void logout(String entryRef) {
                if (managementHolder[0] != null) {
                    managementHolder[0].stopManagedEntry(entryRef);
                }
                entries.deleteSecretByPurpose(entryRef, "welink_credentials");
            }
        });
        this.hosts = new HostFacilities(clock, admission,
            (entryRef, event) -> managerHolder[0].handleEvent(entryRef, event), entries, directory, deliveries,
            backend, secretBox, dispositionFactory, sessionAccess,
            new SessionHistoryService(db,clock,catalog,backend,grants,requests),
             durableInbox, welinkGroups);
        hostHolder[0] = hosts;
         this.outbox = new OutboxService(settings, clock, entries, directory, deliveries, connections, grants, welinkGroups);
        this.outbox.bindInbox(durableInbox);
        this.intake = new EventIntakeService(db, clock, settings, directory, requests, events, deliveries,
            backend);
        this.intake.bindCatalog(catalog);
        this.intake.bindHostSubscriptions(hostSubscriptions);
        this.completionSubscriptions = new CompletionSubscriptions(db, clock, backend, hostSubscriptions, deliveries, intake);
        this.dispatcher.bindInteractionIntake(this.intake);
        this.management = new ManagementService(db, clock, settings, entries, directory, deliveries, catalog,
            connections, backend, hosts);
        managementHolder[0] = this.management;
        this.ownershipRefresh = new OwnershipRefreshPump(directory, management, settings, clock);
    }

    private static String adapterVersion(AdapterCatalog catalog, EntryConfig entry) {
        var descriptor = catalog.descriptor(entry.adapterType());
        return descriptor == null ? "unknown" : descriptor.implementationVersion();
    }

    /** Invoked only by the authenticated Channel administration entry, never by a platform user. */
    public com.netlivecowork.channel.contract.DeviceAccess.Ticket issueDeviceEnrollment(String requestId,String serviceRef,String deviceRef){
        if(requestId==null||!requestId.matches("[A-Za-z0-9._~-]{1,128}")||serviceRef==null||deviceRef==null)
            throw new com.netlivecowork.channel.contract.ChannelContractException(com.netlivecowork.channel.contract.ChannelErrorCode.INVALID_ARGUMENT,"A fixed enrollment request, service and device are required");
        db.tx(c->{
            var prior=db.queryOne("SELECT meta,payload FROM l2_kv_store WHERE kind='DEV_AUTH' AND k1=? AND k2='' AND k3=''",rs->java.util.List.of(rs.getString(1),rs.getString(2)),requestId);
            if(prior!=null&&(!prior.get(0).equals(serviceRef)||!prior.get(1).equals(deviceRef)))
                throw new com.netlivecowork.channel.contract.ChannelContractException(com.netlivecowork.channel.contract.ChannelErrorCode.REQUEST_CONFLICT,"Enrollment authorization already has different parameters");
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                VALUES('DEV_AUTH',?,'','',0,?,?,NULL) ON CONFLICT DO NOTHING
                """, requestId, serviceRef, deviceRef);
            return null;
        });
        return backendAccess.issueDeviceEnrollment(new com.netlivecowork.channel.contract.DeviceAccess.Authorization(
            settings.tenantRef(),settings.workspaceRef(),requestId,serviceRef,deviceRef)).toCompletableFuture().join();
    }

    /** Administrative entry only; device revocation is separate from user/session grants. */
    public void revokeDevice(String deviceRef){
        backendAccess.revokeDevice(deviceRef,new com.netlivecowork.channel.contract.TrustedCall(
            settings.tenantRef(),settings.workspaceRef(),"channel-administration","channel-administrator",null,0,
            clock.instant().plusSeconds(20))).toCompletableFuture().join();
    }
    public EventIntakeService intake() {
        return intake;
    }

    public ManagementService management() {
        return management;
    }

    private void requireManager(com.netlivecowork.channel.contract.SessionAccess.Manager manager) {
        if(manager==null || manager.principalRef()==null || manager.authenticationRef()==null || manager.validUntil()==null || !manager.validUntil().isAfter(managementClock.instant()))
            throw new com.netlivecowork.channel.contract.ChannelContractException(com.netlivecowork.channel.contract.ChannelErrorCode.AUTH_REQUIRED,"Current authenticated CoWork context is required");
    }
    private com.netlivecowork.channel.contract.TrustedCall managerCall(com.netlivecowork.channel.contract.SessionAccess.Manager m) {
        requireManager(m);return new com.netlivecowork.channel.contract.TrustedCall(settings.tenantRef(),settings.workspaceRef(),"cowork-management",m.principalRef(),m.authenticationRef(),0,m.validUntil());
    }
    public com.netlivecowork.channel.contract.SessionAccess.View getSessionAccess(com.netlivecowork.channel.contract.SessionAccess.Manager m) {return sessionAccess.get(managerCall(m),()->requireManager(m));}
    public com.netlivecowork.channel.contract.SessionAccess.Saved saveSessionAccess(com.netlivecowork.channel.contract.SessionAccess.Manager m,com.netlivecowork.channel.contract.SessionAccess.Save request) {return sessionAccess.save(managerCall(m),request,()->requireManager(m));}
    public com.netlivecowork.channel.contract.SessionAccess.Saved saveSessionAccess(com.netlivecowork.channel.contract.SessionAccess.Manager m,
            com.netlivecowork.channel.contract.SessionAccess.Save request, String service) {
        if(request.workspaceRefs()==null)return saveSessionAccess(m,request);
        var eligible=hostEntryWorkspaces(m,service).stream().map(com.netlivecowork.channel.contract.SessionWorkspace::sessionWorkspaceRef)
            .collect(java.util.stream.Collectors.toSet());
        return sessionAccess.save(managerCall(m),request,()->requireManager(m),eligible);
    }
    public java.util.List<String> personalCreationWorkspaces(com.netlivecowork.channel.contract.SessionAccess.Manager m) {
        return sessionAccess.creationRefs(managerCall(m));
    }
    public long personalAccessGeneration(com.netlivecowork.channel.contract.SessionAccess.Manager m,String ref,boolean workspace) {
        return sessionAccess.accessGeneration(managerCall(m),ref,workspace);
    }
    public boolean groupSession(String target) {
        return welinkGroups.isGroupSession(target);
    }
    public com.netlivecowork.channel.contract.SessionAccess.Saved lookupSessionAccess(com.netlivecowork.channel.contract.SessionAccess.Manager m,String requestId) {return sessionAccess.lookup(managerCall(m),requestId,()->requireManager(m));}

    private volatile boolean welinkRuntimeAvailable;
    private volatile com.fasterxml.jackson.databind.node.ObjectNode welinkDefaultSettings =
        com.netlivecowork.channel.contract.json.Json.obj();

    public void setWelinkDefaultSettings(com.fasterxml.jackson.databind.node.ObjectNode defaults, boolean runtimeAvailable) {
        this.welinkDefaultSettings = defaults == null ? com.netlivecowork.channel.contract.json.Json.obj() : defaults.deepCopy();
        this.welinkRuntimeAvailable = runtimeAvailable;
    }

    public synchronized void registerHostEntry(com.netlivecowork.channel.contract.SessionAccess.Manager manager,
                                               String service, String entryRef, String permission, String kind, String relayDigest) {
        requireManager(manager);
        var reference = EntryPermissionService.reference(service, permission);
        if (!entryRef.matches("[A-Za-z0-9][A-Za-z0-9._~-]{0,127}")
                || !java.util.Set.of("chat", "console", "welink").contains(kind) || !relayDigest.matches("[a-f0-9]{64}"))
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.INVALID_ARGUMENT, "Invalid managed entry");
        if ("welink".equals(kind)) {
            registerWelinkHostEntry(manager, reference, entryRef);
            return;
        }
        var existing = management.findEntry(entryRef);
        if (existing == null) {
            existing = management.createEntry(new EntryConfig(settings.tenantRef(), settings.workspaceRef(), entryRef,
                kind.equals("chat") ? "Web Chat" : "Web Console", "web", 1, 1, 1, true,
                com.netlivecowork.channel.contract.json.Json.obj().put("hostRelayDigest", relayDigest),
                java.util.Map.of(), null, reference.stored()), "web:" + entryRef);
        }
        var identity = directory.identity(entryRef, existing.accountBindingEpoch(), "USER", "host-web");
        if (!existing.enabled() || !existing.channelPolicyRef().equals(reference.stored())
                || !relayDigest.equals(existing.settings().path("hostRelayDigest").asText())
                || (identity != null && !identity.callerRef().equals(manager.principalRef())))
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED, "The host entry binding changed");
        if (identity == null) {
            requireManager(manager);
            management.bindIdentity(entryRef, "USER", "host-web", manager.principalRef());
        }
    }

    private void registerWelinkHostEntry(com.netlivecowork.channel.contract.SessionAccess.Manager manager,
                                         EntryPermissionService.Reference reference, String entryRef) {
        var existing = management.findEntry(entryRef);
        if (existing == null) {
            var entrySettings = welinkDefaultSettings.deepCopy();
            if (!entrySettings.has("env")) entrySettings.put("env", "prod");
            if (!entrySettings.has("channel")) entrySettings.put("channel", "NetLIVE Cowork");
            existing = management.createEntry(new EntryConfig(settings.tenantRef(), settings.workspaceRef(), entryRef,
                "WeLink", "bridgeruntime", 1, 1, 1, true,
                entrySettings, java.util.Map.of(), null, reference.stored()), "welink:" + entryRef);
        } else {
            ObjectNode merged = (existing.settings() != null && existing.settings().isObject())
                ? ((ObjectNode) existing.settings()).deepCopy() : Json.obj();
            boolean changed = false;
            if (!merged.path("groupChatEnabled").asBoolean(false)
                    && welinkDefaultSettings.path("groupChatEnabled").asBoolean(false)) {
                merged.put("groupChatEnabled", true);
                changed = true;
            }
            String defaultRunPolicy = welinkDefaultSettings.path("requestRunPolicy").asText("");
            if (!defaultRunPolicy.isBlank()
                    && !"forwardToProvider".equals(merged.path("requestRunPolicy").asText(""))
                    && "forwardToProvider".equals(defaultRunPolicy)) {
                merged.put("requestRunPolicy", defaultRunPolicy);
                changed = true;
            }
            if (changed) {
                existing = management.updateEntry(new EntryConfig(existing.tenantRef(), existing.workspaceRef(),
                    existing.entryRef(), existing.name(), existing.adapterType(), existing.configVersion(),
                    existing.revision(), existing.accountBindingEpoch(), true, merged, existing.credentials(),
                    existing.connectionPolicy(), existing.channelPolicyRef()), existing.revision(), null);
            } else if (!existing.enabled()) {
                existing = management.setEntryEnabled(entryRef, true, existing.revision());
            }
        }
        var identity = directory.identity(entryRef, existing.accountBindingEpoch(), "USER", "host-welink");
        if (!existing.channelPolicyRef().equals(reference.stored())
                || !"bridgeruntime".equals(existing.adapterType())
                || (identity != null && !identity.callerRef().equals(manager.principalRef())))
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED, "The WeLink entry binding changed");
        if (identity == null) {
            requireManager(manager);
            management.bindIdentity(entryRef, "USER", "host-welink", manager.principalRef());
        }
        String ownerSubject = manager.subject() == null ? "" : manager.subject().trim();
        if (!ownerSubject.isBlank() && !"host-welink".equals(ownerSubject)) {
            var ownerBinding = directory.identity(entryRef, existing.accountBindingEpoch(), "USER", ownerSubject);
            if (ownerBinding == null) {
                requireManager(manager);
                management.bindIdentity(entryRef, "USER", ownerSubject, manager.principalRef());
            }
        }
    }

    public java.util.List<com.netlivecowork.channel.contract.SessionWorkspace> hostEntryWorkspaces(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String service) {
        return backendAccess.creationWorkspaces(managerCall(manager), service).toCompletableFuture().join();
    }

    private EntryConfig groupManagementEntry(SessionAccess.Manager manager, String service, String expectedEntry) {
        requireManager(manager);
        var managed = managedEntries.findRecord(service, manager.principalRef(), "welink");
        if (managed == null || (expectedEntry != null && !expectedEntry.equals(managed.entryRef()))) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The WeLink entry is unavailable to this holder");
        }
        var current = entries.find(managed.entryRef());
        if (current == null || !WelinkGroupAccess.ADAPTER.equals(current.adapterType())
            || !EntryPermissionService.reference(managed.serviceRef(), managed.permissionRef()).stored().equals(current.channelPolicyRef())) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The WeLink entry binding changed");
        }
        return current;
    }

    public ObjectNode welinkGroupChallenge(SessionAccess.Manager manager, String service, String entryRef) {
        var entry = groupManagementEntry(manager, service, entryRef);
        managedEntries.connectedEntry(service, manager.principalRef(), "welink");
        return welinkGroups.challenge(entry, manager.principalRef(), manager.subject());
    }

    public ObjectNode welinkGroupAccess(SessionAccess.Manager manager, String service) {
        requireManager(manager);
        var managed = managedEntries.findRecord(service, manager.principalRef(), "welink");
        if (managed == null) {
            var empty = Json.obj().put("groupChatEnabled", welinkDefaultSettings.path("groupChatEnabled").asBoolean(false))
                .put("welinkConnected", false);
            empty.putArray("groups");
            return empty;
        }
        var entry = groupManagementEntry(manager, service, null);
        var result = welinkGroups.list(entry, manager.principalRef());
        result.put("welinkConnected", entry.enabled());
        return result;
    }

    public ObjectNode registerWelinkGroup(SessionAccess.Manager manager, String service, String entryRef,
                                          String groupId, String displayName) {
        var entry = groupManagementEntry(manager, service, entryRef);
        managedEntries.connectedEntry(service, manager.principalRef(), "welink");
        var result = welinkGroups.registerGroup(entry, manager.principalRef(), manager.subject(), groupId, displayName);
        result.put("welinkConnected", entry.enabled());
        return result;
    }

    public ObjectNode removeWelinkGroup(SessionAccess.Manager manager, String service, String groupRef, long revision) {
        var entry = groupManagementEntry(manager, service, null);
        welinkGroups.removeGroup(entry, groupRef, manager.principalRef(), revision);
        var result = welinkGroups.list(entry, manager.principalRef());
        result.put("welinkConnected", entry.enabled());
        return result;
    }

    public record WelinkGroupPushTarget(String entryRef, String groupId) {}

    public WelinkGroupPushTarget welinkGroupForPush(SessionAccess.Manager manager, String service, String groupRef) {
        var entry = groupManagementEntry(manager, service, null);
        managedEntries.connectedEntry(service, manager.principalRef(), "welink");
        String groupId = welinkGroups.activeGroupIdForPush(entry, groupRef, manager.principalRef());
        return new WelinkGroupPushTarget(entry.entryRef(), groupId);
    }

    public ObjectNode welinkGroupWorkspaces(SessionAccess.Manager manager, String service, String entryRef) {
        groupManagementEntry(manager, service, entryRef);
        var result = Json.obj();
        var items = result.putArray("workspaces");
        for (var workspace : hostEntryWorkspaces(manager, service)) {
            if (workspace.canCreate()) {
                items.addObject().put("workspaceRef", workspace.sessionWorkspaceRef())
                    .put("label", workspace.label())
                    .put("location", workspace.location());
            }
        }
        return result;
    }

    public ObjectNode confirmWelinkGroupDisclosure(SessionAccess.Manager manager, String service, String groupRef,
                                                  String workspace, long revision, long audienceRevision) {
        return confirmWelinkGroupDisclosure(manager, service, groupRef, workspace, revision,
            Long.valueOf(audienceRevision), null, null);
    }

    public ObjectNode confirmWelinkGroupDisclosure(SessionAccess.Manager manager, String service, String groupRef,
                                                  String workspace, long revision, Long audienceRevision,
                                                  String memberPolicy, String displayName) {
        var entry = groupManagementEntry(manager, service, null);
        if (hostEntryWorkspaces(manager, service).stream()
            .noneMatch(w -> w.canCreate() && w.sessionWorkspaceRef().equals(workspace))) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The workspace is unavailable to this holder");
        }
        requireManager(manager);
        welinkGroups.confirmDisclosure(entry, groupRef, manager.principalRef(), workspace, revision,
            audienceRevision, memberPolicy, displayName);
        var result = welinkGroups.list(entry, manager.principalRef());
        result.put("welinkConnected", entry.enabled());
        return result;
    }

    public ObjectNode revokeWelinkGroupDisclosure(SessionAccess.Manager manager, String service, String ref, long revision) {
        var entry = groupManagementEntry(manager, service, null);
        welinkGroups.revokeDisclosure(entry, ref, manager.principalRef(), revision);
        var result = welinkGroups.list(entry, manager.principalRef());
        result.put("welinkConnected", entry.enabled());
        return result;
    }

    public ObjectNode inviteWelinkMember(SessionAccess.Manager manager, String service, String groupRef,
                                         String account, String subject, String principal, boolean submit, boolean approve) {
        var entry = groupManagementEntry(manager, service, null);
        return welinkGroups.invite(entry, groupRef, manager.principalRef(), account, subject, principal, submit, approve);
    }

    public ObjectNode addWelinkMember(SessionAccess.Manager manager, String service, String groupRef,
                                      String account, String subject, String principal, boolean submit, boolean approve) {
        var entry = groupManagementEntry(manager, service, null);
        var result = welinkGroups.addMember(entry, groupRef, manager.principalRef(), account, subject, principal, submit, approve);
        result.put("welinkConnected", entry.enabled());
        return result;
    }

    public ObjectNode redeemWelinkInvitation(String invitation, String verifiedSubject) {
        return welinkGroups.redeem(invitation, verifiedSubject);
    }

    public void startWelinkBrowserLogin(String invitation, String state, String browserNonce) {
        welinkGroups.startBrowserLogin(invitation, state, browserNonce);
    }

    public String consumeWelinkBrowserLogin(String state, String browserNonce) {
        return welinkGroups.consumeBrowserLogin(state, browserNonce);
    }

    public ObjectNode redeemWelinkBrowserInvitation(String invitationDigest, String verifiedSubject) {
        return welinkGroups.redeemDigest(invitationDigest, verifiedSubject);
    }

    public ObjectNode revokeWelinkMember(SessionAccess.Manager manager, String service, String groupRef, String account) {
        var entry = groupManagementEntry(manager, service, null);
        welinkGroups.revokeMember(entry, groupRef, manager.principalRef(), account);
        return Json.obj().put("status", "revoked");
    }

    public ObjectNode changeWelinkGroupSession(SessionAccess.Manager manager, String service, String groupRef,
                                               String requestId, long expectedSelection) {
        if (requestId == null || !requestId.matches("[a-zA-Z0-9._~-]{1,128}") || expectedSelection < 0)
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid group session change");
        var entry = groupManagementEntry(manager, service, null);
        var plan = welinkGroups.beginSessionChange(entry, groupRef, manager.principalRef(), requestId, expectedSelection);
        if (plan.result() != null) return WelinkGroupAccess.sessionResult(plan.result(), expectedSelection);
        var call = new com.netlivecowork.channel.contract.TrustedCall(entry.tenantRef(), entry.workspaceRef(),
            entry.entryRef(), manager.principalRef(), manager.authenticationRef(), entry.revision(), manager.validUntil(),
            new com.netlivecowork.channel.contract.WeLinkGroupExecution(groupRef, plan.ownerSubject(), plan.ownerSubject(),
                plan.groupRevision(), "session.create"));
        var key = "wg-create-" + com.netlivecowork.channel.infra.Digests.sha256(groupRef + "\0" + requestId);
        try {
            var created = backendAccess.createSession(call, key, plan.workspace(), "", false).toCompletableFuture().join();
            return welinkGroups.finishSessionChange(entry, groupRef, manager.principalRef(), requestId, plan, created);
        } catch (java.util.concurrent.CompletionException failure) {
            if (failure.getCause() instanceof com.netlivecowork.channel.contract.SessionCreation.NotStarted notStarted) {
                welinkGroups.releaseUnstartedSessionChange(groupRef, requestId);
                throw notStarted;
            }
            throw failure;
        }
    }

    public DirectoryRepository.DestinationRow completionDestination(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String service, String entryRef,
            String permissionRef, String targetRef, String kind) {
        requireManager(manager);
        var entry = management.findEntry(entryRef);
        var reference = EntryPermissionService.reference(service, permissionRef);
        boolean isWelink = "welink".equals(kind);
        String expectedAdapter = isWelink ? "bridgeruntime" : "web";
        String subjectKey = isWelink ? "host-welink" : "host-web";
        if (entry == null || !entry.enabled())
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.UNAVAILABLE,
                isWelink ? "The WeLink entry is unavailable" : "The Web entry is unavailable");
        if (!java.util.Set.of("chat", "console", "welink").contains(kind) || !expectedAdapter.equals(entry.adapterType())
                || !reference.stored().equals(entry.channelPolicyRef()))
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED, "The entry inbox belongs to another owner");
        var identity = directory.identity(entryRef, entry.accountBindingEpoch(), "USER", subjectKey);
        if (identity == null || !manager.principalRef().equals(identity.callerRef()))
            throw new com.netlivecowork.channel.contract.ChannelContractException(
                com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED, "The entry inbox identity is no longer authorized");
        var destination = grants.withEntryPermissions(entryRef, true, () -> {
            if (!grants.canAct(entry.tenantRef(),entry.workspaceRef(),entryRef,manager.principalRef(),targetRef,"target.read"))
                throw new com.netlivecowork.channel.contract.ChannelContractException(
                    com.netlivecowork.channel.contract.ChannelErrorCode.PERMISSION_DENIED, "Channel has no access to the subscription session");
            grants.currentHostEntry(entryRef, targetRef, null, null);
            VerifiedIngress.ExternalReplyTarget replyTarget = isWelink
                ? new VerifiedIngress.ExternalReplyTarget(
                    VerifiedIngress.Audience.PERSONAL, "direct:" + subjectKey,
                    com.netlivecowork.channel.contract.json.Json.obj()
                        .put("businessSessionDomain", "im")
                        .put("businessSessionType", "direct")
                        .put("sendUserAccount", manager.subject() == null ? "" : manager.subject())
                        .put("businessSessionId", manager.subject() == null ? "" : manager.subject()))
                : VerifiedIngress.ExternalReplyTarget.personalConversation(subjectKey);
            String destinationRef = admission.ensureDestination(entry, identity.callerRef(), identity.revision(),
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, subjectKey), replyTarget);
            return directory.destination(destinationRef);
        });
        submit.ensureCompletionSource(entry, identity.callerRef(), targetRef);
        return destination;
    }

    public com.netlivecowork.channel.contract.SessionAccess.View hostEntrySessions(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager) {
        return sessionAccess.available(managerCall(manager), () -> requireManager(manager));
    }

    public com.fasterxml.jackson.databind.node.ArrayNode listManagedEntries(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef) {
        requireManager(manager);
        return managedEntries.listEntries(serviceRef, manager.principalRef());
    }

    public com.fasterxml.jackson.databind.node.ObjectNode listCompletionSubscriptions(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String service, String after) {
        requireManager(manager);
        return completionSubscriptions.list(service, manager.principalRef(), after);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode getCompletionSubscription(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String service, String ref) {
        requireManager(manager);
        return completionSubscriptions.get(service, manager.principalRef(), ref);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode createCompletionSubscription(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String service, String kind,
            String target, long epoch, String requestId) {
        var existing = managedEntries.findRecord(service, manager.principalRef(), kind);
        String effectiveService = existing != null ? existing.serviceRef() : service;
        return completionSubscriptions.create(managerCall(manager), effectiveService, kind, target, epoch, requestId, () -> {
            var entry = managedEntries.connectedEntry(service, manager.principalRef(), kind);
            var destination = completionDestination(manager, entry.serviceRef(), entry.entryRef(), entry.permissionRef(), target, kind);
            var grant = grants.currentHostEntry(entry.entryRef(), target, null, null);
            return new CompletionSubscriptions.AuthorizedDestination(destination, grant);
        });
    }

    public com.fasterxml.jackson.databind.node.ObjectNode changeCompletionSubscription(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String service, String ref,
            String requestId, long revision, boolean recover) {
        return completionSubscriptions.change(managerCall(manager), service, ref, requestId, revision, recover);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode managedEntrySelection(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind) {
        requireManager(manager);
        var selection = managedEntries.selection(serviceRef, manager.principalRef(), kind);
        var suspended = selection.putArray("suspendedWorkspaceRefs");
        if (!selection.path("entryScopedCreation").asBoolean()) {
            for (var workspace : selection.path("workspaceRefs")) {
                String ref = workspace.asText();
                long generation = selection.path("channelGenerations").path("workspace:" + ref).asLong(0);
                if (!grants.legacyWorkspaceAllowed(settings.tenantRef(), settings.workspaceRef(),
                        manager.principalRef(), ref, generation)) suspended.add(ref);
            }
        }
        return selection;
    }

    public com.fasterxml.jackson.databind.node.ObjectNode saveManagedEntrySelection(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind,
            String requestId, long expectedRevision, java.util.List<String> sessionIds,
            java.util.List<String> workspaceRefs, java.util.Map<String, Long> channelGenerations) {
        requireManager(manager);
        return managedEntries.saveSelection(serviceRef, manager.principalRef(), kind, requestId, expectedRevision,
            sessionIds, workspaceRefs, channelGenerations);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode lookupManagedEntrySelection(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind, String requestId) {
        requireManager(manager);
        return managedEntries.lookupSelection(serviceRef, manager.principalRef(), kind, requestId);
    }

    public java.util.List<String> syncAllManagedEntries(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef,
            String requestId, java.util.List<String> sessionIds, java.util.List<String> workspaceRefs,
            java.util.Map<String, Long> channelGenerations) {
        requireManager(manager);
        return managedEntries.syncAllEntriesSelection(serviceRef, manager.principalRef(), requestId,
            sessionIds, workspaceRefs, channelGenerations);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode connectManagedEntry(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind) {
        requireManager(manager);
        var connected = managedEntries.connectScoped(serviceRef, manager.principalRef(), kind,
            (storedServiceRef, entryRef, permissionRef, entryKind, relayDigest) ->
                registerHostEntry(manager, storedServiceRef, entryRef, permissionRef, entryKind, relayDigest));
        seedNewlyConnectedEntryIfEmpty(manager, serviceRef, kind);
        return connected;
    }

    private void seedNewlyConnectedEntryIfEmpty(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind) {
        try {
            var current = managedEntries.selection(serviceRef, manager.principalRef(), kind);
            if (!current.path("sessionIds").isEmpty() || !current.path("workspaceRefs").isEmpty()) return;
            var view = hostEntrySessions(manager);
            java.util.List<String> sessions = new java.util.ArrayList<>();
            java.util.Map<String, Long> gens = new java.util.HashMap<>();
            java.util.Set<String> wsRefs = new java.util.LinkedHashSet<>();
            java.util.List<com.netlivecowork.channel.contract.SessionWorkspace> creatable = hostEntryWorkspaces(manager, null)
                .stream().filter(com.netlivecowork.channel.contract.SessionWorkspace::canCreate).toList();
            java.util.Set<String> validWs = new java.util.HashSet<>();
            for (var ws : creatable) validWs.add(ws.sessionWorkspaceRef());
            for (var item : view.items()) {
                if (!item.selected() || groupSession(item.targetRef())) continue;
                sessions.add(item.targetRef());
                gens.put(item.targetRef(), personalAccessGeneration(manager, item.targetRef(), false));
                if (item.workspaceRef() != null && validWs.contains(item.workspaceRef())) {
                    wsRefs.add(item.workspaceRef());
                } else {
                    for (var ws : creatable) {
                        if (ws.label().equals(item.workspaceLabel()) && ws.location().equals(item.location())) {
                            wsRefs.add(ws.sessionWorkspaceRef());
                        }
                    }
                }
            }
            if (sessions.isEmpty() && wsRefs.isEmpty()) return;
            String reqId = "autoseed-" + com.netlivecowork.channel.infra.Ids.random(16);
            managedEntries.saveSelection(serviceRef, manager.principalRef(), kind, reqId,
                current.path("revision").asLong(0), sessions, new java.util.ArrayList<>(wsRefs), gens);
        } catch (RuntimeException ignored) {
            // Best-effort auto-seed on connect must never block connecting an entry.
        }
    }

    public com.fasterxml.jackson.databind.node.ObjectNode welinkEntryAuth(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef) {
        requireManager(manager);
        return managedEntries.welinkAuth(serviceRef, manager.principalRef());
    }

    public String connectedWelinkEntryRef(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef) {
        requireManager(manager);
        return managedEntries.connectedEntry(serviceRef, manager.principalRef(), "welink").entryRef();
    }

    public com.fasterxml.jackson.databind.node.ObjectNode disconnectManagedEntry(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind) {
        return disconnectManagedEntry(manager, serviceRef, kind, false);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode disconnectManagedEntry(
            com.netlivecowork.channel.contract.SessionAccess.Manager manager, String serviceRef, String kind,
            boolean clearCredentials) {
        requireManager(manager);
        return managedEntries.disconnect(serviceRef, manager.principalRef(), kind, clearCredentials);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode redeemManagedBrowser(String serviceRef, String kind, String ticket) {
        return managedEntries.redeemBrowser(serviceRef, kind, ticket);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode redeemManagedBrowserDirect(String kind, String ticket) {
        return managedEntries.redeemBrowserDirect(kind, ticket);
    }

    public String resolveManagedBrowserToken(String entryRef, String browserToken) {
        return managedEntries.resolveBrowserRelayToken(entryRef, browserToken);
    }

    public boolean isManagedEntry(String entryRef) {
        return managedEntries.isManagedEntry(entryRef);
    }

    public com.fasterxml.jackson.databind.node.ObjectNode verifyManagedBrowser(String serviceRef, String kind, String browserToken) {
        return managedEntries.verifyBrowser(serviceRef, kind, browserToken);
    }

    GrantService grants() {
        return grants;
    }

    /** 管理展示投影：最近 N 条入站处置，不作为保留或去重依据（S70）。 */
    public java.util.List<com.netlivecowork.channel.contract.InboundDisposition> inboundDispositions(
        String entryRef, int limit) {
        EntryConfig entry = entries.find(entryRef);
        if (entry == null) {
            throw new IllegalArgumentException("unknown entry: " + entryRef);
        }
        return com.netlivecowork.channel.l2.store.InboundDispositionStore.recent(db, entryRef,
            entry.accountBindingEpoch(), limit);
    }

    public ConnectionManager connections() {
        return connections;
    }

    // ---- 模块内部视图：仅同包测试与内部服务使用，装配层不得依赖 ----

    SubmitService submit() {
        return submit;
    }

    EntryRepository entries() {
        return entries;
    }

    DirectoryRepository directory() {
        return directory;
    }

    RequestRepository requests() {
        return requests;
    }

    DeliveryRepository deliveries() {
        return deliveries;
    }

    EventRepository events() {
        return events;
    }

    /** 绑定到具体接入实例的入口端口，供受信控制器使用。 */
    IngressPort ingress(String entryRef) {
        EntryConfig entry = entries.find(entryRef);
        if (entry == null) {
            throw new IllegalStateException("unknown entry: " + entryRef);
        }
        return hosts.hostFor(entry, "controller").ingress();
    }

    public void start() {
        connections.startAll();
    }

    /** 周期任务：回收陈旧派发、派发、投递、重试关联、连接监督。返回本轮动作数。 */
    public void notifySessionCompleted(String targetRef) {
        completionSubscriptions.notifySessionCompleted(targetRef);
    }

    public int tick() {
        durableInbox.sweep();
        int actions = 0;
        actions += requests.requeueStaleDispatches(clock.instant().minus(Duration.ofMinutes(5)));
        actions += dispatcher.dispatchPending(settings.dispatchBatch());
        actions += dispatcher.reconcileUnknown(10);
        actions += submit.reconcileCreation(entries);
        actions += outbox.deliverPending(settings.outboxBatch());
        actions += outbox.reconcileUnknown(10);
        actions += ownershipRefresh.pump();
        completionSubscriptions.poll();
        actions += intake.reprocessPending(10);
        connections.tick();
        String now = clock.instant().toString();
        directory.purgeExpiredAdmissions(clock.instant());
        db.tx(c -> {
            db.update("DELETE FROM l2_kv_store WHERE expires_at IS NOT NULL AND expires_at < ?", now);
            return null;
        });
        return actions;
    }

    @Override
    public void close() {
        completionSubscriptions.close();
        connections.stopAll(StopReason.SHUTDOWN);
        dispatcher.shutdown();
    }
}
