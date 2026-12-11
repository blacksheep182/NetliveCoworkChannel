package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.ChannelResponse;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.VerifiedIngress;
import com.netlivecowork.channel.contract.WeLinkGroupAudience;
import com.netlivecowork.channel.contract.adapter.AuthSession;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.EntryRepository;
import com.netlivecowork.channel.l2.store.L2Schema;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class WelinkManagedEntryAndGroupChatTest {

    @Test void groupQueueKeepsTheOriginalTargetAndDispatchesOneVerifiedActorAtATime() throws Exception {
        var t = new TestModule();
        try (var db = t.db; var module = t.module) {
            var entry = new EntryConfig(TestModule.TENANT, TestModule.WORKSPACE, "welink-fifo", "WeLink", "bridgeruntime",
                1, 1, 1, true, Json.obj().put("groupChatEnabled", true), Map.of(), null, "default");
            module.entries().save(entry, "assistant");
            var directory = module.directory();
            var groups = new WelinkGroupAccess(db, t.clock, directory);
            directory.bindIdentity(entry.entryRef(), 1, "USER", "A", "owner");
            groups.connect(entry, "room", "A", groups.challenge(entry, "owner", "A").path("code").asText());
            String groupRef = groups.list(entry, "owner").path("groups").get(0).path("groupRef").asText();
            groups.observeAudience(entry, new WeLinkGroupAudience("room", 1, Set.of("A", "B", "C"), t.clock.instant().plusSeconds(500)));
            groups.confirmDisclosure(entry, groupRef, "owner", "folder", 1, 1);
            var invitation = groups.invite(entry, groupRef, "owner", "B", "b-w3", "member-b", true, false);
            groups.confirmMember(entry, "room", "B", groups.redeem(invitation.path("invitation").asText(), "b-w3").path("confirmationCode").asText());
            assertThrows(ChannelContractException.class, () -> groups.requireActor(entry, "room", "C", "viewer", WelinkGroupAccess.Action.SUBMIT));
            var original = groups.beginSessionChange(entry, groupRef, "owner", "initial", 0);
            assertThrows(ChannelContractException.class, () -> groups.beginSessionChange(entry, groupRef, "owner", "competitor", 0));
            groups.finishSessionChange(entry, groupRef, "owner", "initial", original, created(t, "old"));
            assertEquals("old", groups.beginSessionChange(entry, groupRef, "owner", "initial", 0).result());

            var admission = new AdmissionService(t.clock, TestModule.settings(), module.entries(), directory, module.requests(), module.submit());
            t.backend.groupAvailability = com.netlivecowork.channel.contract.port.BackendAccessPort.GroupReadiness.OFFLINE;
            assertEquals(ChannelErrorCode.UNAVAILABLE,
                assertInstanceOf(ChannelResponse.Rejected.class, groupMessage(admission, entry, "A", "offline")).error().errorCode());
            t.backend.groupAvailability = com.netlivecowork.channel.contract.port.BackendAccessPort.GroupReadiness.BUSY;
            var first = assertInstanceOf(ChannelResponse.Accepted.class, groupMessage(admission, entry, "A", "one"));
            var second = assertInstanceOf(ChannelResponse.Accepted.class, groupMessage(admission, entry, "B", "two"));
            var third = assertInstanceOf(ChannelResponse.Accepted.class, groupMessage(admission, entry, "A", "three"));
            assertEquals(second.operationRef(),
                assertInstanceOf(ChannelResponse.Accepted.class, groupMessage(admission, entry, "B", "two")).operationRef());
            assertEquals(ChannelErrorCode.RATE_LIMITED,
                assertInstanceOf(ChannelResponse.Rejected.class, groupMessage(admission, entry, "B", "overflow")).error().errorCode());

            var next = groups.beginSessionChange(entry, groupRef, "owner", "replace", 1);
            groups.finishSessionChange(entry, groupRef, "owner", "replace", next, created(t, "new"));
            assertTrue(groups.isGroupSession("old"));
            assertEquals("new", groups.list(entry, "owner").path("groups").get(0).path("currentTargetRef").asText());

            t.backend.groupAvailability = com.netlivecowork.channel.contract.port.BackendAccessPort.GroupReadiness.READY;
            t.clock.advanceMillis(2000);
            module.tick();
            awaitCalls(t, 1);
            assertEquals(first.operationRef(), t.backend.commands.getFirst().context().operationRef());
            assertEquals("old", t.backend.commands.getFirst().context().targetRef());
            assertEquals("A", t.backend.calls.getFirst().group().subject());
            assertFalse(module.requests().claimDispatch(second.operationRef()));
            finishTask(t, first);
            module.tick();
            awaitCalls(t, 2);
            assertEquals(second.operationRef(), t.backend.commands.get(1).context().operationRef());
            assertEquals("b-w3", t.backend.calls.get(1).group().subject());
            assertFalse(module.requests().claimDispatch(third.operationRef()));
            finishTask(t, second);
            module.tick();
            awaitCalls(t, 3);
            assertEquals(third.operationRef(), t.backend.commands.get(2).context().operationRef());
        }
    }

    private static com.netlivecowork.channel.contract.SessionCreation.Created created(TestModule t, String target) {
        return new com.netlivecowork.channel.contract.SessionCreation.Created(
            new com.netlivecowork.channel.contract.SessionSummary(target, "Group", null, true, null,
                new com.netlivecowork.channel.contract.SessionWorkspace("folder", "Folder")),
            new com.netlivecowork.channel.contract.TargetOwnership(target, "owner", target, 1, 1, t.clock.instant().plusSeconds(500)));
    }

    private static ChannelResponse groupMessage(AdmissionService admission, EntryConfig entry, String account, String id) {
        var resolved = admission.resolve(entry, new VerifiedIngress(id, "assistant",
            new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, account),
            new VerifiedIngress.ExternalScope("welink-group", "room"),
            new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.SHARED, "group:room", Json.obj().put("imGroupId", "room")),
            null, null));
        return admission.submit(entry, resolved.admissionRef(), new IngressRequest("1", id, resolved.identity(), resolved.routing(),
            new ChannelOperation.InputSubmit(null, ChannelOperation.Interpretation.LITERAL, List.of(new ContentPart.Text("text", id)), null)));
    }

    private static void awaitCalls(TestModule t, int count) throws InterruptedException {
        for (int attempts = 0; attempts < 100 && t.backend.calls.size() < count; attempts++) Thread.sleep(20);
        assertEquals(count, t.backend.calls.size());
    }

    private static void finishTask(TestModule t, ChannelResponse.Accepted operation) throws InterruptedException {
        var repo = t.module.requests();
        for (int attempts = 0; attempts < 100 && !"DISPATCHED".equals(repo.inboxByOperation(operation.operationRef()).status().name()); attempts++)
            Thread.sleep(20);
        var inbox = repo.inboxByOperation(operation.operationRef());
        var task = repo.ensureTask(TestModule.TENANT, TestModule.WORKSPACE, "old", inbox.flowId(), operation.operationRef(), "task-" + operation.requestId());
        repo.updateTaskStatus(task.taskRef(), com.netlivecowork.channel.contract.TaskStatus.COMPLETED, 1);
    }

    @Test void groupNavigationIsPrivateAndUnconfiguredGroupsCannotSubmitMessages() {
        var t = new TestModule();
        try (var db=t.db; var module=t.module) {
            var entry=new EntryConfig(TestModule.TENANT,TestModule.WORKSPACE,"entry-w","WeLink","bridgeruntime",
                1,1,1,true,Json.obj().put("groupChatEnabled",true),Map.of(),null,"default");
            module.entries().save(entry,"assistant");
            module.directory().bindIdentity(entry.entryRef(),1,"USER","sender","caller");
            var admissions=new AdmissionService(t.clock,TestModule.settings(),module.entries(),module.directory(),module.requests(),module.submit());
            var resolved=admissions.resolve(entry,new VerifiedIngress("group-test","assistant",
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER,"sender"),
                new VerifiedIngress.ExternalScope("welink-group","group"),
                new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.SHARED,"group:group",
                    Json.obj().put("imGroupId", "group")),null,null));
            int index=0;
            var operations=new ArrayList<ChannelOperation>(List.of(new ChannelOperation.SessionList(null,null),new ChannelOperation.WorkspaceList()));
            for (var text:List.of("/list","/workspaces","/use 1","/status"))
                operations.add(new ChannelOperation.InputSubmit(null,ChannelOperation.Interpretation.COMMAND_AWARE,
                    List.of(new ContentPart.Text("p1",text)),null));
            for (var op:operations) {
                var request=new IngressRequest("1","group-"+index++,resolved.identity(),resolved.routing(),op);
                var denied=assertInstanceOf(ChannelResponse.Rejected.class,admissions.submit(entry,resolved.admissionRef(),request));
                assertEquals(ChannelErrorCode.PERMISSION_DENIED,denied.error().errorCode());
                assertTrue(denied.error().message().contains("私聊"),denied.error().message());
            }
            var message = new IngressRequest("1", "group-message", resolved.identity(), resolved.routing(),
                new ChannelOperation.InputSubmit(null, ChannelOperation.Interpretation.LITERAL,
                    List.of(new ContentPart.Text("p1", "hello")), null));
            var denied = assertInstanceOf(ChannelResponse.Rejected.class, admissions.submit(entry, resolved.admissionRef(), message));
            assertEquals(ChannelErrorCode.PERMISSION_DENIED, denied.error().errorCode());
            assertNull(module.requests().inboxByDedupe(SubmitService.requestKey(entry, "caller", "group-message")));
        }
    }

    @Test void onlyOneConcurrentGroupConnectionCanConsumeACode(@TempDir Path dir) throws Exception {
        try (var db = Db.file(dir.resolve("welink-code.db"));
             var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            L2Schema.apply(db);
            var clock = Clock.systemUTC();
            var directory = new DirectoryRepository(db, clock);
            var groups = new WelinkGroupAccess(db, clock, directory);
            var entry = new EntryConfig("tenant", "deployment", "entry-w", "WeLink", "bridgeruntime",
                1, 1, 1, true, Json.obj().put("groupChatEnabled", true), Map.of(), null, "default");
            directory.bindIdentity(entry.entryRef(), 1, "USER", "owner-account", "holder");
            String code = groups.challenge(entry, "holder", "owner-account").path("code").asText();
            var start = new java.util.concurrent.CountDownLatch(1);
            List<java.util.concurrent.Future<Boolean>> attempts = new ArrayList<>();
            for (String groupId : List.of("first-room", "second-room")) {
                attempts.add(pool.submit(() -> {
                    start.await();
                    try {
                        groups.connect(entry, groupId, "owner-account", code);
                        return true;
                    } catch (ChannelContractException rejected) {
                        assertEquals(ChannelErrorCode.PERMISSION_DENIED, rejected.code());
                        return false;
                    }
                }));
            }
            start.countDown();
            assertNotEquals(attempts.get(0).get(), attempts.get(1).get());
            assertEquals(1, groups.list(entry, "holder").path("groups").size());
        }
    }

    @Test void welinkGroupChallengeAndRosterAreBoundToTheOwnerEntryAndAudienceVersion(@TempDir Path dir) {
        try (var db = Db.file(dir.resolve("welink-group.db"))) {
            L2Schema.apply(db);
            var clock = Clock.systemUTC();
            var directory = new DirectoryRepository(db, clock);
            var groups = new WelinkGroupAccess(db, clock, directory);
            var entry = new EntryConfig("tenant", "deployment", "entry-w", "WeLink", "bridgeruntime",
                1, 1, 1, true, Json.obj().put("groupChatEnabled", true), Map.of(), null, "default");
            var anotherEpoch = new EntryConfig("tenant", "deployment", "entry-w", "WeLink", "bridgeruntime",
                1, 1, 2, true, entry.settings(), Map.of(), null, "default");
            new com.netlivecowork.channel.l2.store.EntryRepository(db, clock).save(entry, null);
            directory.bindIdentity(entry.entryRef(), 1, "USER", "owner-account", "holder");

            String expiredCode = groups.challenge(entry, "holder", "owner-account").path("code").asText();
            var expiredClock = Clock.fixed(clock.instant().plusSeconds(301), java.time.ZoneOffset.UTC);
            var afterExpiry = new WelinkGroupAccess(db, expiredClock, directory);
            assertThrows(ChannelContractException.class,
                () -> afterExpiry.connect(entry, "expired-room", "owner-account", expiredCode));

            String code = groups.challenge(entry, "holder", "owner-account").path("code").asText();
            assertThrows(ChannelContractException.class, () -> groups.connect(entry, "room", "other-account", code));
            assertThrows(ChannelContractException.class, () -> groups.connect(anotherEpoch, "room", "owner-account", code));
            groups.connect(entry, "room", "owner-account", code);
            assertThrows(ChannelContractException.class, () -> groups.connect(entry, "room", "owner-account", code));
            assertFalse(groups.canDisclose(entry, "room"));

            var item = groups.list(entry, "holder").path("groups").get(0);
            String groupRef = item.path("groupRef").asText();
            long initialRevision = item.path("revision").asLong();
            assertThrows(ChannelContractException.class, () ->
                groups.confirmDisclosure(entry, groupRef, "holder", "folder", initialRevision, 1));

            var validUntil = clock.instant().plusSeconds(60);
            groups.observeAudience(entry, new WeLinkGroupAudience("room", 1, Set.of("owner-account", "colleague"), validUntil));
            groups.confirmDisclosure(entry, groupRef, "holder", "folder", initialRevision, 1);
            assertTrue(groups.canDisclose(entry, "room"));
            assertFalse(groups.canDisclose(anotherEpoch, "room"));
            assertFalse(groups.canDisclose(new EntryConfig("other-tenant", "deployment", "entry-w", "WeLink", "bridgeruntime",
                1, 1, 1, true, entry.settings(), Map.of(), null, "default"), "room"));
            assertDoesNotThrow(() -> groups.requireActor(entry, "room", "owner-account", "holder", WelinkGroupAccess.Action.SUBMIT));
            assertThrows(ChannelContractException.class, () ->
                groups.requireActor(entry, "room", "colleague", "member", WelinkGroupAccess.Action.SUBMIT));

            String invitation = groups.invite(entry, groupRef, "holder", "colleague", "colleague-w3", "member", true, false)
                .path("invitation").asText();
            groups.startBrowserLogin(invitation, "first-state", "first-browser");
            assertThrows(ChannelContractException.class, () -> afterExpiry.consumeBrowserLogin("first-state", "first-browser"));
            assertThrows(ChannelContractException.class, () -> groups.consumeBrowserLogin("first-state", "wrong-browser"));
            groups.startBrowserLogin(invitation, "new-state", "first-browser");
            String digest = groups.consumeBrowserLogin("new-state", "first-browser");
            assertThrows(ChannelContractException.class, () -> groups.consumeBrowserLogin("new-state", "first-browser"));
            assertThrows(ChannelContractException.class, () -> groups.redeem(invitation, "wrong-w3"));
            String memberCode = groups.redeemDigest(digest, "colleague-w3").path("confirmationCode").asText();
            assertThrows(ChannelContractException.class, () -> groups.redeem(invitation, "colleague-w3"));
            assertThrows(ChannelContractException.class, () -> groups.confirmMember(entry, "room", "new-viewer", memberCode));
            assertThrows(ChannelContractException.class, () -> groups.confirmMember(entry, "other-room", "colleague", memberCode));
            groups.confirmMember(entry, "room", "colleague", memberCode);
            assertThrows(ChannelContractException.class, () -> groups.confirmMember(entry, "room", "colleague", memberCode));
            assertEquals("member", directory.identity(entry.entryRef(), 1, "USER", "colleague").callerRef());
            assertDoesNotThrow(() -> groups.requireActor(entry, "room", "colleague", "member", WelinkGroupAccess.Action.ANSWER));
            assertThrows(ChannelContractException.class, () ->
                groups.requireActor(entry, "room", "colleague", "member", WelinkGroupAccess.Action.APPROVE));
            groups.revokeMember(entry, groupRef, "holder", "colleague");
            assertThrows(ChannelContractException.class, () ->
                groups.requireActor(entry, "room", "colleague", "member", WelinkGroupAccess.Action.ANSWER));
            assertDoesNotThrow(() -> groups.requireActor(entry, "room", "owner-account", "holder", WelinkGroupAccess.Action.APPROVE));

            groups.observeAudience(entry, new WeLinkGroupAudience("room", 1, Set.of("owner-account", "new-viewer"), validUntil));
            assertFalse(groups.canDisclose(entry, "room"));
            groups.observeAudience(entry, new WeLinkGroupAudience("room", 1, Set.of("owner-account", "colleague"), validUntil.plusSeconds(10)));
            assertFalse(groups.canDisclose(entry, "room"));
            groups.observeAudience(entry, new WeLinkGroupAudience("room", 2, Set.of("owner-account", "new-viewer"), validUntil));
            assertFalse(groups.canDisclose(entry, "room"));
            groups.confirmDisclosure(entry, groupRef, "holder", "folder", initialRevision + 1, 2);
            assertTrue(groups.canDisclose(entry, "room"));
            assertThrows(ChannelContractException.class, () ->
                groups.requireActor(entry, "room", "colleague", "member", WelinkGroupAccess.Action.ANSWER));

            var laterClock = Clock.fixed(validUntil.plusSeconds(1), java.time.ZoneOffset.UTC);
            L2Schema.apply(db);
            assertFalse(new WelinkGroupAccess(db, laterClock, directory).canDisclose(entry, "room"));
            groups.revokeDisclosure(entry, groupRef, "holder", initialRevision + 2);
            assertFalse(groups.canDisclose(entry, "room"));
        }
    }

    @Test void advertisedListCommandResolvesToSessionList() {
        var op=new ChannelOperation.InputSubmit(null,ChannelOperation.Interpretation.COMMAND_AWARE,
            List.of(new ContentPart.Text("p1","/list")),null);
        var req=new IngressRequest("1","menu",new IngressRequest.Identity("entry","caller"),new IngressRequest.Routing("scope","dest"),op);
        assertInstanceOf(ChannelOperation.SessionList.class,new CommandInterpreter(null,null,null).interpret("t","w","scope",req).operation());
        // WeLink slash menu / @mention may append Unicode four-per-em space (U+2005).
        var wsOp=new ChannelOperation.InputSubmit(null,ChannelOperation.Interpretation.COMMAND_AWARE,
            List.of(new ContentPart.Text("p1","/workspaces\u2005")),null);
        var wsReq=new IngressRequest("1","menu-ws",new IngressRequest.Identity("entry","caller"),new IngressRequest.Routing("scope","dest"),wsOp);
        assertInstanceOf(ChannelOperation.WorkspaceList.class,new CommandInterpreter(null,null,null).interpret("t","w","scope",wsReq).operation());
    }

    @Test void unavailableWelinkExplainsMissingRuntimeWithoutRegisteringAnEntry() {
        var t=new TestModule();
        try (var db=t.db; var module=t.module) {
            var managed=new ManagedEntryService(db,t.clock,new GrantService(db,t.clock,null).entryPermissions(),null);
            var item=findByKind(managed.listEntries("svc","user"),"welink");
            assertFalse(item.path("available").asBoolean());
            assertTrue(item.path("unavailableReason").asText().contains("sidecar"));
            var error=assertThrows(ChannelContractException.class,()->managed.connect("svc","user","welink",(e,p,k,d)->fail()));
            assertEquals(ChannelErrorCode.UNAVAILABLE,error.code());
        }
    }

    @Test void welinkAdmissionRequiresAnExplicitBindingForTheSender(@TempDir Path dir) {
        try(var db=Db.file(dir.resolve("admission.db"))) {
            L2Schema.apply(db);
            var clock=Clock.systemUTC();
            var entries=new EntryRepository(db,clock);
            var directory=new DirectoryRepository(db,clock);
            var admission=new AdmissionService(clock,TestModule.settings(),entries,directory,null,null);
            var entry=new EntryConfig(TestModule.TENANT,TestModule.WORKSPACE,
                "entry-w", "WeLink","bridgeruntime",1,1,1,true,Json.obj(),Map.of(),null,"default");
            entries.save(entry,"assistant");
            var input=new VerifiedIngress("message","assistant",
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER,"sender"),
                null,null,null,null);
            var denied=assertThrows(ChannelContractException.class,()->admission.resolve(entry,input));
            assertEquals(ChannelErrorCode.IDENTITY_UNBOUND,denied.code());
            directory.bindIdentity(entry.entryRef(),1,"USER","sender","bound-caller");
            assertEquals("bound-caller",admission.resolve(entry,input).identity().callerRef());
        }
    }

    @Test
    void zeroConfigWelinkIsolatesUsersAndSupportsSelectionAndDisconnect(@TempDir Path tempDir) {
        try (Db db = Db.file(tempDir.resolve("welink-managed.db"))) {
            L2Schema.apply(db);
            Clock clock = Clock.systemUTC();
            GrantService grants = new GrantService(db, clock, null);

            Map<String, AuthSession> sessions = new ConcurrentHashMap<>();
            Set<String> connectedEntries = ConcurrentHashMap.newKeySet();

            ManagedEntryService.WelinkAuth fakeAuth = new ManagedEntryService.WelinkAuth() {
                @Override public boolean available() { return true; }

                @Override
                public AuthSession begin(String entryRef) {
                    String authRef = "auth-" + entryRef;
                    AuthSession pending = new AuthSession(authRef, AuthSession.Status.PENDING,
                        clock.instant().plusSeconds(120), null,
                        new AuthSession.Presentation.Qr("https://welink/qr/" + entryRef), null);
                    sessions.put(authRef, pending);
                    return pending;
                }

                @Override
                public AuthSession status(String entryRef, String authRef) {
                    return sessions.get(authRef);
                }

                @Override
                public void cancel(String entryRef, String authRef) {
                    sessions.remove(authRef);
                }

                @Override
                public void disconnect(String entryRef) {
                    connectedEntries.remove(entryRef);
                }

                @Override
                public boolean isEntryConnected(String entryRef) {
                    return connectedEntries.contains(entryRef);
                }
            };

            ManagedEntryService managed = new ManagedEntryService(db, clock, grants.entryPermissions(), fakeAuth);

            // 1. Both users see welink as available=true without any admin pre-configuration
            JsonNode aliceList = managed.listEntries("svc-1", "user-alice");
            JsonNode welinkItem = findByKind(aliceList, "welink");
            assertNotNull(welinkItem);
            assertTrue(welinkItem.path("available").asBoolean());
            assertEquals("disconnected", welinkItem.path("state").asText());

            // 2. Both users connect independently -> isolated entryRef & permissionRef
            List<String> registeredEntries = new ArrayList<>();
            ManagedEntryService.EntryRegistrar registrar = (entryRef, permRef, kind, digest) -> {
                assertEquals("welink", kind);
                registeredEntries.add(entryRef);
            };

            var aliceConnect = managed.connect("svc-1", "user-alice", "welink", registrar);
            var bobConnect = managed.connect("svc-2", "user-bob", "welink", registrar);

            assertEquals("pending", aliceConnect.path("state").asText());
            assertEquals("qr", aliceConnect.path("presentation").path("type").asText());
            assertNotEquals(aliceConnect.path("entryRef").asText(), bobConnect.path("entryRef").asText());
            assertNotEquals(aliceConnect.path("permissionRef").asText(), bobConnect.path("permissionRef").asText());
            assertEquals(2, registeredEntries.size());

            // 3. Alice scans & confirms QR code -> state transitions to connected
            String aliceEntry = aliceConnect.path("entryRef").asText();
            String aliceAuth = aliceConnect.path("authRef").asText();
            connectedEntries.add(aliceEntry);
            sessions.put(aliceAuth, new AuthSession(aliceAuth, AuthSession.Status.COMPLETED,
                null, "welink:" + aliceEntry, null, null));

            var aliceStatus = managed.welinkAuth("svc-1", "user-alice");
            assertEquals("connected", aliceStatus.path("state").asText());
            assertEquals("connected", findByKind(managed.listEntries("svc-1", "user-alice"), "welink").path("state").asText());
            // Bob is still pending (complete user isolation)
            assertEquals("pending", findByKind(managed.listEntries("svc-2", "user-bob"), "welink").path("state").asText());

            // 4. Session/workspace selection works identically to Web Chat/Console
            var sel = managed.selection("svc-1", "user-alice", "welink");
            long rev = sel.path("revision").asLong();
            var saved = managed.saveSelection("svc-1", "user-alice", "welink", "req-wl-1", rev,
                List.of("target-a"), List.of("ws-1"), Map.of("target-a", 1L));
            assertEquals(rev + 1, saved.path("revision").asLong());
            assertEquals(aliceEntry, managed.connectedEntry("svc-1", "user-alice", "welink").entryRef());

            // 5. Disconnect revokes session and marks disconnected
            var disc = managed.disconnect("svc-1", "user-alice", "welink");
            assertEquals("disconnected", disc.path("state").asText());
            assertEquals("disconnected", findByKind(managed.listEntries("svc-1", "user-alice"), "welink").path("state").asText());
        }
    }

    private static JsonNode findByKind(JsonNode arr, String kind) {
        for (JsonNode n : arr) {
            if (kind.equals(n.path("kind").asText())) return n;
        }
        return null;
    }

    @Test void ownerConfirmedOpenGroupAllowsAnyWeLinkMemberWithoutRosterAndDirectMemberManagementWorks(@TempDir Path dir) {
        try (var db = Db.file(dir.resolve("welink-open-group.db"))) {
            L2Schema.apply(db);
            var clock = Clock.systemUTC();
            var entries = new EntryRepository(db, clock);
            var directory = new DirectoryRepository(db, clock);
            var groups = new WelinkGroupAccess(db, clock, directory);
            var admission = new AdmissionService(clock, TestModule.settings(), entries, directory, null, null);
            admission.bindWelinkGroups(groups);
            var entry = new EntryConfig(TestModule.TENANT, TestModule.WORKSPACE, "entry-open", "WeLink", "bridgeruntime",
                1, 1, 1, true, Json.obj().put("groupChatEnabled", true), Map.of(), null, "default");
            entries.save(entry, "assistant");
            directory.bindIdentity(entry.entryRef(), 1, "USER", "alice", "user-alice");

            // 1. Direct group registration (without /group-bind code) + owner-confirmed OPEN disclosure (audienceRevision=0)
            var listed = groups.registerGroup(entry, "user-alice", "alice", "im-room-1", "研发协作群");
            var item = listed.path("groups").get(0);
            String groupRef = item.path("groupRef").asText();
            assertEquals("im-room-1", item.path("groupId").asText());
            assertEquals("研发协作群", item.path("displayName").asText());
            assertFalse(item.path("disclosureActive").asBoolean());

            groups.confirmDisclosure(entry, groupRef, "user-alice", "sws-local-1", 1, 0L, "OPEN", "核心研发群");
            assertTrue(groups.canDisclose(entry, "im-room-1"));
            assertTrue(groups.isOpenGroup(entry, "im-room-1"));
            var active = groups.list(entry, "user-alice").path("groups").get(0);
            assertTrue(active.path("ownerConfirmed").asBoolean());
            assertTrue(active.path("disclosureActive").asBoolean());
            assertEquals("OPEN", active.path("memberPolicy").asText());
            assertEquals("核心研发群", active.path("displayName").asText());

            // 2. Unseen group member auto-binds on OPEN group scope, while DM still strictly rejects unbound senders
            var dmInput = new VerifiedIngress("dm-1", "assistant",
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, "dave"),
                new VerifiedIngress.ExternalScope("welink-direct", "ses-1"),
                new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.PERSONAL, "direct:ses-1", Json.obj()),
                null, null);
            assertEquals(ChannelErrorCode.IDENTITY_UNBOUND,
                assertThrows(ChannelContractException.class, () -> admission.resolve(entry, dmInput)).code());

            var grpInput = new VerifiedIngress("grp-1", "assistant",
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, "dave"),
                new VerifiedIngress.ExternalScope("welink-group", "im-room-1"),
                new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.SHARED, "group:im-room-1",
                    Json.obj().put("imGroupId", "im-room-1")),
                null, null);
            var resolved = admission.resolve(entry, grpInput);
            assertEquals("user-dave", resolved.identity().callerRef());

            // 3. OPEN group allows SUBMIT & ANSWER for any group member, while APPROVE stays owner/authorized-only
            assertDoesNotThrow(() -> groups.requireActor(entry, "im-room-1", "dave", "user-dave", WelinkGroupAccess.Action.SUBMIT));
            assertDoesNotThrow(() -> groups.requireActor(entry, "im-room-1", "dave", "user-dave", WelinkGroupAccess.Action.ANSWER));
            assertThrows(ChannelContractException.class, () ->
                groups.requireActor(entry, "im-room-1", "dave", "user-dave", WelinkGroupAccess.Action.APPROVE));
            assertDoesNotThrow(() -> groups.requireActor(entry, "im-room-1", "alice", "user-alice", WelinkGroupAccess.Action.APPROVE));

            // 4. Direct member add grants approval/whitelist permission without OAuth redirect
            groups.addMember(entry, groupRef, "user-alice", "dave", "dave", "user-dave", true, true);
            assertDoesNotThrow(() -> groups.requireActor(entry, "im-room-1", "dave", "user-dave", WelinkGroupAccess.Action.APPROVE));

            // 5. Switching to OWNER_ONLY blocks non-owner members immediately
            groups.confirmDisclosure(entry, groupRef, "user-alice", "sws-local-1", 2, 0L, "OWNER_ONLY", null);
            assertThrows(ChannelContractException.class, () ->
                groups.requireActor(entry, "im-room-1", "dave", "user-dave", WelinkGroupAccess.Action.SUBMIT));
            assertDoesNotThrow(() -> groups.requireActor(entry, "im-room-1", "alice", "user-alice", WelinkGroupAccess.Action.SUBMIT));

            // 6. Active push target resolves groupId and removeGroup cleans up
            assertEquals("im-room-1", groups.activeGroupIdForPush(entry, groupRef, "user-alice"));
            groups.removeGroup(entry, groupRef, "user-alice", 3);
            assertEquals(0, groups.list(entry, "user-alice").path("groups").size());
        }
    }
}
