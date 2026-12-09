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

    @Test void groupNavigationAndUnboundMessagesDirectTheSenderToPrivateChat() {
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
                new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.SHARED,"group",Json.obj()),null,null));
            int index=0;
            var operations=new ArrayList<ChannelOperation>(List.of(new ChannelOperation.SessionList(null,null),new ChannelOperation.WorkspaceList()));
            for (var text:List.of("/list","/workspaces","/use 1","/status","hello"))
                operations.add(new ChannelOperation.InputSubmit(null,ChannelOperation.Interpretation.COMMAND_AWARE,
                    List.of(new ContentPart.Text("p1",text)),null));
            for (var op:operations) {
                var request=new IngressRequest("1","group-"+index++,resolved.identity(),resolved.routing(),op);
                var denied=assertInstanceOf(ChannelResponse.Rejected.class,admissions.submit(entry,resolved.admissionRef(),request));
                assertEquals(ChannelErrorCode.PERMISSION_DENIED,denied.error().errorCode());
                assertTrue(denied.error().message().contains("私聊"),denied.error().message());
            }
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
}
