package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.adapter.AuthSession;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.EntryRepository;
import com.netlivecowork.channel.l2.store.L2Schema;
import java.nio.file.Path;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class OneStepEntrySyncTest {

    @Test
    void welinkDisconnectPreservesCredentialsForReconnectWhileLogoutClearsThem(@TempDir Path dir) {
        try (Db db = Db.file(dir.resolve("welink-logout.db"))) {
            L2Schema.apply(db);
            Clock clock = Clock.systemUTC();
            EntryRepository entries = new EntryRepository(db, clock);
            GrantService grants = new GrantService(db, clock, null);
            Map<String, AuthSession> sessions = new ConcurrentHashMap<>();
            Set<String> connected = ConcurrentHashMap.newKeySet();

            ManagedEntryService.WelinkAuth fakeAuth = new ManagedEntryService.WelinkAuth() {
                @Override public boolean available() { return true; }
                @Override public AuthSession begin(String entryRef) {
                    String authRef = "auth-" + UUID.randomUUID();
                    // Simulate stored AK/SK credential persisted on first auth
                    entries.saveSecret("sec-" + entryRef, entryRef, "welink_credentials", "{\"ak\":\"a\",\"sk\":\"s\"}", 1L, "k1");
                    AuthSession done = new AuthSession(authRef, AuthSession.Status.COMPLETED, null, "welink:" + entryRef, null, null);
                    sessions.put(authRef, done);
                    connected.add(entryRef);
                    return done;
                }
                @Override public AuthSession status(String entryRef, String authRef) { return sessions.get(authRef); }
                @Override public void cancel(String entryRef, String authRef) { sessions.remove(authRef); }
                @Override public void disconnect(String entryRef) { connected.remove(entryRef); }
                @Override public boolean isEntryConnected(String entryRef) { return connected.contains(entryRef); }
                @Override public boolean hasCredentials(String entryRef) {
                    return entries.secretByPurpose(entryRef, "welink_credentials") != null;
                }
                @Override public void logout(String entryRef) {
                    connected.remove(entryRef);
                    entries.deleteSecretByPurpose(entryRef, "welink_credentials");
                }
            };

            ManagedEntryService managed = new ManagedEntryService(db, clock, grants.entryPermissions(), fakeAuth);
            var wlConnect = managed.connect("svc-1", "user-alice", "welink", (e, p, k, d) -> {});
            String wlEntryRef = wlConnect.path("entryRef").asText();
            assertEquals("connected", wlConnect.path("state").asText());
            assertNotNull(entries.secretByPurpose(wlEntryRef, "welink_credentials"));

            // 1. Plain disconnect (clearCredentials=false): paused but keeps credentials for one-click reconnect
            var disc = managed.disconnect("svc-1", "user-alice", "welink", false);
            assertEquals("disconnected", disc.path("state").asText());
            assertTrue(disc.path("hasCredentials").asBoolean());
            assertNotNull(entries.secretByPurpose(wlEntryRef, "welink_credentials"));

            JsonNode listAfterDisc = managed.listEntries("svc-1", "user-alice");
            JsonNode wlAfterDisc = null;
            for (JsonNode item : listAfterDisc) if ("welink".equals(item.path("kind").asText())) wlAfterDisc = item;
            assertNotNull(wlAfterDisc);
            assertEquals("disconnected", wlAfterDisc.path("state").asText());
            assertTrue(wlAfterDisc.path("hasCredentials").asBoolean());

            // 2. Logout from disconnected state (clearCredentials=true): wipes stored credentials
            var loggedOut = managed.disconnect("svc-1", "user-alice", "welink", true);
            assertEquals("disconnected", loggedOut.path("state").asText());
            assertFalse(loggedOut.path("hasCredentials").asBoolean());
            assertNull(entries.secretByPurpose(wlEntryRef, "welink_credentials"));

            JsonNode listAfterLogout = managed.listEntries("svc-1", "user-alice");
            JsonNode wlAfterLogout = null;
            for (JsonNode item : listAfterLogout) if ("welink".equals(item.path("kind").asText())) wlAfterLogout = item;
            assertNotNull(wlAfterLogout);
            assertEquals("disconnected", wlAfterLogout.path("state").asText());
            assertFalse(wlAfterLogout.path("hasCredentials").asBoolean());
        }
    }

    @Test
    void syncAllEntriesPropagatesSessionsAndWorkspacesToAllManagedEntriesAndExposesWelinkEntryRef(@TempDir Path dir) {
        try (Db db = Db.file(dir.resolve("one-step.db"))) {
            L2Schema.apply(db);
            Clock clock = Clock.systemUTC();
            GrantService grants = new GrantService(db, clock, null);
            Map<String, AuthSession> sessions = new ConcurrentHashMap<>();
            Set<String> connected = ConcurrentHashMap.newKeySet();

            ManagedEntryService.WelinkAuth fakeAuth = new ManagedEntryService.WelinkAuth() {
                @Override public boolean available() { return true; }
                @Override public AuthSession begin(String entryRef) {
                    String authRef = "auth-" + entryRef;
                    AuthSession done = new AuthSession(authRef, AuthSession.Status.COMPLETED, null, "welink:" + entryRef, null, null);
                    sessions.put(authRef, done);
                    connected.add(entryRef);
                    return done;
                }
                @Override public AuthSession status(String entryRef, String authRef) { return sessions.get(authRef); }
                @Override public void cancel(String entryRef, String authRef) { sessions.remove(authRef); }
                @Override public void disconnect(String entryRef) { connected.remove(entryRef); }
                @Override public boolean isEntryConnected(String entryRef) { return connected.contains(entryRef); }
            };

            ManagedEntryService managed = new ManagedEntryService(db, clock, grants.entryPermissions(), fakeAuth);
            var wlConnect = managed.connect("svc-1", "user-alice", "welink", (e, p, k, d) -> {});
            String wlEntryRef = wlConnect.path("entryRef").asText();

            // Connected WeLink entry must expose entryRef in listEntries so UI can open group chat management
            JsonNode list = managed.listEntries("svc-1", "user-alice");
            JsonNode wlItem = null;
            for (JsonNode item : list) {
                if ("welink".equals(item.path("kind").asText())) wlItem = item;
            }
            assertNotNull(wlItem);
            assertEquals("connected", wlItem.path("state").asText());
            assertEquals(wlEntryRef, wlItem.path("entryRef").asText());

            // One-step sync propagates selected sessions + derived workspaces to chat, console, and welink in one shot
            List<String> synced = managed.syncAllEntriesSelection(
                "svc-1", "user-alice", "req-one-step-1",
                List.of("target-a", "target-b"),
                List.of("sws-local-1", "sws-cloud-1"),
                Map.of("target-a", 1L, "target-b", 2L)
            );
            assertEquals(List.of("chat", "console", "welink"), synced);

            for (String kind : synced) {
                var sel = managed.selection("svc-1", "user-alice", kind);
                assertEquals(2, sel.path("sessionIds").size(), "sessions for " + kind);
                assertEquals(2, sel.path("workspaceRefs").size(), "workspaces for " + kind);
            }
        }
    }
}
