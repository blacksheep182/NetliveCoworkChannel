package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.adapter.AuthSession;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.L2Schema;
import java.nio.file.Path;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class OneStepEntrySyncTest {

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
