package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.L2Schema;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ChannelLocalEntryAndSubscriptionAuthTest {

    private static BackendAccessPort forbiddingHostCallbacks() {
        return (BackendAccessPort) Proxy.newProxyInstance(
            BackendAccessPort.class.getClassLoader(),
            new Class<?>[]{BackendAccessPort.class},
            (proxy, method, args) -> {
                throw new AssertionError("Unexpected Host callback: " + method.getName());
            }
        );
    }

    @Test
    void creationIsGrantedPerEntryAndSuspendedLegacyGrantsStayOff(@TempDir Path tempDir) {
        try (Db db = Db.file(tempDir.resolve("entry-creation.db"))) {
            L2Schema.apply(db);
            Clock clock = Clock.systemUTC();
            var grants = new GrantService(db, clock, forbiddingHostCallbacks());
            var managed = new ManagedEntryService(db, clock, grants.entryPermissions());
            var personal = new PersonalSessionPolicy(db);
            String now = clock.instant().toString();
            ManagedEntryService.EntryRegistrar register = (entry, permission, kind, digest) -> {
                db.update("""
                    INSERT INTO l2_entries(tenant_ref, workspace_ref, entry_ref, name, adapter_type, config_version,
                      revision, account_binding_epoch, enabled, settings, credentials, connection_policy,
                      channel_policy_ref, created_at, updated_at)
                    VALUES('tenant', 'scope', ?, ?, 'web', 1, 1, 1, 1, '{}', '{}', '{}', ?, ?, ?)
                    """, entry, kind, "host/svc/" + permission, now, now);
                db.update("""
                    INSERT INTO l2_identity_bindings(entry_ref, account_binding_epoch, external_subject_kind,
                      external_subject_key, caller_ref, binding_revision, created_at)
                    VALUES(?, 1, 'USER', 'host-web', 'owner', 1, ?)
                    """, entry, now);
            };

            var chat = managed.connect("svc", "owner", "chat", register);
            String entry = chat.path("entryRef").asText();
            String console = managed.connect("svc", "owner", "console", register).path("entryRef").asText();
            var workspace = List.of("project");
            // An existing configuration from before workspace selection moved to the entry.
            personal.saveCreationRefs("tenant", "scope", "owner", workspace);
            long generation = personal.creationGeneration("tenant", "scope", "owner", "project");
            grants.entryPermissions().saveLocalPermission(chat.path("permissionRef").asText(), "svc", "owner",
                List.of(), workspace, Map.of("workspace:project", generation));
            db.update("UPDATE l2_kv_store SET num_val=0 WHERE kind='MANAGED_ENTRY' AND k3='chat'");
            assertTrue(grants.canCreateInWorkspace(entry, "project"));
            personal.saveCreationRefs("tenant", "scope", "owner", List.of());
            personal.saveCreationRefs("tenant", "scope", "owner", workspace);
            assertFalse(grants.canCreateInWorkspace(entry, "project"));
            personal.saveCreationRefs("tenant", "scope", "owner", List.of());
            var before = managed.selection("svc", "owner", "chat");
            assertFalse(before.path("entryScopedCreation").asBoolean());

            var saved = managed.saveSelection("svc", "owner", "chat", "allow-chat", before.path("revision").asLong(),
                List.of(), workspace, Map.of());
            assertTrue(grants.canCreateInWorkspace(entry, "project"));
            assertFalse(grants.canCreateInWorkspace(entry, "other-project"));
            assertFalse(grants.canCreateInWorkspace(console, "project"));
            managed.saveSelection("svc", "owner", "chat", "revoke-chat", saved.path("revision").asLong(),
                List.of(), List.of(), Map.of());
            assertFalse(grants.canCreateInWorkspace(entry, "project"));
        }
    }

    @Test
    void localEntryPermissionsAndSubscriptionsAuthorizeWithoutHostCallbacks(@TempDir Path tempDir) {
        try (Db db = Db.file(tempDir.resolve("l2-local-auth.db"))) {
            L2Schema.apply(db);
            Clock clock = Clock.systemUTC();
            BackendAccessPort noHost = forbiddingHostCallbacks();
            EntryPermissionService entryPerms = new EntryPermissionService(db, noHost);
            DirectoryRepository directory = new DirectoryRepository(db, clock);
            PersonalSessionPolicy personalPolicy = new PersonalSessionPolicy(db);
            GrantService grants = new GrantService(db, clock, noHost);
            HostSubscriptionDeliveries subs = new HostSubscriptionDeliveries(db, directory, noHost, grants);
            grants.bindHostSubscriptions(subs);

            String now = Instant.now().toString();
            String permRef = "ep-11111111111111111111111111111111";
            String entryRef = "entry-chat-1";
            db.update("""
                INSERT INTO l2_entries(tenant_ref, workspace_ref, entry_ref, name, adapter_type, config_version,
                  revision, account_binding_epoch, enabled, settings, credentials, connection_policy,
                  channel_policy_ref, created_at, updated_at)
                VALUES('ten-1', 'ws-1', ?, 'Chat', 'web', 1, 1, 1, 1, '{}', '{}', '{}', ?, ?, ?)
                """, entryRef, "host/svc-1/" + permRef, now, now);
            db.update("""
                INSERT INTO l2_targets(target_ref, tenant_ref, workspace_ref, label, capabilities, availability,
                  binding_revision, updated_at, resource_epoch, authority_generation, evidence_valid_until,
                  evidence_revision, owner_principal_ref)
                VALUES('tgt-1', 'ten-1', 'ws-1', 'Demo', '[]', 'ONLINE', 1, ?, 1, 1, ?, 1, 'u-1')
                """, now, Instant.now().plusSeconds(3600).toString());
            db.update("""
                INSERT INTO l2_destinations(destination_ref, tenant_ref, workspace_ref, entry_ref,
                  account_binding_epoch, caller_ref, audience, destination_revision, protocol_data,
                  created_at, updated_at)
                VALUES('dest-1', 'ten-1', 'ws-1', ?, 1, 'u-1', 'PERSONAL', 1, '{}', ?, ?)
                """, entryRef, now, now);

            // Configure personal session exposure & local entry permission in Channel DB
            personalPolicy.seed("ten-1", "ws-1", "u-1", List.of("tgt-1"));
            personalPolicy.saveCreationRefs("ten-1", "ws-1", "u-1", List.of("ws-ref-1"));
            entryPerms.saveLocalPermission(permRef, "svc-1", "u-1", List.of("tgt-1"), List.of("ws-ref-1"),
                Map.of("tgt-1", 0L, "workspace:ws-ref-1", 0L));

            // 1. Scoped check & created target work purely locally (zero Host callbacks)
            entryPerms.scoped(entryRef, true, () -> {
                var grant = entryPerms.check(entryRef, "tgt-1", null, 1L, 0L);
                assertEquals(permRef, grant.path("permissionRef").asText());
                return null;
            });
            entryPerms.created(entryRef, "tgt-new", "ws-ref-1", 1L);
            var newGrant = entryPerms.check(entryRef, "tgt-new", null, 1L, 0L);
            assertEquals(permRef, newGrant.path("permissionRef").asText());

            // 2. Local offline subscription authorizes delivery & read via GrantService with zero Host callbacks
            var basis = new HostSubscriptionDeliveries.Basis("svc-1", "channel-local",
                "sub-11111111111111111111111111111111", 1L, "ev-1", entryRef, "dest-1", 1L,
                "u-1", "tgt-1", permRef, 1L, 0L);
            subs.upsertLocalSubscription(basis);
            subs.remember("del-1", basis);

            assertTrue(grants.beginDelivery("del-1", "u-1", entryRef));
            assertTrue(grants.currentDelivery("del-1", "u-1"));
            assertEquals(1, subs.activeLocalSubscriptions("svc-1", "tgt-1").size());

            // 3. Removing target from local entry permission revokes subscription & denies delivery immediately
            entryPerms.saveLocalPermission(permRef, "svc-1", "u-1", List.of(), List.of("ws-ref-1"), Map.of());
            assertFalse(grants.beginDelivery("del-1", "u-1", entryRef));
            assertFalse(grants.currentDelivery("del-1", "u-1"));
            assertEquals(0, subs.activeLocalSubscriptions("svc-1", "tgt-1").size());

            // 4. Disconnecting local entry permission rejects subsequent checks
            entryPerms.disconnectLocalPermission(permRef);
            var denied = assertThrows(ChannelContractException.class,
                () -> entryPerms.check(entryRef, "tgt-new", null, null, null));
            assertEquals(ChannelErrorCode.PERMISSION_DENIED, denied.code());

            // 5. Channel-owned ManagedEntryService full lifecycle (list -> connect -> redeem -> verify -> save -> disconnect)
            ManagedEntryService managed = new ManagedEntryService(db, clock, entryPerms);
            var initialList = managed.listEntries("svc-1", "u-1");
            assertEquals(4, initialList.size());
            assertEquals("disconnected", initialList.get(0).path("state").asText());

            var connected = managed.connect("svc-1", "u-1", "chat", (eRef, pRef, kind, digest) -> {});
            String ticket = connected.path("ticket").asText();
            assertEquals(43, ticket.length());
            assertEquals("pending", managed.listEntries("svc-1", "u-1").get(0).path("state").asText());

            var redeemed = managed.redeemBrowser("svc-1", "chat", ticket);
            String browserToken = redeemed.path("browserToken").asText();
            assertEquals(43, browserToken.length());
            assertEquals("connected", managed.listEntries("svc-1", "u-1").get(0).path("state").asText());
            assertEquals(connected.path("entryRef").asText(),
                managed.verifyBrowser("svc-1", "chat", browserToken).path("entryRef").asText());

            // Ticket is single-use
            assertThrows(ChannelContractException.class, () -> managed.redeemBrowser("svc-1", "chat", ticket));

            var saved = managed.saveSelection("svc-1", "u-1", "chat", "req-entry-1", 0L,
                List.of("tgt-1"), List.of("ws-ref-1"), Map.of("tgt-1", 1L));
            assertEquals(1L, saved.path("revision").asLong());
            assertEquals(1L, managed.lookupSelection("svc-1", "u-1", "chat", "req-entry-1").path("revision").asLong());

            managed.disconnect("svc-1", "u-1", "chat");
            assertEquals("disconnected", managed.listEntries("svc-1", "u-1").get(0).path("state").asText());
            assertThrows(ChannelContractException.class, () -> managed.verifyBrowser("svc-1", "chat", browserToken));

            // 6. Direct web.html ticket redemption (without local proxy) connects entry and is single-use
            var connectedConsole = managed.connect("svc-1", "u-1", "console", (eRef, pRef, kind, digest) -> {});
            String consoleTicket = connectedConsole.path("ticket").asText();
            assertEquals("pending", managed.listEntries("svc-1", "u-1").get(1).path("state").asText());
            var direct = managed.redeemBrowserDirect("console", consoleTicket);
            assertEquals(connectedConsole.path("entryRef").asText(), direct.path("entryRef").asText());
            assertEquals("console", direct.path("kind").asText());
            assertFalse(direct.path("token").asText().isBlank());
            assertEquals("connected", managed.listEntries("svc-1", "u-1").get(1).path("state").asText());
            assertThrows(ChannelContractException.class, () -> managed.redeemBrowserDirect("console", consoleTicket));
        }
    }
}
