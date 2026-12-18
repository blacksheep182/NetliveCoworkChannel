package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.json.PacketJson;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DeliveryRepository;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import com.netlivecowork.channel.l2.store.EventRepository;
import com.netlivecowork.channel.l2.store.L2Schema;
import com.netlivecowork.channel.l2.store.RequestRepository;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CloudCompletionAndManagedEntryTest {

    @Test
    void managedEntryIsUserScopedAcrossDevicesAndPreservesLegacyServiceRecord(@TempDir Path tmp) {
        try (Db db = Db.file(tmp.resolve("managed-user-scope.db"))) {
            L2Schema.apply(db);
            Instant now = Instant.parse("2026-12-10T08:00:00Z");
            var clock = new TestModule.MutableClock(now);
            var permissions = new EntryPermissionService(db, null);
            var service = new ManagedEntryService(db, clock, permissions);

            // Device A creates & connects Web Chat entry (stores k1 = svc-desktop-a)
            AtomicReference<String> registeredService = new AtomicReference<>();
            var connA = service.connectScoped("svc-desktop-a", "user-alice", "chat",
                (storedSvc, entryRef, permRef, kind, digest) -> registeredService.set(storedSvc));
            assertEquals("svc-desktop-a", registeredService.get());
            String entryRefA = connA.path("entryRef").asText();
            String permRefA = connA.path("permissionRef").asText();

            // Device B accesses, saves, and connects the SAME user's entry without duplicating it
            var selB = service.selection("svc-desktop-b", "user-alice", "chat");
            assertEquals(permRefA, selB.path("permissionRef").asText());
            var saved = service.saveSelection("svc-desktop-b", "user-alice", "chat", "req-b-1", 0,
                List.of("tgt-local-1", "tgt-cloud-1"), List.of("ws-cloud-ref"), Map.of("tgt-cloud-1", 1L));
            assertEquals(1L, saved.path("revision").asLong());

            var connB = service.connectScoped("svc-desktop-b", "user-alice", "chat",
                (storedSvc, entryRef, permRef, kind, digest) -> registeredService.set(storedSvc));
            assertEquals("svc-desktop-a", registeredService.get());
            assertEquals(entryRefA, connB.path("entryRef").asText());
            assertEquals(permRefA, connB.path("permissionRef").asText());

            // Redeeming ticket issued under device B works cleanly
            var redeemed = service.redeemBrowser("svc-desktop-b", "chat", connB.path("ticket").asText());
            assertEquals(entryRefA, redeemed.path("entryRef").asText());
            assertEquals("connected", service.listEntries("svc-desktop-b", "user-alice").get(0).path("state").asText());
        }
    }

    @Test
    void completionSubscriptionRoutesCloudTargetViaNullServiceRefAndWakesOnHint(@TempDir Path tmp) throws Exception {
        try (Db db = Db.file(tmp.resolve("cloud-completion.db"))) {
            L2Schema.apply(db);
            Instant now = Instant.parse("2026-12-10T08:00:00Z");
            var clock = new TestModule.MutableClock(now);
            AtomicReference<Object> seenServiceArg = new AtomicReference<>("UNSET");
            AtomicReference<CompletionEventPage> nextPage = new AtomicReference<>(
                new CompletionEventPage("d:1", List.of(), false));

            var backend = (BackendAccessPort) Proxy.newProxyInstance(BackendAccessPort.class.getClassLoader(),
                new Class<?>[]{BackendAccessPort.class}, (proxy, method, args) -> {
                    if (!"readCompletionEvents".equals(method.getName())) throw new AssertionError(method.getName());
                    seenServiceArg.set(args[1]); // Must be null so L3 routes by target.serviceRef()
                    if (args[4] == null) {
                        return CompletableFuture.completedFuture(new CompletionEventPage("d:1", List.of(), false));
                    }
                    return CompletableFuture.completedFuture(nextPage.get());
                });

            var directory = new DirectoryRepository(db, clock);
            var grants = new GrantService(db, clock, backend);
            var authority = new HostSubscriptionDeliveries(db, directory, backend, grants);
            grants.bindHostSubscriptions(authority);
            var deliveries = new DeliveryRepository(db, clock);
            var intake = new EventIntakeService(db, clock, L2Settings.standalone("tenant", "scope"),
                directory, new RequestRepository(db, clock), new EventRepository(db, clock), deliveries, backend);
            intake.bindHostSubscriptions(authority);

            String perm = "ep-22222222222222222222222222222222";
            String entryRef = "web-cloud-entry";
            String cloudTarget = "tgt-cloud-1";
            db.update("""
                INSERT INTO l2_entries(tenant_ref,workspace_ref,entry_ref,name,adapter_type,config_version,
                    revision,account_binding_epoch,enabled,settings,credentials,connection_policy,channel_policy_ref,created_at,updated_at)
                VALUES('tenant','scope',?,'Web Chat','web',1,1,1,1,'{}','{}','{}',?,?,?)
                """, entryRef, "host/svc-desktop-a/" + perm, now.toString(), now.toString());
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,meta) VALUES('MANAGED_ENTRY','svc-desktop-a','user-alice','chat',?)
                """, perm);
            db.update("""
                INSERT INTO l2_targets(target_ref,tenant_ref,workspace_ref,label,capabilities,availability,binding_revision,
                    updated_at,resource_epoch,authority_generation,evidence_valid_until,evidence_revision,owner_principal_ref)
                VALUES(?,'tenant','scope','Cloud Session','[]','ONLINE',1,?,1,1,?,1,'user-alice')
                """, cloudTarget, now.toString(), now.plusSeconds(3600).toString());
            var dest = new DirectoryRepository.DestinationRow("dest-1", "tenant", "scope", entryRef,
                1, "user-alice", "USER", "host-web", "PERSONAL", 1, Json.obj());
            directory.upsertDestination(dest);
            new PersonalSessionPolicy(db).seed("tenant", "scope", "user-alice", List.of(cloudTarget));
            grants.entryPermissions().saveLocalPermission(perm, "svc-desktop-a", "user-alice", List.of(cloudTarget), List.of(), Map.of(cloudTarget, 0L));

            try (var subs = new CompletionSubscriptions(db, clock, backend, authority, deliveries, intake)) {
                TrustedCall call = new TrustedCall("tenant", "scope", entryRef, "user-alice", "auth-1", 1, now.plusSeconds(3600));
                var created = subs.create(call, "svc-desktop-a", "chat", cloudTarget, 1L, "req-sub-1",
                    () -> new CompletionSubscriptions.AuthorizedDestination(dest,
                        grants.currentHostEntry(entryRef, cloudTarget, null, null)));
                assertEquals("active", created.path("state").asText());
                assertNull(seenServiceArg.get(), "CompletionSubscriptions must pass null serviceRef for L3 target routing");

                // Listing from another desktop device still finds the user's cloud subscription
                assertEquals(1, subs.list("svc-desktop-b", "user-alice", null).path("items").size());

                // Wakeup hint triggers immediate cloud completion event pull & delivery
                var completedEvent = new VerifiedBackendEvent("ev-done", new EventSource("res-cloud", "src-done"), null,
                    cloudTarget, null, EventType.TASK_COMPLETED, now, null,
                    new AgentEventPayload.TaskCompleted("task-cloud", 2, List.of(), List.of()));
                nextPage.set(new CompletionEventPage("d:2", List.of(completedEvent), false));
                subs.notifySessionCompleted(cloudTarget);

                long deadline = System.currentTimeMillis() + 3000;
                while (db.query("SELECT 1 FROM l2_outbox", rs -> 1).isEmpty() && System.currentTimeMillis() < deadline) {
                    Thread.sleep(25);
                }
                assertEquals(1, db.query("SELECT 1 FROM l2_outbox", rs -> 1).size());
            }
        }
    }

    @Test
    void completionSubscriptionRoutesCloudWaitingReplyWithSourceContextAndWakesOnHint(@TempDir Path tmp) throws Exception {
        try (Db db = Db.file(tmp.resolve("cloud-waiting.db"))) {
            L2Schema.apply(db);
            Instant now = Instant.parse("2026-12-18T08:00:00Z");
            var clock = new TestModule.MutableClock(now);
            AtomicReference<Object> seenServiceArg = new AtomicReference<>("UNSET");
            AtomicReference<CompletionEventPage> nextPage = new AtomicReference<>(
                new CompletionEventPage("d:1", List.of(), false));

            var backend = (BackendAccessPort) Proxy.newProxyInstance(BackendAccessPort.class.getClassLoader(),
                new Class<?>[]{BackendAccessPort.class}, (proxy, method, args) -> {
                    if (!"readCompletionEvents".equals(method.getName())) throw new AssertionError(method.getName());
                    seenServiceArg.set(args[1]); // Must be null so L3 routes by target.serviceRef()
                    if (args[4] == null) {
                        return CompletableFuture.completedFuture(new CompletionEventPage("d:1", List.of(), false));
                    }
                    return CompletableFuture.completedFuture(nextPage.get());
                });

            var directory = new DirectoryRepository(db, clock);
            var grants = new GrantService(db, clock, backend);
            var authority = new HostSubscriptionDeliveries(db, directory, backend, grants);
            grants.bindHostSubscriptions(authority);
            var deliveries = new DeliveryRepository(db, clock);
            var intake = new EventIntakeService(db, clock, L2Settings.standalone("tenant", "scope"),
                directory, new RequestRepository(db, clock), new EventRepository(db, clock), deliveries, backend);
            intake.bindHostSubscriptions(authority);

            String perm = "ep-33333333333333333333333333333333";
            String entryRef = "web-cloud-wait-entry";
            String cloudTarget = "tgt-cloud-wait-1";
            db.update("""
                INSERT INTO l2_entries(tenant_ref,workspace_ref,entry_ref,name,adapter_type,config_version,
                    revision,account_binding_epoch,enabled,settings,credentials,connection_policy,channel_policy_ref,created_at,updated_at)
                VALUES('tenant','scope',?,'Web Chat','web',1,1,1,1,'{}','{}','{}',?,?,?)
                """, entryRef, "host/svc-desktop-a/" + perm, now.toString(), now.toString());
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,meta) VALUES('MANAGED_ENTRY','svc-desktop-a','user-alice','chat',?)
                """, perm);
            db.update("""
                INSERT INTO l2_targets(target_ref,tenant_ref,workspace_ref,label,capabilities,availability,binding_revision,
                    updated_at,resource_epoch,authority_generation,evidence_valid_until,evidence_revision,owner_principal_ref)
                VALUES(?,'tenant','scope','云端排障会话','[]','ONLINE',1,?,1,1,?,1,'user-alice')
                """, cloudTarget, now.toString(), now.plusSeconds(3600).toString());
            var cloudSummary = new SessionSummary(cloudTarget, "云端排障会话", null, true, null,
                new SessionWorkspace("sws-cloud-ops", "我的云空间 · 运维助手", true, "cloud"));
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                VALUES('NAV_CAT',?,'','',0,'sws-cloud-ops',?,NULL)
                """, cloudTarget, Json.write(PacketJson.enc(cloudSummary)));
            var dest = new DirectoryRepository.DestinationRow("dest-wait-1", "tenant", "scope", entryRef,
                1, "user-alice", "USER", "host-web", "PERSONAL", 1, Json.obj());
            directory.upsertDestination(dest);
            new PersonalSessionPolicy(db).seed("tenant", "scope", "user-alice", List.of(cloudTarget));
            grants.entryPermissions().saveLocalPermission(perm, "svc-desktop-a", "user-alice", List.of(cloudTarget), List.of(), Map.of(cloudTarget, 0L));

            try (var subs = new CompletionSubscriptions(db, clock, backend, authority, deliveries, intake)) {
                TrustedCall call = new TrustedCall("tenant", "scope", entryRef, "user-alice", "auth-1", 1, now.plusSeconds(3600));
                var created = subs.create(call, "svc-desktop-a", "chat", cloudTarget, 1L, "req-sub-wait-1",
                    () -> new CompletionSubscriptions.AuthorizedDestination(dest,
                        grants.currentHostEntry(entryRef, cloudTarget, null, null)));
                assertEquals("active", created.path("state").asText());
                assertNull(seenServiceArg.get());

                var waitingEvent = new VerifiedBackendEvent("ev-cloud-wait",
                    new EventSource("res-cloud", "cowork-task-wait-cloud"), null, cloudTarget, null,
                    EventType.TASK_WAITING, now, null,
                    new AgentEventPayload.TaskWaiting("task-cloud-wait", 2L, "interaction_required",
                        new EventPayload.TaskCompletion("排查云端日志", "请确认要排查哪个环境？", "main")));
                nextPage.set(new CompletionEventPage("d:2", List.of(waitingEvent), false));
                subs.notifySessionCompleted(cloudTarget);

                long deadline = System.currentTimeMillis() + 3000;
                while (db.query("SELECT 1 FROM l2_outbox", rs -> 1).isEmpty() && System.currentTimeMillis() < deadline) {
                    Thread.sleep(25);
                }
                var outbox = db.query("SELECT delivery_json FROM l2_outbox ORDER BY created_at DESC", r -> r.getString(1));
                assertEquals(1, outbox.size());
                var delivery = PacketJson.decDelivery(outbox.getFirst());
                assertEquals(EventType.TASK_WAITING, delivery.packet().type());
                assertNotNull(delivery.presentation().notification());
                assertEquals("task_waiting", delivery.presentation().notification().kind());
                assertNotNull(delivery.completionReceipt());
                assertEquals("waiting", delivery.completionReceipt().status());
                assertEquals("cloud", delivery.completionReceipt().location());
                assertEquals("我的云空间 · 运维助手", delivery.completionReceipt().workspaceLabel());
                assertEquals("云端排障会话", delivery.completionReceipt().sessionLabel());
                assertEquals("排查云端日志", delivery.completionReceipt().query());
                assertEquals("请确认要排查哪个环境？", delivery.completionReceipt().result());
            }
        }
    }
}
