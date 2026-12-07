package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.AgentEventPayload;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.CompletionEventPage;
import com.netlivecowork.channel.contract.EventSource;
import com.netlivecowork.channel.contract.EventType;
import com.netlivecowork.channel.contract.TrustedCall;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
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
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CompletionSubscriptionsTest {
    @Test
    void persistsAndPollsOnceThenResumesFromAnExplicitNewHead(@TempDir Path tmp) throws InterruptedException {
        try (Db db = Db.file(tmp.resolve("completion.db"))) {
            L2Schema.apply(db);
            Instant now = Instant.parse("2026-12-01T01:00:00Z");
            var clock = new TestModule.MutableClock(now);
            var head = new AtomicReference<>(new CompletionEventPage("d:10", List.of(), false));
            var page = new AtomicReference<>(head.get());
            var backend = (BackendAccessPort) Proxy.newProxyInstance(BackendAccessPort.class.getClassLoader(),
                new Class<?>[]{BackendAccessPort.class}, (proxy, method, args) -> {
                    if (!"readCompletionEvents".equals(method.getName())) throw new AssertionError(method.getName());
                    return CompletableFuture.completedFuture(args[4] == null ? head.get() : page.get());
                });
            var directory = new DirectoryRepository(db, clock);
            var grants = new GrantService(db, clock, backend);
            var authority = new HostSubscriptionDeliveries(db, directory, backend, grants);
            grants.bindHostSubscriptions(authority);
            var deliveries = new DeliveryRepository(db, clock);
            var intake = new EventIntakeService(db, clock, L2Settings.standalone("tenant", "scope"),
                directory, new RequestRepository(db, clock), new EventRepository(db, clock), deliveries, backend);
            intake.bindHostSubscriptions(authority);
            String perm = "ep-11111111111111111111111111111111";
            db.update("""
                INSERT INTO l2_entries(tenant_ref,workspace_ref,entry_ref,name,adapter_type,config_version,
                    revision,account_binding_epoch,enabled,settings,credentials,connection_policy,channel_policy_ref,created_at,updated_at)
                VALUES('tenant','scope','web-chat','Chat','web',1,1,1,1,'{}','{}','{}',?,?,?)
                """, "host/svc/" + perm, now.toString(), now.toString());
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,meta) VALUES('MANAGED_ENTRY','svc','owner','chat',?)
                """, perm);
            db.update("""
                INSERT INTO l2_targets(target_ref,tenant_ref,workspace_ref,label,capabilities,availability,binding_revision,
                    updated_at,resource_epoch,authority_generation,evidence_valid_until,evidence_revision,owner_principal_ref)
                VALUES('target','tenant','scope','Test session','[]','ONLINE',1,?,1,1,?,1,'owner')
                """, now.toString(), now.plusSeconds(3600).toString());
            var destination = new DirectoryRepository.DestinationRow("personal-inbox", "tenant", "scope", "web-chat",
                1, "owner", "USER", "host-web", "PERSONAL", 1, Json.obj());
            directory.upsertDestination(destination);
            new PersonalSessionPolicy(db).seed("tenant", "scope", "owner", List.of("target"));
            grants.entryPermissions().saveLocalPermission(perm, "svc", "owner", List.of("target"), List.of(), Map.of("target", 0L));
            var manager = new TrustedCall("tenant", "scope", "desktop", "owner", "proof", 0, now.plusSeconds(3600));

            try (var subs = new CompletionSubscriptions(db, clock, backend, authority, deliveries, intake)) {
                var created = subs.create(manager, "svc", "chat", "target", 1, "subscribe", () ->
                    new CompletionSubscriptions.AuthorizedDestination(destination,
                        grants.currentHostEntry("web-chat", "target", null, null)));
                String ref = created.path("subscriptionRef").asText();
                assertEquals("active", created.path("state").asText());
                var replayed = subs.create(manager, "svc", "chat", "target", 1, "subscribe", () -> {
                    throw new AssertionError("A replay must use the stored result");
                });
                assertEquals(Json.write(created), Json.write(replayed));
                assertEquals(0, subs.list("svc", "someone-else", null).path("items").size());
                assertEquals(1, subs.list("svc", "owner", null).path("items").size());

                var completed = new VerifiedBackendEvent("backend-completion", new EventSource("svc/session/1", "done"),
                    null, "target", null, EventType.TASK_COMPLETED, now, null,
                    new AgentEventPayload.TaskCompleted("task", 11, List.of(), List.of()));
                page.set(new CompletionEventPage("d:11", List.of(completed), false));
                subs.poll();
                await(() -> "d:11".equals(db.queryOne(
                    "SELECT payload FROM l2_kv_store WHERE kind='LOCAL_SUB_CURSOR' AND k1=?", r -> r.getString(1), ref)));
                var notice = PacketJson.decDelivery(db.queryOne("SELECT delivery_json FROM l2_outbox", r -> r.getString(1)));
                assertEquals("session_subscription", notice.presentation().notification().origin());
                assertEquals(EventType.TASK_COMPLETED, notice.packet().type());
                assertTrue(grants.beginDelivery(notice.deliveryId(), "owner", "web-chat"));
                int count = db.queryOne("SELECT count(*) FROM l2_outbox", r -> r.getInt(1));
                assertEquals(1, count);

                page.set(new CompletionEventPage("d:11", List.of(), true));
                await(() -> {
                    clock.advanceMillis(3000);
                    subs.poll();
                    return "gap".equals(subs.get("svc", "owner", ref).path("state").asText());
                });
                assertFalse(grants.beginDelivery(notice.deliveryId(), "owner", "web-chat"));
                assertTrue(grants.currentDelivery(notice.deliveryId(), "owner"));
                head.set(new CompletionEventPage("d:45", List.of(), false));
                var resumed = subs.change(manager, "svc", ref, "resume", 2, true);
                assertEquals(3, resumed.path("revision").asLong());
                assertEquals("active", resumed.path("state").asText());
                assertEquals(ChannelErrorCode.GRANT_REVISION_CONFLICT, assertThrows(ChannelContractException.class,
                    () -> subs.change(manager, "svc", ref, "stale-cancel", 2, false)).code());
                var cancelled = subs.change(manager, "svc", ref, "cancel", 3, false);
                assertEquals("cancelled", cancelled.path("state").asText());
                assertEquals(Json.write(cancelled), Json.write(subs.change(manager, "svc", ref, "cancel", 3, false)));
            }
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Timed out waiting for the subscription poll");
            Thread.sleep(30);
        }
    }
}
