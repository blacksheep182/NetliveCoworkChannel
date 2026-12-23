package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.adapter.EntryConfig;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class CompletionSubscriptionsTest {
    @ParameterizedTest(name = "observed first={0}, same source={1}, newer terminal before replay={2}")
    @CsvSource({"true,true,false", "true,false,false", "false,true,false", "false,false,false", "true,true,true"})
    void completionStillClosesOriginalReplyWhenSubscriptionAndLiveEventsRace(
        boolean observedFirst, boolean sameSourceId, boolean newerTerminalBeforeReplay) {
        var test = new TestModule();
        try (var db = test.db) {
            test.createEntry();
            var requests = test.module.requests();
            var intake = test.module.intake();
            var now = test.clock.instant();
            var tenant = TestModule.TENANT;
            var workspace = TestModule.WORKSPACE;
            var entry = TestModule.ENTRY;
            test.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "reply-dest", tenant, workspace, entry, 1, "owner", "USER", "owner", "PERSONAL", 1, Json.obj()));
            requests.saveInbox(new RequestRepository.InboxRow("key", tenant, workspace, entry, 1, "owner",
                "request", "digest", "command", "operation", "flow", "input.submit", "{}",
                RequestRepository.OperationStatus.DISPATCHED, null, 0, null, now, "USER", "owner", 1));
            requests.saveReplyRelation(new RequestRepository.ReplyRelation("relation", "flow", "operation", tenant,
                workspace, entry, "reply-dest", 1, "owner", null, false, "REQUEST", "ACTIVE"));
            requests.ensureTask(tenant, workspace, "target-1", "flow", "operation", "backend-task");
            var payload = new AgentEventPayload.TaskCompleted("backend-task", 11, List.of(), List.of());
            var live = new VerifiedBackendEvent("live", new EventSource("resource-1", "live"), "operation",
                "target-1", null, EventType.TASK_COMPLETED, now, null, payload);
            var observed = sameSourceId ? live : new VerifiedBackendEvent("snapshot",
                new EventSource("resource-1", "snapshot"), "operation", "target-1", null, EventType.TASK_COMPLETED,
                now, null, payload);
            var sameEntry = new HostSubscriptionDeliveries.Basis("svc", "sink", "same", 1,
                observed.source().sourceEventId(), entry, "reply-dest", 1, "owner", "target-1", "permission", 1, 1);
            try {
                if (!observedFirst) assertTrue(intake.receiveEvent(live).toCompletableFuture().join().accepted());
                assertTrue(intake.receiveCompletion(observed, sameEntry).accepted());
                if (newerTerminalBeforeReplay) {
                    var newer = new VerifiedBackendEvent("newer", new EventSource("resource-1", "newer"), "operation",
                        "target-1", null, EventType.TASK_COMPLETED, now, null,
                        new AgentEventPayload.TaskCompleted("backend-task", 12, List.of(), List.of()));
                    assertTrue(intake.receiveEvent(newer).toCompletableFuture().join().accepted());
                }
                assertTrue(intake.receiveEvent(live).toCompletableFuture().join().accepted());
                assertTrue(intake.receiveEvent(live).toCompletableFuture().join().accepted());
                var deliveries = db.query("SELECT delivery_json FROM l2_outbox",
                    row -> PacketJson.decDelivery(row.getString(1)));
                assertEquals(1, deliveries.size());
                var delivery = deliveries.getFirst();
                assertEquals("reply-dest", delivery.routing().destinationRef());
                assertEquals("request_reply", delivery.presentation().notification().origin());
                assertEquals("operation", delivery.packet().context().operationRef());
                if (sameSourceId) {
                    String sourceId = newerTerminalBeforeReplay ? "newer" : "live";
                    assertEquals(intake.events().find("resource-1", sourceId).packetId(), delivery.packet().packetId());
                }
            } finally {
                test.module.close();
            }
        }
    }

    @Test
    void reusedTaskFromDesktopStillDeliversToSubscribedEntryWhileSameEntryTurnIsDeduped() {
        var test = new TestModule();
        try (var db = test.db) {
            test.createEntry();
            var requests = test.module.requests();
            var intake = test.module.intake();
            var now = test.clock.instant();
            var tenant = TestModule.TENANT;
            var workspace = TestModule.WORKSPACE;
            var entry = TestModule.ENTRY;
            var otherEntry = "entry-web";
            test.module.management().createEntry(new com.netlivecowork.channel.contract.adapter.EntryConfig(
                tenant, workspace, otherEntry, "Web", "fake", 1, 1, 1, true,
                Json.obj(), Map.of(), com.netlivecowork.channel.contract.adapter.ConnectionPolicy.defaults(), "default"),
                null);
            test.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "welink-dest", tenant, workspace, entry, 1, "owner", "USER", "host-welink", "PERSONAL", 1, Json.obj()));
            test.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "web-dest", tenant, workspace, otherEntry, 1, "owner", "USER", "host-web", "PERSONAL", 1, Json.obj()));
            // Turn 1: originated from WeLink, binding backend-task to WeLink's flow-1.
            requests.saveInbox(new RequestRepository.InboxRow("key-1", tenant, workspace, entry, 1, "owner",
                "req-1", "digest-1", "cmd-1", "op-welink-1", "flow-welink-1", "input.submit", "{}",
                RequestRepository.OperationStatus.DISPATCHED, null, 0, null, now, "USER", "owner", 1));
            requests.saveReplyRelation(new RequestRepository.ReplyRelation("rel-1", "flow-welink-1", "op-welink-1",
                tenant, workspace, entry, "welink-dest", 1, "owner", null, false, "REQUEST", "ACTIVE"));
            requests.ensureTask(tenant, workspace, "target-1", "flow-welink-1", "op-welink-1", "backend-task");

            var welinkBasis = new HostSubscriptionDeliveries.Basis("svc", "sink", "sub-welink", 1,
                "cowork-task-desktop", entry, "welink-dest", 1, "owner", "target-1", "permission", 1, 1);
            var webBasis = new HostSubscriptionDeliveries.Basis("svc", "sink", "sub-web", 1,
                "cowork-task-welink-2", otherEntry, "web-dest", 1, "owner", "target-1", "permission-web", 1, 1);
            try {
                // Turn 2: originated from Desktop on the SAME backend-task (operationRef == null).
                var desktopCompletion = new VerifiedBackendEvent("ev-desktop",
                    new EventSource("resource-1", "cowork-task-desktop"), null, "target-1", null,
                    EventType.TASK_COMPLETED, now, null,
                    new AgentEventPayload.TaskCompleted("backend-task", 20, List.of(), List.of(),
                        new EventPayload.TaskCompletion("chao", "hello", "main")));
                assertTrue(intake.receiveCompletion(desktopCompletion, welinkBasis).accepted());

                var afterDesktop = db.query("SELECT delivery_json FROM l2_outbox ORDER BY created_at",
                    row -> PacketJson.decDelivery(row.getString(1)));
                assertEquals(1, afterDesktop.size());
                assertEquals(entry, afterDesktop.getFirst().routing().entryRef());
                assertEquals("welink-dest", afterDesktop.getFirst().routing().destinationRef());
                assertEquals("session_subscription", afterDesktop.getFirst().presentation().notification().origin());

                // Turn 3: originated from WeLink on the SAME backend-task (operationRef == op-welink-2).
                requests.saveInbox(new RequestRepository.InboxRow("key-2", tenant, workspace, entry, 1, "owner",
                    "req-2", "digest-2", "cmd-2", "op-welink-2", "flow-welink-2", "input.submit", "{}",
                    RequestRepository.OperationStatus.DISPATCHED, null, 0, null, now, "USER", "owner", 1));
                requests.saveReplyRelation(new RequestRepository.ReplyRelation("rel-2", "flow-welink-2", "op-welink-2",
                    tenant, workspace, entry, "welink-dest", 1, "owner", null, false, "REQUEST", "ACTIVE"));

                var welinkCompletion = new VerifiedBackendEvent("ev-welink-2",
                    new EventSource("resource-1", "cowork-task-welink-2"), "op-welink-2", "target-1", null,
                    EventType.TASK_COMPLETED, now, null,
                    new AgentEventPayload.TaskCompleted("backend-task", 30, List.of(), List.of(),
                        new EventPayload.TaskCompletion("from welink", "done", "main")));
                assertTrue(intake.receiveCompletion(welinkCompletion, welinkBasis).accepted());
                assertTrue(intake.receiveCompletion(welinkCompletion, webBasis).accepted());

                var allDeliveries = db.query("SELECT delivery_json FROM l2_outbox ORDER BY created_at",
                    row -> PacketJson.decDelivery(row.getString(1)));
                // Turn 3 must NOT add a duplicate WeLink subscription delivery, but MUST deliver to Web Chat.
                assertEquals(2, allDeliveries.size());
                assertEquals(otherEntry, allDeliveries.get(1).routing().entryRef());
                assertEquals("web-dest", allDeliveries.get(1).routing().destinationRef());
                assertEquals("session_subscription", allDeliveries.get(1).presentation().notification().origin());
            } finally {
                test.module.close();
            }
        }
    }

    @Test
    void subscriptionReceivesInteractiveCardFromOtherEntryWhileDeduplicatingOriginEntry() {
        var test = new TestModule();
        try (var db = test.db) {
            test.createEntry();
            var requests = test.module.requests();
            var intake = test.module.intake();
            var now = test.clock.instant();
            var tenant = TestModule.TENANT;
            var workspace = TestModule.WORKSPACE;
            var welinkEntry = TestModule.ENTRY;
            var webEntry = "entry-web";
            test.module.management().createEntry(new com.netlivecowork.channel.contract.adapter.EntryConfig(
                tenant, workspace, webEntry, "Web", "fake", 1, 1, 1, true,
                Json.obj(), Map.of(), com.netlivecowork.channel.contract.adapter.ConnectionPolicy.defaults(), "default"),
                null);
            test.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "welink-dest", tenant, workspace, welinkEntry, 1, "owner", "USER", "host-welink", "PERSONAL", 1, Json.obj()));
            test.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "web-dest", tenant, workspace, webEntry, 1, "owner", "USER", "host-web", "PERSONAL", 1, Json.obj()));

            var welinkBasis = new HostSubscriptionDeliveries.Basis("svc", "sink", "sub-welink", 1,
                "cowork-hitl-desktop", welinkEntry, "welink-dest", 1, "owner", "target-1", "permission", 1, 1);
            var webBasis = new HostSubscriptionDeliveries.Basis("svc", "sink", "sub-web", 1,
                "cowork-hitl-welink", webEntry, "web-dest", 1, "owner", "target-1", "permission-web", 1, 1);
            var prompt = new com.netlivecowork.channel.contract.InteractionPrompt.Questions(
                List.of(),
                List.of(new com.netlivecowork.channel.contract.QuestionItem("q-1",
                    List.of(new com.netlivecowork.channel.contract.ContentPart.Text("t1", "选哪个方案？")),
                    true,
                    new com.netlivecowork.channel.contract.QuestionItem.Input.ChoiceInput(false, true, List.of(
                        new com.netlivecowork.channel.contract.QuestionItem.ChoiceOption("o-1", "方案A", null, false))))),
                java.util.Set.of(com.netlivecowork.channel.contract.InteractionPrompt.AllowedResponse.ANSWER));
            try {
                // 1. Desktop-originated HITL card (operationRef == null) -> delivered to WeLink subscriber with actions
                var desktopCard = new VerifiedBackendEvent("ev-hitl-desktop",
                    new EventSource("resource-1", "cowork-hitl-desktop"), null, "target-1", null,
                    EventType.INTERACTION_REQUIRED, now, null,
                    new AgentEventPayload.InteractionRequired(new com.netlivecowork.channel.contract.BackendInteraction(
                        "hitl-1", 10L, null, prompt, "backend-task")));
                assertTrue(intake.receiveCompletion(desktopCard, welinkBasis).accepted());

                // 2. WeLink-originated HITL card (operationRef == op-wl-card) -> suppressed for WeLink, delivered to Web
                requests.saveInbox(new RequestRepository.InboxRow("key-card", tenant, workspace, welinkEntry, 1, "owner",
                    "req-card", "digest-card", "cmd-card", "op-wl-card", "flow-wl-card", "input.submit", "{}",
                    RequestRepository.OperationStatus.DISPATCHED, null, 0, null, now, "USER", "owner", 1));
                requests.saveReplyRelation(new RequestRepository.ReplyRelation("rel-card", "flow-wl-card", "op-wl-card",
                    tenant, workspace, welinkEntry, "welink-dest", 1, "owner", null, false, "REQUEST", "ACTIVE"));
                var welinkCard = new VerifiedBackendEvent("ev-hitl-welink",
                    new EventSource("resource-1", "cowork-hitl-welink"), "op-wl-card", "target-1", null,
                    EventType.INTERACTION_REQUIRED, now, null,
                    new AgentEventPayload.InteractionRequired(new com.netlivecowork.channel.contract.BackendInteraction(
                        "hitl-2", 15L, null, prompt, "backend-task")));
                assertTrue(intake.receiveCompletion(welinkCard, welinkBasis).accepted());
                assertTrue(intake.receiveCompletion(welinkCard, webBasis).accepted());

                var deliveries = db.query("SELECT delivery_json FROM l2_outbox ORDER BY created_at",
                    row -> PacketJson.decDelivery(row.getString(1)));
                assertEquals(2, deliveries.size());
                assertEquals(welinkEntry, deliveries.get(0).routing().entryRef());
                assertEquals(EventType.INTERACTION_REQUIRED, deliveries.get(0).packet().type());
                assertFalse(deliveries.get(0).actions().isEmpty());
                assertEquals(webEntry, deliveries.get(1).routing().entryRef());
                assertEquals(EventType.INTERACTION_REQUIRED, deliveries.get(1).packet().type());
                assertFalse(deliveries.get(1).actions().isEmpty());
            } finally {
                test.module.close();
            }
        }
    }

    @Test
    void persistsAndPollsOnceThenResumesFromAnExplicitNewHead(@TempDir Path tmp) throws InterruptedException {
        try (Db db = Db.file(tmp.resolve("completion.db"))) {
            L2Schema.apply(db);
            Instant now = Instant.parse("2026-12-01T01:00:00Z");
            var clock = new TestModule.MutableClock(now);
            var head = new AtomicReference<>(new CompletionEventPage("d:10", List.of(), false));
            var page = new AtomicReference<>(head.get());
            var firstPage = new AtomicReference<CompletionEventPage>();
            var backend = (BackendAccessPort) Proxy.newProxyInstance(BackendAccessPort.class.getClassLoader(),
                new Class<?>[]{BackendAccessPort.class}, (proxy, method, args) -> {
                    if (!"readCompletionEvents".equals(method.getName())) throw new AssertionError(method.getName());
                    if (args[4] == null) return CompletableFuture.completedFuture(head.get());
                    return CompletableFuture.completedFuture("d:10".equals(args[4]) && firstPage.get() != null
                        ? firstPage.get() : page.get());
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
                    new AgentEventPayload.TaskCompleted("task", 12, List.of(), List.of(),
                        new EventPayload.TaskCompletion(null, "done", "child")));
                firstPage.set(new CompletionEventPage("d:11", List.of(), false, true));
                page.set(new CompletionEventPage("d:12", List.of(completed), false));
                subs.poll();
                await(() -> "d:12".equals(db.queryOne(
                    "SELECT payload FROM l2_kv_store WHERE kind='LOCAL_SUB_CURSOR' AND k1=?", r -> r.getString(1), ref)));
                var notice = PacketJson.decDelivery(db.queryOne("SELECT delivery_json FROM l2_outbox", r -> r.getString(1)));
                assertEquals("session_subscription", notice.presentation().notification().origin());
                assertEquals(EventType.TASK_COMPLETED, notice.packet().type());
                assertEquals("child", notice.completionReceipt().taskScope());
                assertTrue(grants.beginDelivery(notice.deliveryId(), "owner", "web-chat"));
                int count = db.queryOne("SELECT count(*) FROM l2_outbox", r -> r.getInt(1));
                assertEquals(1, count);

                page.set(new CompletionEventPage("d:12", List.of(), true));
                await(() -> {
                    clock.advanceMillis(60000);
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

    @Test
    void welinkDestinationResolverEnrichesSubscriptionDestinationWithLatestRealToolSession() {
        var test = new TestModule();
        try (var db = test.db) {
            var entry = new EntryConfig(TestModule.TENANT, TestModule.WORKSPACE, "welink-1", "WeLink", "bridgeruntime",
                1, 1, 1, true, Json.obj(), Map.of(), null, "svc:perm");
            test.module.entries().save(entry, "welink:welink-1");
            test.module.directory().bindIdentity("welink-1", 1L, "USER", "host-welink", "user-alice");
            test.module.directory().bindIdentity("welink-1", 1L, "USER", "alice", "user-alice");

            // 1. Completion destination without toolSessionId
            var subDest = new DirectoryRepository.DestinationRow("dest-sub", TestModule.TENANT, TestModule.WORKSPACE,
                "welink-1", 1L, "user-alice", "USER", "host-welink", "PERSONAL", 1L,
                Json.obj().put("businessSessionDomain", "im").put("businessSessionType", "direct")
                    .put("sendUserAccount", "alice").put("businessSessionId", "alice"));
            test.module.directory().upsertDestination(subDest);

            // 2. Real WeLink DM destination with gateway toolSessionId
            var dmDest = new DirectoryRepository.DestinationRow("dest-dm", TestModule.TENANT, TestModule.WORKSPACE,
                "welink-1", 1L, "user-alice", "USER", "alice", "PERSONAL", 1L,
                Json.obj().put("toolSessionId", "ses_real-dm-123").put("businessSessionDomain", "im")
                    .put("businessSessionType", "direct").put("sendUserAccount", "alice")
                    .put("businessSessionId", "alice#dig_alice_abc"));
            test.module.directory().upsertDestination(dmDest);

            var host = test.module.hosts().hostFor(entry, "1");
            var resolved = host.destinations().resolve("dest-sub", 1L).toCompletableFuture().join();
            assertEquals(1L, resolved.revision());
            assertEquals("ses_real-dm-123", resolved.protocolData().path("toolSessionId").asText());
            assertEquals("alice", resolved.protocolData().path("sendUserAccount").asText());
            // Stored subscription destination revision remains untouched
            assertEquals(1L, test.module.directory().destination("dest-sub").destinationRevision());
            assertTrue(test.module.directory().destination("dest-sub").protocolData().path("toolSessionId").asText("").isBlank());
        }
    }

    @Test
    void waitingReplySubscriptionPreservesCurrentSelectionAndSupportsCrossWorkspaceSwitch() {
        var test = new TestModule(false);
        try (var db = test.db) {
            test.createEntry();
            test.module.management().syncTargets();
            test.verifiedOwner("owner");
            test.module.directory().upsertTarget(new DirectoryRepository.TargetRow(
                "target-2", TestModule.TENANT, TestModule.WORKSPACE, null, "登录页重构",
                List.of(), TargetSummary.Availability.ONLINE, null, 1));
            db.update("UPDATE l2_targets SET resource_epoch=1,owner_principal_ref='owner',evidence_valid_until=? WHERE target_ref='target-2'",
                test.clock.instant().plusSeconds(604800));
            test.module.directory().bindIdentity(TestModule.ENTRY, 1, "USER", "alice", "owner");
            test.backend.sessionProjection = target -> new SessionSummary(target,
                target.equals("target-1") ? "当前会话" : "登录页重构", null, true, null,
                new SessionWorkspace(target.equals("target-1") ? "sws-local" : "sws-cloud",
                    target.equals("target-1") ? "Cowork · 本地助手" : "云端工作空间 · 研发助手",
                    true, target.equals("target-1") ? "local" : "cloud"));

            // Resolve user's personal chat scope and bind target-1 (sws-local)
            var scope = test.module.ingress(TestModule.ENTRY).resolve(new VerifiedIngress("res-sw", "acct-1",
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, "alice"),
                new VerifiedIngress.ExternalScope("dm", "alice"),
                new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.PERSONAL, "alice",
                    Json.obj().put("conversation", "alice")), "event", null)).toCompletableFuture().join();
            assertInstanceOf(ChannelResponse.Completed.class, test.module.ingress(TestModule.ENTRY).submit(
                scope.admissionRef(), new IngressRequest("1", "ws-1", scope.identity(), scope.routing(),
                    new ChannelOperation.WorkspaceSelect("sws-local", 0))).toCompletableFuture().join());
            assertInstanceOf(ChannelResponse.Completed.class, test.module.ingress(TestModule.ENTRY).submit(
                scope.admissionRef(), new IngressRequest("1", "sel-1", scope.identity(), scope.routing(),
                    new ChannelOperation.SessionSelect("target-1", 1))).toCompletableFuture().join());

            // Seed NAV_CAT for target-2 with cloud location and workspace label
            var target2Summary = test.backend.sessionProjection.apply("target-2");
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                VALUES('NAV_CAT','target-2','','',0,'sws-cloud',?,NULL)
                ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET meta=excluded.meta,payload=excluded.payload
                """, Json.write(PacketJson.enc(target2Summary)));

            // Deliver waiting-reply subscription event for target-2 (in another workspace & cloud)
            var destRef = scope.routing().replyTargetRef();
            var basis = new HostSubscriptionDeliveries.Basis("svc", "channel-local", "sub-wait-2", 1L, "",
                TestModule.ENTRY, destRef, 1L, "owner", "target-2", "perm-2", 1L, 1L, 1L, 1L);
            var waitingEvent = new VerifiedBackendEvent("ev-wait-t2",
                new EventSource("res-2", "cowork-task-wait-2"), null, "target-2", null,
                EventType.TASK_WAITING, test.clock.instant(), null,
                new AgentEventPayload.TaskWaiting("backend-task-2", 14L, "interaction_required",
                    new EventPayload.TaskCompletion("重构登录页", "请确认鉴权方式", "main")));
            assertTrue(test.module.intake().receiveCompletion(waitingEvent, basis).accepted());

            // 1. Outbox delivery has task_waiting notification + full source metadata (cloud + workspaceLabel)
            var delivery = PacketJson.decDelivery(db.queryOne("SELECT delivery_json FROM l2_outbox ORDER BY created_at DESC LIMIT 1",
                r -> r.getString(1)));
            assertEquals(EventType.TASK_WAITING, delivery.packet().type());
            assertNotNull(delivery.presentation().notification());
            assertEquals("task_waiting", delivery.presentation().notification().kind());
            assertEquals("waiting", delivery.completionReceipt().status());
            assertEquals("cloud", delivery.completionReceipt().location());
            assertEquals("云端工作空间 · 研发助手", delivery.completionReceipt().workspaceLabel());
            assertEquals("请确认鉴权方式", delivery.completionReceipt().result());

            // 2. Current selection was NOT silently mutated (zero cross-talk)
            var beforeSwitch = test.module.directory().binding(TestModule.TENANT, TestModule.WORKSPACE, scope.routing().scopeRef());
            assertEquals("target-1", beforeSwitch.targetRef());
            assertEquals("sws-local", beforeSwitch.sessionWorkspaceRef());

            // 3. Explicit /switch atomically switches workspace + session across local -> cloud
            var switchCmd = new ChannelOperation.InputSubmit(null, ChannelOperation.Interpretation.COMMAND_AWARE,
                List.of(new ContentPart.Text("p", "/switch")), null);
            var switchResp = assertInstanceOf(ChannelResponse.Completed.class, test.module.ingress(TestModule.ENTRY).submit(
                scope.admissionRef(), new IngressRequest("1", "cmd-switch-1", scope.identity(), scope.routing(), switchCmd))
                .toCompletableFuture().join());
            var selected = assertInstanceOf(OperationResult.SessionSelect.class, switchResp.result());
            assertEquals("target-2", selected.targetRef());
            assertEquals("sws-cloud", selected.sessionWorkspaceRef());

            var afterSwitch = test.module.directory().binding(TestModule.TENANT, TestModule.WORKSPACE, scope.routing().scopeRef());
            assertEquals("target-2", afterSwitch.targetRef());
            assertEquals("sws-cloud", afterSwitch.sessionWorkspaceRef());
        } finally {
            test.module.close();
        }
    }

    @Test void subscriptionForwardsInteractionResolvedForCrossClientCardSync() throws Exception {
        TestModule test = new TestModule();
        try {
            test.createEntry();
            test.module.management().syncTargets();
            var now = test.clock.instant();
            var basis = new HostSubscriptionDeliveries.Basis("svc", HostSubscriptionDeliveries.LOCAL_SINK,
                "sub-sync-1", 1L, "", TestModule.ENTRY, "dest-sync", 1L, "owner", "target-1", "perm-sync-1", 1L, 1L, 1L, 1L);
            test.module.directory().upsertDestination(new DirectoryRepository.DestinationRow(
                "dest-sync", TestModule.TENANT, TestModule.WORKSPACE, TestModule.ENTRY,
                1L, "owner", "USER", "u-owner", "PERSONAL", 1L, Json.obj()));

            var qPrompt = new InteractionPrompt.Questions(List.of(), List.of(
                new QuestionItem("q-1", List.of(new ContentPart.Text("t", "选哪个环境？")), true,
                    new QuestionItem.Input.ChoiceInput(false, false, List.of(QuestionItem.ChoiceOption.of("o-1", "prod"))))),
                java.util.Set.of(InteractionPrompt.AllowedResponse.ANSWER));
            var opened = new VerifiedBackendEvent("cowork-hitl-open", new EventSource("svc/ses/1", "cowork-hitl-open"),
                null, "target-1", null, EventType.INTERACTION_REQUIRED, now, null,
                new AgentEventPayload.InteractionRequired(new BackendInteraction("hitl-sync-1", 10L, null, qPrompt, "t-1")));
            assertTrue(test.module.intake().receiveCompletion(opened, basis).accepted());

            var resolved = new VerifiedBackendEvent("cowork-hitl-res", new EventSource("svc/ses/1", "cowork-hitl-res"),
                null, "target-1", null, EventType.INTERACTION_RESOLVED, now.plusSeconds(2), null,
                new AgentEventPayload.InteractionResolved(new BackendInteractionRef("hitl-sync-1", 11L), EventPayload.Outcome.ANSWERED));
            assertTrue(test.module.intake().receiveCompletion(resolved, basis).accepted());

            var interaction = test.module.requests().interactionByBackend("target-1", "hitl-sync-1");
            assertEquals("RESOLVED", interaction.status());
            assertEquals(11L, interaction.revision());

            List<ChannelDelivery> deliveries = test.db.query("SELECT delivery_json FROM l2_outbox ORDER BY created_at",
                r -> PacketJson.decDelivery(r.getString(1)));
            assertEquals(2, deliveries.size());
            assertEquals(EventType.INTERACTION_REQUIRED, deliveries.get(0).packet().type());
            assertEquals(EventType.INTERACTION_RESOLVED, deliveries.get(1).packet().type());
            assertEquals(interaction.interactionRef(),
                ((EventPayload.InteractionResolved) deliveries.get(1).packet().payload()).interactionRef());

            // Sibling live event with the exact same terminal revision is accepted cleanly without reviving state.
            var liveResolved = new VerifiedBackendEvent("api-hitl-res", new EventSource("svc/ses/1", "api-hitl-res"),
                null, "target-1", null, EventType.INTERACTION_RESOLVED, now.plusSeconds(2), null,
                new AgentEventPayload.InteractionResolved(new BackendInteractionRef("hitl-sync-1", 11L), EventPayload.Outcome.ANSWERED));
            assertTrue(test.module.intake().receiveEvent(liveResolved).toCompletableFuture().join().accepted());
            assertEquals("RESOLVED", test.module.requests().interactionByBackend("target-1", "hitl-sync-1").status());

            // Orphan InteractionResolved (e.g. panel opened & answered on Desktop between polls) is SKIPPED_STALE,
            // never stuck in PENDING_RELATION starving reprocessPending().
            var orphanResolved = new VerifiedBackendEvent("cowork-hitl-orphan", new EventSource("svc/ses/1", "cowork-hitl-orphan"),
                null, "target-1", null, EventType.INTERACTION_RESOLVED, now.plusSeconds(3), null,
                new AgentEventPayload.InteractionResolved(new BackendInteractionRef("hitl-unknown-desktop", 20L), EventPayload.Outcome.ANSWERED));
            assertTrue(test.module.intake().receiveCompletion(orphanResolved, basis).accepted());
            assertEquals(com.netlivecowork.channel.l2.store.EventRepository.EventState.SKIPPED_STALE,
                test.module.events().find("svc/ses/1", "cowork-hitl-orphan").state());
            assertEquals(0, test.module.intake().reprocessPending(10));
        } finally {
            test.module.close();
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
