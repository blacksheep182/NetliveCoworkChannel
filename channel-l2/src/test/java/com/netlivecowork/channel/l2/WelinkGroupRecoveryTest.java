package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.adapter.*;
import com.netlivecowork.channel.contract.json.ContentJson;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.AdapterCatalog;
import com.netlivecowork.channel.contract.port.BackendAccessPort.GroupReadiness;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Ids;
import com.netlivecowork.channel.l2.store.DeliveryRepository.DeliveryStatus;
import com.netlivecowork.channel.l2.store.RequestRepository;
import com.netlivecowork.channel.l2.store.RequestRepository.OperationStatus;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

final class WelinkGroupRecoveryTest {
    @TempDir Path dir;

    @Test void concurrentReplacementsSelectOnlyOneNewTargetAndKeepTheOldTarget() throws Exception {
        try (var stage = new Fixture(dir.resolve("selection.db"));
             var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            stage.seed();
            String group = stage.groupRef();
            var start = new CountDownLatch(1);
            var attempts = new LinkedHashMap<String, Future<WelinkGroupAccess.SessionChange>>();
            for (String key : List.of("replace-one", "replace-two")) {
                attempts.put(key, callers.submit(() -> {
                    await(start);
                    return stage.groups.beginSessionChange(stage.entry, group, "owner", key, 1);
                }));
            }
            start.countDown();
            var winners = new LinkedHashMap<String, WelinkGroupAccess.SessionChange>();
            for (var attempt : attempts.entrySet()) {
                try {
                    winners.put(attempt.getKey(), attempt.getValue().get(10, TimeUnit.SECONDS));
                } catch (ExecutionException failure) {
                    var conflict = assertInstanceOf(ChannelContractException.class, failure.getCause());
                    assertEquals(ChannelErrorCode.BINDING_CONFLICT, conflict.code());
                }
            }
            assertEquals(1, winners.size());
            var winner = winners.firstEntry();
            var created = new SessionCreation.Created(
                new SessionSummary("new-target", "New group session", null, true, null, new SessionWorkspace("folder", "Folder")),
                new TargetOwnership("new-target", "owner", "resource", 1, 1, stage.clock.instant().plusSeconds(7200)));
            var selected = stage.groups.finishSessionChange(stage.entry, group, "owner", winner.getKey(), winner.getValue(), created);
            assertEquals(2, selected.path("selectionRevision").asLong());
            assertEquals("new-target", stage.groups.beginSessionChange(stage.entry, group, "owner", winner.getKey(), 1).result());
            assertEquals("group-target", stage.groups.beginSessionChange(stage.entry, group, "owner", "create", 0).result());
            assertEquals(group, stage.db.queryOne("SELECT group_ref FROM l2_welink_group_sessions WHERE target_ref=?",
                rs -> rs.getString(1), "group-target"));
            assertEquals("new-target", stage.groups.list(stage.entry, "owner").path("groups").get(0).path("currentTargetRef").asText());
        }
    }

    @Test void restartReconcilesTheOriginalWriteAfterRevocationBeforeResumingTheQueue() throws Exception {
        var clock = new TestModule.MutableClock(Instant.parse("2026-10-27T00:00:00Z"));
        Path file = dir.resolve("restart.db");
        ChannelResponse.Accepted first;
        ChannelResponse.Accepted next;
        CommandPacket original;
        try (var stage = new Fixture(file, clock)) {
            stage.seed();
            stage.backend.groupAvailability = GroupReadiness.READY;
            stage.backend.outcome = command -> CommandOutcome.unknown(command.context().operationRef(),
                ChannelErrorCode.OUTCOME_UNKNOWN.error("lost first reply"));
            first = accepted(stage.message("B", "first"));
            stage.await(first.operationRef(), OperationStatus.UNKNOWN);
            original = stage.backend.commands.getFirst();
            next = accepted(stage.message("A", "next"));
            // Simulate a stop after recording the send boundary and before storing its outcome.
            stage.db.update("UPDATE l2_inbox_operations SET status='DISPATCHING',response_json=NULL WHERE operation_ref=?",
                first.operationRef());
        }
        clock.advanceMillis(360_000);
        try (var stage = new Fixture(file, clock)) {
            stage.groups.revokeMember(stage.entry, stage.groupRef(), "owner", "B");
            stage.backend.groupAvailability = GroupReadiness.READY;
            var lookups = new ArrayList<String>();
            stage.backend.lookup = (operation, call) -> {
                lookups.add(operation);
                assertEquals("b-w3", call.group().subject());
                return new OperationLookup(operation, DispatchStatus.OUTCOME_UNKNOWN, null, null);
            };
            stage.module.tick();
            stage.await(first.operationRef(), OperationStatus.UNKNOWN);
            assertInstanceOf(ChannelResponse.Unknown.class,
                stage.module.submit().lookup(stage.entry, "member-b", 1, first.requestId()));
            assertEquals(List.of(first.operationRef()), lookups);
            assertTrue(stage.backend.commands.isEmpty());
            assertEquals(OperationStatus.PENDING_DISPATCH, stage.status(next.operationRef()));

            clock.advanceMillis(6_000);
            stage.backend.lookup = (operation, call) -> {
                assertEquals(first.operationRef(), operation);
                return new OperationLookup(operation, DispatchStatus.AGENT_ACCEPTED,
                    receipt(clock, original, new ReceiptPayload.Accepted(ReceiptPayload.AcceptedBy.AGENT)), null);
            };
            stage.module.tick();
            assertEquals(OperationStatus.DISPATCHED, stage.status(first.operationRef()));
            assertEquals(OperationStatus.PENDING_DISPATCH, stage.status(next.operationRef()));
            stage.finish(first);

            // A different crash occurred after the queue claim, but before this request reached L3.
            assertTrue(stage.module.requests().claimDispatch(next.operationRef()));
            clock.advanceMillis(360_000);
            stage.module.tick();
            stage.await(next.operationRef(), OperationStatus.DISPATCHED);
            assertEquals(List.of(next.operationRef()),
                stage.backend.commands.stream().map(c -> c.context().operationRef()).toList());
            assertEquals("A", stage.backend.calls.getFirst().group().subject());
        }
    }

    @Test void queueAdmissionRemainsBoundedAndDeduplicatedDuringConcurrentCallbacks() throws Exception {
        try (var stage = new Fixture(dir.resolve("admission.db"));
             var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            stage.seed();
            stage.backend.groupAvailability = GroupReadiness.BUSY;
            var entered = new CountDownLatch(1);
            var repeated = new ArrayList<Future<ChannelResponse>>();
            for (int i = 0; i < 5; i++) repeated.add(pool.submit(() -> { entered.await(); return stage.message("A", "duplicate"); }));
            entered.countDown();
            var operation = accepted(repeated.getFirst().get(10, TimeUnit.SECONDS)).operationRef();
            for (var replay : repeated) assertEquals(operation, accepted(replay.get(10, TimeUnit.SECONDS)).operationRef());
            var queued = new ArrayList<Future<ChannelResponse>>();
            for (int i = 0; i < 5; i++) {
                String request = "more-" + i;
                queued.add(pool.submit(() -> stage.message("B", request)));
            }
            var replies = new ArrayList<ChannelResponse>();
            for (var pending : queued) replies.add(pending.get(10, TimeUnit.SECONDS));
            assertEquals(2, replies.stream().filter(ChannelResponse.Accepted.class::isInstance).count());
            assertEquals(3, replies.stream().filter(response -> response instanceof ChannelResponse.Rejected rejected
                && rejected.error().errorCode() == ChannelErrorCode.RATE_LIMITED).count());
            var positions = stage.db.query("SELECT queue_position FROM l2_welink_group_operations ORDER BY queue_position",
                r -> r.getLong(1));
            assertEquals(List.of(1L, 2L, 3L), positions);
            assertTrue(stage.backend.commands.isEmpty());
        }
    }

    @Test void revocationAndExpiredRunsPreventNewDispatchesWithoutBlockingOtherMembers() throws Exception {
        try (var stage = new Fixture(dir.resolve("revoke.db"))) {
            stage.seed();
            stage.backend.groupAvailability = GroupReadiness.BUSY;
            stage.backend.closure = (packet, call) -> stage.backend.commands.stream()
                .noneMatch(sent -> sent.context().operationRef().equals(packet.context().operationRef()));
            var revoked = accepted(stage.message("B", "revoked"));
            var closed = accepted(stage.message("A", "closed"));
            var owner = accepted(stage.message("A", "owner"));
            stage.groups.revokeMember(stage.entry, stage.groupRef(), "owner", "B");
            stage.module.requests().closeWelinkRun(stage.entry, "run-closed", "tool-room");
            stage.backend.groupAvailability = GroupReadiness.READY;
            stage.clock.advanceMillis(2000);
            stage.tickUntil(owner.operationRef(), OperationStatus.DISPATCHED);
            assertEquals(OperationStatus.REJECTED, stage.status(revoked.operationRef()));
            assertEquals(OperationStatus.REJECTED, stage.status(closed.operationRef()));
            assertEquals(ChannelErrorCode.PERMISSION_DENIED, assertInstanceOf(ChannelResponse.Rejected.class,
                stage.message("B", "after-revocation")).error().errorCode());
            assertEquals(List.of(owner.operationRef()), stage.backend.commands.stream().map(c -> c.context().operationRef()).toList());
            stage.finish(owner);

            stage.backend.groupAvailability = GroupReadiness.BUSY;
            var expired = accepted(stage.message("A", "expired"));
            stage.clock.advanceMillis(901_000);
            stage.tickUntil(expired.operationRef(), OperationStatus.REJECTED);
            assertEquals(1, stage.backend.submitCalls.get());
        }
    }

    @Test void concurrentGroupDecisionsClaimOnlyOneResponseAndKeepTheDesktopTerminalEvent() throws Exception {
        try (var stage = new Fixture(dir.resolve("hitl.db"));
             var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            stage.seed();
            stage.invite("C", "c-w3", "member-c", true);
            var prompt = new InteractionPrompt.Approval(List.of(new ContentPart.Text("title", "Review")), null, null);
            var item = stage.interaction("approval", prompt);
            assertEquals(ChannelErrorCode.PERMISSION_DENIED, assertInstanceOf(ChannelResponse.Rejected.class,
                stage.answer("B", "no-approval-role", item, InteractionResponse.Approve.plain())).error().errorCode());
            var sent = new CompletableFuture<CommandPacket>();
            var resume = new CountDownLatch(1);
            stage.backend.outcome = command -> {
                sent.complete(command);
                await(resume);
                var error = ChannelErrorCode.INTERACTION_STALE.error("The desktop already applied a decision");
                return new CommandOutcome(DispatchStatus.NOT_SENT, command.context().operationRef(),
                    receipt(stage.clock, command, new ReceiptPayload.Rejected(error)), error);
            };
            var start = new CountDownLatch(1);
            var left = pool.submit(() -> { await(start); return stage.answer("A", "approves", item, InteractionResponse.Approve.plain()); });
            var right = pool.submit(() -> { await(start); return stage.answer("C", "rejects", item, new InteractionResponse.Reject("declined")); });
            start.countDown();
            try {
                var results = List.of(left.get(10, TimeUnit.SECONDS), right.get(10, TimeUnit.SECONDS));
                assertEquals(1L, results.stream().filter(ChannelResponse.Accepted.class::isInstance).count());
                var stale = results.stream().filter(ChannelResponse.Rejected.class::isInstance).map(ChannelResponse.Rejected.class::cast).findFirst().orElseThrow();
                assertEquals(ChannelErrorCode.INTERACTION_STALE, stale.error().errorCode());
                var dispatched = sent.get(10, TimeUnit.SECONDS);
                assertEquals(1, stage.module.requests().responsesForInteraction(item.interactionRef()).size());
                assertTrue(stage.module.requests().finishInteraction(item.interactionRef(), "RESOLVED", item.revision()));
                resume.countDown();
                stage.await(dispatched.context().operationRef(), OperationStatus.REJECTED);
                assertEquals("RESOLVED", stage.module.requests().interaction(item.interactionRef()).status());
                assertEquals(1, stage.backend.submitCalls.get());
            } finally {
                resume.countDown();
            }
        }
    }

    @Test void aChangedAudienceStopsAlreadyQueuedGroupTextAndCards() throws Exception {
        try (var stage = new Fixture(dir.resolve("audience.db"))) {
            stage.seed();
            stage.module.start();
            stage.backend.groupAvailability = GroupReadiness.READY;
            var input = accepted(stage.message("A", "disclosure"));
            stage.await(input.operationRef(), OperationStatus.DISPATCHED);
            Instant now = stage.clock.instant();
            var text = new VerifiedBackendEvent("reply", new EventSource("resource", "reply"),
                input.operationRef(), "group-target", null, EventType.MESSAGE_READY, now, null,
                new AgentEventPayload.MessageReady(
                    List.of(new NormalizedContentPart.Text("reply", "Group result", null)), "reply", null));
            var prompt = new InteractionPrompt.Approval(List.of(new ContentPart.Text("title", "Review")), null, null);
            var card = new VerifiedBackendEvent("card", new EventSource("resource", "card"),
                input.operationRef(), "group-target", null, EventType.INTERACTION_REQUIRED, now, null,
                new AgentEventPayload.InteractionRequired(new BackendInteraction("approval", 1, null, prompt)));
            assertTrue(stage.module.intake().receiveEvent(text).toCompletableFuture().join().accepted());
            assertTrue(stage.module.intake().receiveEvent(card).toCompletableFuture().join().accepted());
            var pending = stage.module.deliveries().claimable(10);
            assertEquals(2, pending.size());
            stage.groups.observeAudience(stage.entry, new WeLinkGroupAudience("room", 2, Set.of("A", "B", "D"),
                now.plusSeconds(600)));

            stage.module.tick();

            assertTrue(stage.adapter.deliveries.isEmpty());
            for (var delivery : pending) {
                assertEquals(DeliveryStatus.PAUSED, stage.module.deliveries().delivery(delivery.deliveryId()).status());
            }
        }
    }

    private static ReceiptPacket receipt(Clock clock, CommandPacket original, ReceiptPayload payload) {
        return new ReceiptPacket("1", Ids.next("receipt"), clock.instant(),
            new Correlation(original.correlation().flowId(), original.packetId()), original.context(),
            new Producer(Layer.L3, "fixture"), payload);
    }

    private static ChannelResponse.Accepted accepted(ChannelResponse response) {
        return assertInstanceOf(ChannelResponse.Accepted.class, response);
    }

    private static void await(CountDownLatch gate) {
        try {
            assertTrue(gate.await(10, TimeUnit.SECONDS), "latch timed out");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private static final String TENANT = TestModule.TENANT;
        private static final String WORKSPACE = TestModule.WORKSPACE;
        final Db db;
        final TestModule.MutableClock clock;
        final TestModule.RecordingBackend backend;
        final TestModule.RecordingAdapter adapter;
        final L2Module module;
        final WelinkGroupAccess groups;
        final EntryConfig entry = new EntryConfig(TENANT, WORKSPACE, "welink-recovery", "WeLink", "bridgeruntime",
            1, 1, 1, true, Json.obj().put("groupChatEnabled", true), Map.of(), null, "default");
        final AdmissionService admission;

        Fixture(Path path) {
            this(path, new TestModule.MutableClock(Instant.parse("2026-10-27T00:00:00Z")));
        }

        Fixture(Path path, TestModule.MutableClock clock) {
            this.clock = clock;
            db = Db.file(path);
            backend = new TestModule.RecordingBackend(clock);
            adapter = new TestModule.RecordingAdapter();
            AdapterCatalog catalog = new AdapterCatalog() {
                @Override public List<AdapterDescriptor> descriptors() { return List.of(adapter.describe()); }
                @Override public AdapterFactory factory(String type) { return adapter; }
                @Override public AdapterDescriptor descriptor(String type) { return adapter.describe(); }
            };
            module = new L2Module(db, clock, TestModule.settings(), catalog, backend, null);
            groups = new WelinkGroupAccess(db, clock, module.directory());
            admission = new AdmissionService(clock, TestModule.settings(), module.entries(), module.directory(), module.requests(), module.submit());
        }

        void seed() {
            module.entries().save(entry, "assistant");
            module.directory().bindIdentity(entry.entryRef(), 1, "USER", "A", "owner");
            groups.connect(entry, "room", "A", groups.challenge(entry, "owner", "A").path("code").asText());
            String group = groupRef();
            groups.observeAudience(entry, new WeLinkGroupAudience("room", 1, Set.of("A", "B", "C"), clock.instant().plusSeconds(7200)));
            groups.confirmDisclosure(entry, group, "owner", "folder", 1, 1);
            invite("B", "b-w3", "member-b", false);
            var plan = groups.beginSessionChange(entry, group, "owner", "create", 0);
            groups.finishSessionChange(entry, group, "owner", "create", plan, new SessionCreation.Created(
                new SessionSummary("group-target", "Group", null, true, null, new SessionWorkspace("folder", "Folder")),
                new TargetOwnership("group-target", "owner", "resource", 1, 1, clock.instant().plusSeconds(7200))));
        }

        void invite(String account, String subject, String principal, boolean approves) {
            String token = groups.invite(entry, groupRef(), "owner", account, subject, principal, true, approves).path("invitation").asText();
            groups.confirmMember(entry, "room", account, groups.redeem(token, subject).path("confirmationCode").asText());
        }

        String groupRef() {
            return groups.list(entry, "owner").path("groups").get(0).path("groupRef").asText();
        }

        ChannelResponse message(String account, String id) {
            return submit(account, id, new ChannelOperation.InputSubmit(null, ChannelOperation.Interpretation.LITERAL,
                List.of(new ContentPart.Text("text", id)), null), new VerifiedIngress.WeLinkRun("run-" + id, "tool-room", "message-" + id));
        }

        ChannelResponse answer(String account, String id, RequestRepository.InteractionRow item, InteractionResponse response) {
            return submit(account, id, new ChannelOperation.InteractionRespond(
                new InteractionRespondPayload(item.interactionRef(), item.revision(), response)), null);
        }

        private ChannelResponse submit(String account, String id, ChannelOperation operation, VerifiedIngress.WeLinkRun run) {
            var resolved = admission.resolve(entry, new VerifiedIngress(id, "assistant",
                new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, account),
                new VerifiedIngress.ExternalScope("welink-group", "room"),
                new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.SHARED, "group:room", Json.obj().put("imGroupId", "room")),
                null, null, run));
            return admission.submit(entry, resolved.admissionRef(), new IngressRequest("1", id, resolved.identity(), resolved.routing(), operation));
        }

        RequestRepository.InteractionRow interaction(String id, InteractionPrompt prompt) {
            return module.requests().ensureInteraction(TENANT, WORKSPACE, "group-target", null, "flow-" + id,
                id, 3, Json.write(ContentJson.encode(prompt)), clock.instant().plusSeconds(600),
                AdmissionService.externalScopeRef(entry, "welink-group", "room", ""), null, "packet-" + id);
        }

        void finish(ChannelResponse.Accepted operation) {
            var repo = module.requests();
            var inbox = repo.inboxByOperation(operation.operationRef());
            var task = repo.ensureTask(TENANT, WORKSPACE, "group-target", inbox.flowId(), inbox.operationRef(), "task-" + inbox.requestId());
            assertTrue(repo.updateTaskStatus(task.taskRef(), TaskStatus.COMPLETED, 1));
        }

        OperationStatus status(String operation) {
            return module.requests().inboxByOperation(operation).status();
        }

        void await(String operation, OperationStatus expected) throws InterruptedException {
            for (int i = 0; i < 200 && status(operation) != expected; i++) Thread.sleep(15);
            assertEquals(expected, status(operation));
        }

        void tickUntil(String operation, OperationStatus expected) throws InterruptedException {
            for (int i = 0; i < 20 && status(operation) != expected; i++) {
                module.tick();
                Thread.sleep(20);
            }
            assertEquals(expected, status(operation));
        }

        @Override public void close() {
            module.close();
            db.close();
        }
    }
}
