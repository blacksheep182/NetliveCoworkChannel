package com.netlivecowork.channel.l2;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.AgentEventPayload;
import com.netlivecowork.channel.contract.BackendInteraction;
import com.netlivecowork.channel.contract.ChannelOperation;
import com.netlivecowork.channel.contract.ChannelResponse;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.EventOrder;
import com.netlivecowork.channel.contract.EventSource;
import com.netlivecowork.channel.contract.EventType;
import com.netlivecowork.channel.contract.IngressRequest;
import com.netlivecowork.channel.contract.IngressResolution;
import com.netlivecowork.channel.contract.InteractionPrompt;
import com.netlivecowork.channel.contract.NormalizedContentPart;
import com.netlivecowork.channel.contract.OperationResult;
import com.netlivecowork.channel.contract.TargetOwnership;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.VerifiedIngress;
import com.netlivecowork.channel.contract.json.Json;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class OwnershipRefreshRegressionTest {

    private static IngressResolution resolveAlice(TestModule test) {
        return test.module.ingress(TestModule.ENTRY).resolve(new VerifiedIngress(
            "resolve-alice", "acct-1",
            new VerifiedIngress.Subject(VerifiedIngress.SubjectKind.USER, "alice"),
            new VerifiedIngress.ExternalScope("dm", "dm-alice"),
            new VerifiedIngress.ExternalReplyTarget(VerifiedIngress.Audience.PERSONAL, "alice",
                Json.obj().put("conversation", "alice")),
            "event", null)).toCompletableFuture().join();
    }

    private static ChannelResponse submitOp(TestModule test, IngressResolution res, String reqId, ChannelOperation op) {
        return test.module.ingress(TestModule.ENTRY).submit(res.admissionRef(),
            new IngressRequest("1", reqId, res.identity(), res.routing(), op)).toCompletableFuture().join();
    }

    @Test
    void firstUnverifiedTargetIsRetriedAfterBackendRecovers() {
        TestModule test = new TestModule(false);
        try {
            test.module.management().syncTargets(); // Backend has no facts yet.
            assertNull(test.module.directory().targetOwner("target-1"));
            assertTrue(test.module.directory().ownershipRefreshDue(TestModule.TENANT, TestModule.WORKSPACE,
                test.clock.instant().plusSeconds(10)));
            assertFalse(test.module.grants().canAct(TestModule.TENANT, TestModule.WORKSPACE, "owner-1", "target-1", "input.submit"));
            test.backend.ownerships.add(new TargetOwnership("target-1", "owner-1", "evidence-1", 1, 1,
                test.clock.instant().plusSeconds(30)));
            test.module.tick();
            assertEquals("owner-1", test.module.directory().targetOwner("target-1"));
            assertTrue(test.module.grants().canAct(TestModule.TENANT, TestModule.WORKSPACE, "owner-1", "target-1", "input.submit"));
            assertFalse(test.module.directory().ownershipRefreshDue(TestModule.TENANT, TestModule.WORKSPACE,
                test.clock.instant().plusSeconds(10)));
        } finally {
            test.module.close();
            test.db.close();
        }
    }

    @Test
    void idleExpiredTargetsDoNotTriggerBackgroundPolling() {
        TestModule test = new TestModule(false);
        try {
            test.module.management().syncTargets();
            test.module.directory().applyOwnership("target-1", TestModule.TENANT, TestModule.WORKSPACE,
                "owner-1", 1, 1, test.clock.instant().plusSeconds(30));
            test.clock.advanceMillis(60_000); // Past expiry, target is completely idle.
            int before = test.backend.ownershipCalls.get();
            test.module.tick();
            test.clock.advanceMillis(10_000);
            test.module.tick();
            assertEquals(before, test.backend.ownershipCalls.get(),
                "Idle expired historical targets must not be polled by OwnershipRefreshPump");
        } finally {
            test.module.close();
            test.db.close();
        }
    }

    @Test
    void onDemandRefreshRestoresExpiredTargetForNavigationSubmitAndOutboxDelivery() {
        TestModule test = new TestModule(true);
        try {
            test.createEntry();
            var resolved = resolveAlice(test);
            String caller = resolved.identity().callerRef();

            // Expire target-1 ownership evidence (simulating the 30s TTL expiry bug).
            test.db.update("UPDATE l2_targets SET resource_epoch=1, evidence_revision=1, evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(60).toString());
            assertFalse(test.module.grants().canAct(TestModule.TENANT, TestModule.WORKSPACE, caller, "target-1", "target.read"));

            // Backend now holds fresh ownership facts for target-1.
            test.backend.ownerships.clear();
            test.backend.ownerships.add(new TargetOwnership("target-1", caller, "ev-fresh-1", 1, 1,
                test.clock.instant().plusSeconds(180)));

            // 1. /list triggers on-demand refresh and returns target-1 instead of empty.
            var listResp = submitOp(test, resolved, "req-list-1", new ChannelOperation.SessionList(null, null));
            var listCompleted = assertInstanceOf(ChannelResponse.Completed.class, listResp, listResp.toString());
            var sessionList = assertInstanceOf(OperationResult.SessionList.class, listCompleted.result());
            assertEquals(1, sessionList.items().size());
            assertEquals("target-1", sessionList.items().getFirst().targetRef());

            // 2. Expire again before /use + input.submit: single-target on-demand refresh restores both.
            test.db.update("UPDATE l2_targets SET evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(5).toString());
            var selectResp = submitOp(test, resolved, "req-use-1", new ChannelOperation.SessionSelect("target-1", 0));
            assertInstanceOf(ChannelResponse.Completed.class, selectResp, selectResp.toString());
            assertTrue(test.backend.ownershipTargetScopes.contains(Set.of("target-1")));

            test.db.update("UPDATE l2_targets SET evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(5).toString());
            var submitResp = submitOp(test, resolved, "req-msg-1",
                new ChannelOperation.InputSubmit(null, ChannelOperation.Interpretation.LITERAL,
                    List.of(new ContentPart.Text("p1", "hello")), null));
            var accepted = assertInstanceOf(ChannelResponse.Accepted.class, submitResp, submitResp.toString());
            assertTrue(test.tickUntil(() -> test.backend.submitCalls.get() == 1));

            // 3. Reply arrives AFTER ownership expired again: OutboxService must refresh on-demand and deliver (NOT PAUSED).
            test.db.update("UPDATE l2_targets SET evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(5).toString());
            test.backend.ownerships.clear();
            test.backend.ownerships.add(new TargetOwnership("target-1", caller, "ev-fresh-2", 1, 1,
                test.clock.instant().plusSeconds(180)));

            var ack = test.module.intake().receiveEvent(new VerifiedBackendEvent(
                "be-1", new EventSource("res-1", "src-evt-1"), accepted.operationRef(), "target-1", null,
                EventType.MESSAGE_READY, test.clock.instant(), new EventOrder("stream-1", 1),
                new AgentEventPayload.MessageReady(
                    List.of(new NormalizedContentPart.Text("p1", "backend reply", ContentPart.Text.Format.PLAIN)),
                    "bm-1", null))
            ).toCompletableFuture().join();
            assertTrue(ack.accepted());

            assertTrue(test.tickUntil(() -> test.adapter.deliveries.size() == 1),
                "Outbox delivery should succeed via on-demand ownership refresh instead of pausing");
        } finally {
            test.module.close();
            test.db.close();
        }
    }

    @Test
    void revokedOrUnavailableTargetRemainsBlockedOnDemand() {
        TestModule test = new TestModule(true);
        try {
            test.createEntry();
            var resolved = resolveAlice(test);

            // Expire target-1 and leave backend ownership empty (simulating revoked/offline host).
            test.db.update("UPDATE l2_targets SET evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(5).toString());
            test.backend.ownerships.clear();

            var resp = submitOp(test, resolved, "req-use-denied", new ChannelOperation.SessionSelect("target-1", 0));
            var rejected = assertInstanceOf(ChannelResponse.Rejected.class, resp, resp.toString());
            assertEquals("PERMISSION_DENIED", rejected.error().code());
        } finally {
            test.module.close();
            test.db.close();
        }
    }

    @Test
    void approveCommandAndLookupRefreshExpiredTargetOnDemand() {
        TestModule test = new TestModule(true);
        try {
            test.createEntry();
            var resolved = resolveAlice(test);
            String caller = resolved.identity().callerRef();

            // Select target-1 and submit an initial message so a reply relation + pending interaction exist.
            assertInstanceOf(ChannelResponse.Completed.class,
                submitOp(test, resolved, "req-use", new ChannelOperation.SessionSelect("target-1", 0)));
            var accepted = assertInstanceOf(ChannelResponse.Accepted.class,
                submitOp(test, resolved, "req-start", new ChannelOperation.InputSubmit(null,
                    ChannelOperation.Interpretation.LITERAL, List.of(new ContentPart.Text("p1", "run tool")), null)));
            assertTrue(test.tickUntil(() -> test.backend.submitCalls.get() == 1));

            var interaction = new BackendInteraction("bi-1", 1L, test.clock.instant().plusSeconds(600),
                new InteractionPrompt.Approval(List.of(new ContentPart.Text("p1", "Allow shell?")),
                    new InteractionPrompt.Approval.Operation("shell", Json.obj().put("cmd", "ls"), null), null));
            assertTrue(test.module.intake().receiveEvent(new VerifiedBackendEvent(
                "be-int-1", new EventSource("res-1", "src-int-1"), accepted.operationRef(), "target-1", null,
                EventType.INTERACTION_REQUIRED, test.clock.instant(), new EventOrder("stream-1", 1),
                new AgentEventPayload.InteractionRequired(interaction))).toCompletableFuture().join().accepted());

            // Expire target-1 (>180s idle before user taps /approve) and provide fresh ownership from backend.
            test.db.update("UPDATE l2_targets SET resource_epoch=1, evidence_revision=1, evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(60).toString());
            test.backend.ownerships.clear();
            test.backend.ownerships.add(new TargetOwnership("target-1", caller, "ev-approve", 1, 1,
                test.clock.instant().plusSeconds(180)));

            // 1. /approve (COMMAND_AWARE) passes CommandInterpreter.selectInteraction via on-demand refresh.
            var approveResp = submitOp(test, resolved, "req-approve",
                new ChannelOperation.InputSubmit(null, ChannelOperation.Interpretation.COMMAND_AWARE,
                    List.of(new ContentPart.Text("p1", "/approve")), null));
            assertInstanceOf(ChannelResponse.Accepted.class, approveResp, approveResp.toString());

            // 2. Expire again and verify idempotent lookup/replay of req-use refreshes on-demand instead of rejecting.
            test.db.update("UPDATE l2_targets SET evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(60).toString());
            var lookedUp = test.module.ingress(TestModule.ENTRY)
                .lookup(resolved.admissionRef(), "req-use").toCompletableFuture().join();
            assertInstanceOf(ChannelResponse.Completed.class, lookedUp, lookedUp.toString());
        } finally {
            test.module.close();
            test.db.close();
        }
    }

    @Test
    void failedRefreshEntersShortCooldownAndRetriesAfterCooldownExpires() {
        TestModule test = new TestModule(true);
        try {
            test.createEntry();
            var resolved = resolveAlice(test);
            String caller = resolved.identity().callerRef();

            test.db.update("UPDATE l2_targets SET resource_epoch=1, evidence_revision=1, evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(30).toString());
            test.backend.ownerships.clear();

            int before = test.backend.ownershipCalls.get();
            assertEquals(0, test.module.grants().refreshOwnershipIfDue(
                TestModule.TENANT, TestModule.WORKSPACE, caller, List.of("target-1")));
            assertEquals(before + 1, test.backend.ownershipCalls.get());

            // Within 2s cooldown, repeated attempts by the same principal short-circuit with 0 backend calls.
            test.clock.advanceMillis(1_000);
            assertEquals(0, test.module.grants().refreshOwnershipIfDue(
                TestModule.TENANT, TestModule.WORKSPACE, caller, List.of("target-1")));
            assertEquals(before + 1, test.backend.ownershipCalls.get(),
                "Repeated refresh for a recently failed target must be short-circuited during cooldown");

            // Another principal's failed attempt must NOT cool down the real owner (principal-isolated cooldown).
            test.backend.ownerships.add(new TargetOwnership("target-1", "other-owner", "ev-other", 1, 1,
                test.clock.instant().plusSeconds(180)));
            assertEquals(1, test.module.grants().refreshOwnershipIfDue(
                TestModule.TENANT, TestModule.WORKSPACE, "other-owner", List.of("target-1")));
            assertEquals(before + 2, test.backend.ownershipCalls.get(),
                "Failure cooldown must be isolated per principal so one caller cannot DoS another");

            // Expire again, advance past 2s cooldown, and verify the original caller retries and succeeds.
            test.db.update("UPDATE l2_targets SET resource_epoch=1, evidence_revision=1, evidence_valid_until=? WHERE target_ref='target-1'",
                test.clock.instant().minusSeconds(30).toString());
            test.clock.advanceMillis(2_000);
            test.backend.ownerships.clear();
            test.backend.ownerships.add(new TargetOwnership("target-1", caller, "ev-recovered", 1, 2,
                test.clock.instant().plusSeconds(180)));
            assertEquals(1, test.module.grants().refreshOwnershipIfDue(
                TestModule.TENANT, TestModule.WORKSPACE, caller, List.of("target-1")));
            assertEquals(before + 3, test.backend.ownershipCalls.get());
        } finally {
            test.module.close();
            test.db.close();
        }
    }
}
