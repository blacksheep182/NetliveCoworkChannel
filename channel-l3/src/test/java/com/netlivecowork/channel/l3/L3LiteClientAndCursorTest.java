package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.port.ApplicationIntakePort;
import com.netlivecowork.channel.infra.Db;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class L3LiteClientAndCursorTest {

    @Test
    void acknowledgedFilteredPageResumesFromItsScannedTail() throws Exception {
        var intake = new TestFixtures.RecordingIntake();
        try (var db = Db.memory(); var host = new TestBackend(call -> {
            if (call.query().contains("after=d:5")) return TestBackend.Response.json(200, """
                {"session_id":"session-1","resource_epoch":1,"next_cursor":"d:5","has_more":false,"events":[]}
                """);
            return TestBackend.Response.json(200, """
                {"session_id":"session-1","resource_epoch":1,"next_cursor":"d:5","has_more":false,"events":[
                 {"version":"1","eventId":"first","type":"message.ready","occurredAt":"2026-12-01T00:00:01Z",
                  "resource":{"sessionId":"session-1","taskId":"task-1"},"cursor":"d:1",
                  "payload":{"backendMessageId":"m","revision":1,
                             "content":[{"partId":"p","type":"text","text":"hello","format":"plain"}]}}]}
                """);
        }); var module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, host.baseUrl());
            var service = module.registry().service(TestFixtures.SERVICE);
            var target = module.registry().target(TestFixtures.TARGET);
            intake.accepting = false;
            assertThrows(ChannelContractException.class, () -> module.lite().pullEventsPage(service, target, 50, true));
            assertEquals("d:0", module.cursors().load(service.serviceRef(), target.sessionId(), 1).committedCursor());

            intake.accepting = true;
            assertEquals("d:5", module.lite().pullEventsPage(service, target, 50, true).nextCursor());
            assertEquals("d:5", module.cursors().load(service.serviceRef(), target.sessionId(), 1).committedCursor());
            assertEquals(0, module.lite().pullEventsPage(service, target, 50, true).ingestedCount());
            assertTrue(host.lastCall().query().contains("after=d:5"));
            assertEquals(1, intake.received().size());
        }
    }

    @Test
    void cursorAdvanceGapCalibrationReceiptLookupAndProtocolSwitch(@TempDir Path tempDir) throws Exception {
        try (Db db = TestFixtures.db(tempDir)) {
            L3Schema.apply(db);
            Clock clock = Clock.systemUTC();
            BackendRegistry registry = new BackendRegistry(db, clock);
            BackendService svc = new BackendService("svc-1", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Local", "http://127.0.0.1:8765", AccessType.LOCAL, "cred-1", true);
            registry.upsertService(svc);
            TargetRegistration tgt = new TargetRegistration("tgt-1", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "user-1", "svc-1", "ses-1", 3L, "Demo", null, List.of("session.read"),
                TargetSummary.Availability.ONLINE, 1L, true);
            registry.upsertTarget(tgt);

            DispatchStore dispatches = new DispatchStore(db, clock);
            List<VerifiedBackendEvent> received = new ArrayList<>();
            ApplicationIntakePort intake = new ApplicationIntakePort() {
                @Override
                public CompletionStage<IntakeAck> receiveEvent(VerifiedBackendEvent event) {
                    received.add(event);
                    return CompletableFuture.completedFuture(IntakeAck.ok());
                }
                @Override
                public CompletionStage<IntakeAck> receiveReceipt(ReceiptPacket receipt) {
                    return CompletableFuture.completedFuture(IntakeAck.ok());
                }
            };
            EventIngestService ingest = new EventIngestService(db, TestFixtures.settings(), registry, dispatches, intake);
            BackendIdentityResolver identities = TestFixtures.identities();

            final boolean[] expireCursor = {false};
            BackendTransport transport = new BackendTransport() {
                @Override
                public PythonBackendClient.Reply exchange(BackendService s, String method, String path, String body, Map<String, String> headers) {
                    if (path.equals("/api/v1/channel/v1/capabilities")) {
                        return new PythonBackendClient.Reply(200, """
                            {"protocol_version":"2","profile":"personal-text-lite-v2","deployment_mode":"local-single-user",
                             "backend_id":"%s","operations":{"session_read":true,"session_create":true,
                             "message_submit":true,"interaction_response":true,"session_resume":false,
                             "events_paginated":true,"receipts_lookup":true}}""".formatted(TestBackend.BACKEND_ID), null);
                    }
                    if (path.equals("/api/v1/channel/v1/sessions/ses-1")) {
                        return new PythonBackendClient.Reply(200, """
                            {"backend_id":"%s","tenant_id":"%s","workspace_id":"%s","session_id":"ses-1",
                             "resource_epoch":3,"owner":{"subject_issuer":"w3","subject":"user-1"},"revision":5,"status":"idle"}"""
                            .formatted(TestBackend.BACKEND_ID, TestFixtures.TENANT, TestFixtures.WORKSPACE), null);
                    }
                    if (path.startsWith("/api/v1/channel/v1/receipts/req-unknown")) {
                        return new PythonBackendClient.Reply(200, """
                            {"request_key":"req-unknown","status":"unknown","action":"message.submit","resource_epoch":3}""", null);
                    }
                    if (path.startsWith("/api/v1/channel/v1/receipts/req-ok")) {
                        return new PythonBackendClient.Reply(200, """
                            {"request_key":"req-ok","status":"accepted","action":"message.submit","session_id":"ses-1","resource_epoch":3}""", null);
                    }
                    if (path.startsWith("/api/v1/channel/v1/sessions/ses-1/events")) {
                        if (expireCursor[0]) {
                            return new PythonBackendClient.Reply(410, """
                                {"error":{"code":"CURSOR_EXPIRED","message":"Cursor expired"}}""", null);
                        }
                        return new PythonBackendClient.Reply(200, """
                            {"session_id":"ses-1","resource_epoch":3,"next_cursor":"d:12","has_more":false,"events":[
                              {"version":"1","eventId":"ev-1","type":"message.ready","occurredAt":"2026-12-01T00:00:01Z",
                               "resource":{"sessionId":"ses-1","taskId":"task-1"},
                               "correlation":{"requestKey":"req-unmatched"},
                               "payload":{"backendMessageId":"m-1","revision":1,"content":[{"partId":"text","type":"text","text":"Hello","format":"plain"}]},
                               "cursor":"d:12"}
                            ]}""", null);
                    }
                    return new PythonBackendClient.Reply(404, "{}", null);
                }
                @Override
                public FileReadResult readFile(BackendService s, String id, FileMetadata m) { return null; }
            };

            L3LiteClient lite = new L3LiteClient(db, transport, identities, ingest);

            // 1. Per-Host protocol switch & rollback
            assertEquals(L3LiteClient.MODE_V1, lite.protocolMode("svc-1"));
            lite.setProtocolMode("svc-1", L3LiteClient.MODE_LITE_V2);
            assertTrue(lite.isLiteEnabled("svc-1"));

            // 2. Capabilities negotiation keeps resume gated false
            var caps = lite.capabilities(svc);
            assertEquals("local-single-user", caps.deploymentMode());
            assertTrue(caps.messageSubmit());
            assertFalse(caps.sessionResume());

            // 3. Session detail carries /facts ownership/identity/epoch
            var detail = lite.sessionDetail(svc, tgt);
            assertEquals(TestBackend.BACKEND_ID, detail.backendId());
            assertEquals("user-1", detail.ownerSubject());
            assertEquals(3L, detail.resourceEpoch());

            // 4. Receipt lookup preserves unknown and returns accepted
            assertTrue(lite.lookupReceipt(svc, "req-unknown", "message.submit", "user-1", "ses-1", 3L).isUnknown());
            assertTrue(lite.lookupReceipt(svc, "req-ok", "message.submit", "user-1", "ses-1", 3L).isAccepted());

            // 5. Event pull without causal correlation or subscription advances cursor without broadcasting
            var pull1 = lite.pullEventsPage(svc, tgt, 50, false);
            assertFalse(pull1.cursorExpired());
            assertEquals("d:12", ingest.cursors().load("svc-1", "ses-1", 3L).committedCursor());
            assertEquals(0, received.size());

            // 6. Event pull with active subscription delivers event and keeps cursor monotonic
            lite.pullEventsPage(svc, tgt, 50, true);
            assertEquals(1, received.size());
            assertEquals("d:12", ingest.cursors().load("svc-1", "ses-1", 3L).committedCursor());

            // 7. CURSOR_EXPIRED records gap & enters calibration WITHOUT jumping cursor to head
            expireCursor[0] = true;
            var expired = lite.pullEventsPage(svc, tgt, 50, true);
            assertTrue(expired.cursorExpired());
            var state = ingest.cursors().load("svc-1", "ses-1", 3L);
            assertTrue(state.needsCalibration());
            assertEquals("d:12", state.committedCursor());

            // 8. Instant rollback to L3_V1
            lite.setProtocolMode("svc-1", L3LiteClient.MODE_V1);
            assertFalse(lite.isLiteEnabled("svc-1"));
        }
    }

    @Test
    void readCompletionEventsAcceptsWaitingReplyWithCompletionDetails() throws Exception {
        var intake = new TestFixtures.RecordingIntake();
        try (var db = Db.memory(); var host = new TestBackend(call -> TestBackend.Response.json(200, """
            {"session_id":"session-1","resource_epoch":1,"next_cursor":"d:9","has_more":false,"events":[
             {"version":"1","eventId":"cowork-task-wait-1","type":"task.waiting","occurredAt":"2026-12-17T00:00:01Z",
              "resource":{"sessionId":"session-1","taskId":"task-1"},"cursor":"d:9",
              "payload":{"revision":9,"reason":"interaction_required",
                         "completion":{"taskScope":"main","query":"重构登录页","result":"用 JWT 还是 Session？"}}}]}
            """)); var module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, host.baseUrl());
            var service = module.registry().service(TestFixtures.SERVICE);
            var target = module.registry().target(TestFixtures.TARGET);
            var page = module.lite().readCompletionEvents(service, target, "d:8");
            assertEquals("d:9", page.nextCursor());
            assertEquals(1, page.events().size());
            var ev = page.events().getFirst();
            assertEquals(EventType.TASK_WAITING, ev.type());
            var waiting = assertInstanceOf(AgentEventPayload.TaskWaiting.class, ev.payload());
            assertEquals("interaction_required", waiting.reason());
            assertNotNull(waiting.completion());
            assertEquals("main", waiting.completion().taskScope());
            assertEquals("用 JWT 还是 Session？", waiting.completion().result());
        }
    }
}
