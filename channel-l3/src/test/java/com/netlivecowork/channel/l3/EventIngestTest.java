package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.EventSource;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.json.PacketJson;
import com.netlivecowork.channel.infra.Db;
import java.nio.file.Path;
import java.time.Clock;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 事件接入：来源验证、直写 L2 单事务接管、去重、冲突隔离与关联解析（INV-29～32、66）。 */
class EventIngestTest {

    @TempDir
    Path tempDir;

    @Test
    void validEventIsAcceptedAndForwardedDirectlyToIntake() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(202, "{\"status\":\"accepted\"}"));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, TestFixtures.SERVICE, "sink-token");
            String requestKey = submitAndReadRequestKey(module, db, "op-e1");

            IngestResult result = module.events().ingest(TestFixtures.SINK, "sink-token",
                TestFixtures.agentEvent("evt-1", requestKey, "answer"));

            assertTrue(result.accepted());
            assertEquals("evt-1", result.eventId());
            assertEquals(1, intake.received().size());
            var verified = intake.received().get(0);
            assertEquals(TestFixtures.SERVICE + "/" + TestFixtures.SESSION + "/1",
                verified.source().resourceRef());
            assertNull(verified.taskRef());
            assertEquals(TestFixtures.TARGET, verified.targetRef());
            assertEquals("op-e1", verified.operationRef());
            assertEquals("evt-1", verified.source().sourceEventId());
        }
    }

    @Test
    void duplicateIdenticalEventIsIdempotent() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(202, "{\"status\":\"accepted\"}"));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, TestFixtures.SERVICE, "sink-token");
            String body = TestFixtures.agentEvent("evt-2", null, "answer");

            assertTrue(module.events().ingest(TestFixtures.SINK, "sink-token", body).accepted());
            assertTrue(module.events().ingest(TestFixtures.SINK, "sink-token", body).accepted());

            assertEquals(1, intake.received().size());
        }
    }

    @Test
    void duplicateWithDifferentContentIsConflictAndNotOverwritten() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(202, "{\"status\":\"accepted\"}"));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, TestFixtures.SERVICE, "sink-token");

            assertTrue(module.events().ingest(TestFixtures.SINK, "sink-token",
                TestFixtures.agentEvent("evt-3", null, "first")).accepted());
            IngestResult conflict = module.events().ingest(TestFixtures.SINK, "sink-token",
                TestFixtures.agentEvent("evt-3", null, "changed"));

            assertFalse(conflict.accepted());
            assertEquals(ChannelErrorCode.REQUEST_CONFLICT.name(), conflict.error().code());
            assertEquals(1, intake.received().size());
            assertTrue(Json.write(PacketJson.enc(intake.received().get(0))).contains("first"));
        }
    }

    @Test
    void intakeFailureIsPropagatedWithoutFalseAcknowledgement() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        intake.accepting = false;
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.status(202));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, TestFixtures.SERVICE, "sink-token");

            IngestResult failed = module.events().ingest(TestFixtures.SINK, "sink-token",
                TestFixtures.agentEvent("evt-fail", null, "answer"));

            assertFalse(failed.accepted());
            assertEquals(ChannelErrorCode.UNAVAILABLE.name(), failed.error().code());
            assertTrue(intake.received().isEmpty());
        }
    }

    @Test
    void unknownSinkAndWrongTokenAreRejected() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.status(202));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, TestFixtures.SERVICE, "sink-token");
            String body = TestFixtures.agentEvent("evt-4", null, "answer");

            IngestResult unknownSink = module.events().ingest("sink-other", "sink-token", body);
            assertFalse(unknownSink.accepted());
            assertEquals(ChannelErrorCode.AUTH_REQUIRED.name(), unknownSink.error().code());

            IngestResult badToken = module.events().ingest(TestFixtures.SINK, "wrong-token", body);
            assertFalse(badToken.accepted());
            assertEquals(ChannelErrorCode.AUTH_REQUIRED.name(), badToken.error().code());
            assertTrue(intake.received().isEmpty());
        }
    }

    @Test
    void unregisteredSessionIsDenied() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.status(202));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, "service-other", "sink-token");

            IngestResult result = module.events().ingest(TestFixtures.SINK, "sink-token",
                TestFixtures.agentEvent("evt-5", null, "answer"));

            assertFalse(result.accepted());
            assertEquals(ChannelErrorCode.PERMISSION_DENIED.name(), result.error().code());
            assertTrue(intake.received().isEmpty());
        }
    }

    @Test
    void malformedEventIsRejectedAsInvalidArgument() throws Exception {
        Db db = TestFixtures.db(tempDir);
        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.status(202));
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, backend.baseUrl());
            module.events().registerSink(TestFixtures.SINK, TestFixtures.SERVICE, "sink-token");

            IngestResult unknownField = module.events().ingest(TestFixtures.SINK, "sink-token",
                "{\"version\":\"1\",\"eventId\":\"evt-6\",\"type\":\"message.ready\","
                    + "\"occurredAt\":\"2026-10-27T10:00:00Z\",\"resource\":{\"sessionId\":\"session-1\"},"
                    + "\"payload\":{\"content\":[{\"partId\":\"p1\",\"type\":\"text\",\"text\":\"x\","
                    + "\"format\":\"plain\"}],\"backendMessageId\":\"m-1\"},\"extra\":true}");

            assertFalse(unknownField.accepted());
            assertEquals(ChannelErrorCode.INVALID_ARGUMENT.name(), unknownField.error().code());
            assertTrue(intake.received().isEmpty());
        }
    }

    private static String submitAndReadRequestKey(L3Module module, Db db, String operationRef) throws Exception {
        module.access().submitCommand(TestFixtures.submit(operationRef, "hello"), TestFixtures.call())
            .toCompletableFuture().get();
        String requestKey = TestFixtures.scalar(db, "SELECT request_key FROM dispatches WHERE operation_ref=?",
            operationRef);
        assertNotNull(requestKey);
        return requestKey;
    }

    @Test
    void pendingLiteCreationKeepsFirstEventUntilRecovery() {
        var intake = new TestFixtures.RecordingIntake();
        try (Db db = TestFixtures.db(tempDir);
             L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            TestFixtures.seed(module, "http://localhost");
            var target = module.registry().target(TestFixtures.TARGET);
            db.update("""
                INSERT INTO backend_session_creations(request_key,service_ref,workspace_id,workspace_ref,
                    digest,resource_epoch,protocol_mode) VALUES(?,?,'ws','ws','digest',?,?)
                """, "original-key", target.serviceRef(), target.resourceEpoch(), L3LiteClient.MODE_LITE_V2);
            var event = PacketJson.decAgentEvent(TestFixtures.agentEvent("first-event", "original-key", "reply"));

            var pending = module.events().ingestPaginatedEvent(target, event, "d:1", false);
            assertFalse(pending.accepted());
            assertEquals(ChannelErrorCode.UNAVAILABLE.name(), pending.error().code());
            assertEquals("d:0", module.cursors().load(target.serviceRef(), target.sessionId(), target.resourceEpoch()).committedCursor());
            assertTrue(intake.received().isEmpty());

            db.update("UPDATE backend_session_creations SET target_ref=?, operation_ref=? WHERE request_key=?",
                target.targetRef(), "original-operation", "original-key");
            var recovered = module.events().verifyPulledEvent(target, event);
            assertTrue(module.events().ingestPaginatedEvent(target, event, "d:1", false).accepted());
            assertEquals("d:1", module.cursors().load(target.serviceRef(), target.sessionId(), target.resourceEpoch()).committedCursor());
            assertEquals(1, intake.received().size());
            assertEquals("original-operation", intake.received().getFirst().operationRef());
            assertEquals(recovered, intake.received().getFirst());
        }
    }

    @Test
    void rejectedLegacyEventDoesNotStarveTheNextEvent() {
        var intake = new TestFixtures.RecordingIntake();
        try (Db db = TestFixtures.db(tempDir);
             L3Module module = new L3Module(db, Clock.fixed(TestFixtures.NOW, java.time.ZoneOffset.UTC), TestFixtures.settings(), intake)) {
            db.ddl("""
                CREATE TABLE backend_events(backend_event_ref TEXT PRIMARY KEY, verified_json TEXT, forward_status TEXT,
                    next_attempt_at INTEGER, acked_at TEXT, updated_at INTEGER)
                """);
            for (int i = 1; i <= 2; i++) {
                String id = "event-" + i;
                var event = PacketJson.decAgentEvent(TestFixtures.agentEvent(id, null, "reply"));
                var verified = new VerifiedBackendEvent(id, new EventSource("svc/session/1", id), null,
                    TestFixtures.TARGET, null, event.eventType(), event.occurredAt(), event.order(), event.payload());
                db.update("INSERT INTO backend_events VALUES(?,?,'pending',?,NULL,?)",
                    id, Json.write(PacketJson.enc(verified)), (long) i, (long) i);
            }
            intake.accepting = false;
            assertEquals(0, module.forwardOnce(1));
            assertEquals(1, intake.attempts);
            intake.accepting = true;
            assertEquals(1, module.forwardOnce(1));
            assertEquals("event-2", intake.received().getFirst().backendEventRef());
            assertEquals(1, module.forwardOnce(1));
            assertEquals("event-1", intake.received().getLast().backendEventRef());
        }
    }

    @Test
    void legacyL3DatabaseMigratesDispatchBindingsAndDrainsPendingBackendEvents() throws Exception {
        Db db = TestFixtures.db(tempDir);
        // Simulate pre-71afc9f legacy dispatches, backend_request_bindings, and un-acked backend_events
        db.ddl(
            "CREATE TABLE dispatches(operation_ref TEXT PRIMARY KEY,packet_id TEXT,command_type TEXT,target_ref TEXT,service_ref TEXT,session_id TEXT,resource_epoch INTEGER,request_key TEXT,payload_digest TEXT,phase TEXT,attempts INTEGER,owner TEXT,lease_until TEXT,receipt TEXT,last_error TEXT,created_at TEXT,updated_at TEXT)",
            "CREATE TABLE backend_request_bindings(operation_ref TEXT PRIMARY KEY,tenant_ref TEXT,workspace_ref TEXT,principal_ref TEXT,request_digest TEXT,sink_ref TEXT,backend_id TEXT,client_id TEXT,accepted_receipt TEXT,sink_revision INTEGER,interaction_ref TEXT)",
            "CREATE TABLE backend_events(backend_event_ref TEXT PRIMARY KEY,resource_ref TEXT,source_event_id TEXT,target_ref TEXT,operation_ref TEXT,request_key TEXT,event_type TEXT,occurred_at TEXT,content_digest TEXT,verified_json TEXT,forward_status TEXT,attempts INTEGER,next_attempt_at INTEGER,lease_until INTEGER,owner TEXT,last_error TEXT,received_at TEXT,acked_at TEXT,updated_at INTEGER)"
        );
        db.update("INSERT INTO dispatches VALUES('op-old','p1','INPUT_SUBMIT','target-1','svc-1','session-1',1,'rk-1','pd-1','SENT_UNKNOWN',1,NULL,NULL,NULL,NULL,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')");
        db.update("INSERT INTO backend_request_bindings VALUES('op-old','t1','w1','alice','rd-1','sink-1','b1','c1','{}',2,NULL)");
        var legacyVerified = new com.netlivecowork.channel.contract.VerifiedBackendEvent(
            "backend-event-old", new com.netlivecowork.channel.contract.EventSource("svc-1/session-1/1", "evt-legacy"),
            "op-old", "target-1", null, com.netlivecowork.channel.contract.EventType.MESSAGE_READY,
            java.time.Instant.parse("2026-10-27T10:00:00Z"), null,
            new com.netlivecowork.channel.contract.AgentEventPayload.MessageReady(
                java.util.List.of(new com.netlivecowork.channel.contract.NormalizedContentPart.Text("p1", "legacy", com.netlivecowork.channel.contract.ContentPart.Text.Format.PLAIN)),
                "m-legacy", null));
        db.update("INSERT INTO backend_events VALUES('backend-event-old','svc-1/session-1/1','evt-legacy','target-1','op-old','rk-1','message.ready','2026-10-27T10:00:00Z','cd-1',?,'pending',0,0,NULL,NULL,NULL,'2026-10-27T10:00:00Z',NULL,0)",
            Json.write(PacketJson.enc(legacyVerified)));

        TestFixtures.RecordingIntake intake = new TestFixtures.RecordingIntake();
        try (L3Module module = new L3Module(db, Clock.systemUTC(), TestFixtures.settings(), intake)) {
            assertEquals("rd-1", TestFixtures.scalar(db, "SELECT request_digest FROM dispatches WHERE operation_ref='op-old'"));
            assertEquals(1, module.forwardOnce(10));
            assertEquals(1, intake.received().size());
            assertEquals("evt-legacy", intake.received().get(0).source().sourceEventId());
            assertEquals("acked", TestFixtures.scalar(db, "SELECT forward_status FROM backend_events WHERE backend_event_ref='backend-event-old'"));
        }
    }
}
