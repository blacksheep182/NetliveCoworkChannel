package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.netlivecowork.channel.contract.ChannelErrorCode;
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
}
