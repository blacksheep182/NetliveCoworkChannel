package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.CommandOutcome;
import com.netlivecowork.channel.contract.CommandPacket;
import com.netlivecowork.channel.contract.CommandPayload;
import com.netlivecowork.channel.contract.CommandType;
import com.netlivecowork.channel.contract.DispatchStatus;
import com.netlivecowork.channel.contract.EventType;
import com.netlivecowork.channel.contract.InteractionResponse;
import com.netlivecowork.channel.contract.Layer;
import com.netlivecowork.channel.contract.OperationLookup;
import com.netlivecowork.channel.contract.OperationResult;
import com.netlivecowork.channel.contract.ReceiptPacket;
import com.netlivecowork.channel.contract.ReceiptPayload;
import com.netlivecowork.channel.contract.TrustedCall;
import com.netlivecowork.channel.infra.Db;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** 目标解析、派发记录、回执映射与人工交互语义。 */
class BackendDispatchTest {

    @TempDir
    Path tempDir;

    @Test void pendingLegacyLeaseAllowsRetryAfterDrain() throws Exception {
        try (var db=TestFixtures.db(tempDir);
             var backend=new TestBackend(call->TestBackend.Response.json(202,accepted(call)));
             var module=module(TestFixtures.settings(),backend,db)) {
            var store=new DispatchStore(db,Clock.systemUTC());
            var resolved=new TargetResolver.Resolved(module.registry().target(TestFixtures.TARGET),module.registry().service(TestFixtures.SERVICE));
            store.create(TestFixtures.submit("old-lease","first"),resolved);
            store.claim("old-lease","sender",Instant.now(),java.time.Duration.ofMinutes(1));
            backend.liteInteractions=true;
            var next=TestFixtures.submit("after-lease","next");
            var waiting=module.access().submitCommand(next,TestFixtures.call()).toCompletableFuture().join();
            assertEquals(DispatchStatus.NOT_SENT,waiting.status());
            assertNull(waiting.receipt());
            assertTrue(waiting.error().retryable());
            assertEquals(0,backend.callCount());
            db.update("UPDATE dispatches SET lease_until=NULL WHERE operation_ref=?", "old-lease");
            var sent=module.access().submitCommand(next,TestFixtures.call()).toCompletableFuture().join();
            assertEquals(DispatchStatus.AGENT_ACCEPTED,sent.status());
            assertEquals(1,backend.calls().stream().filter(c->"POST".equals(c.method())).count());
        }
    }

    @Test void modeChangeDuringAuthorizationDoesNotSendOrBindTheOldProtocol() throws Exception {
        try (Db db=TestFixtures.db(tempDir);
             TestBackend backend=new TestBackend(call -> TestBackend.Response.json(202, accepted(call)))) {
            var original=TestFixtures.identities();
            var identities=new BackendIdentityResolver() {
                public Registration registration(String ref) { return original.registration(ref); }
                public String principalRef(String ref,String issuer,String subject) { return original.principalRef(ref,issuer,subject); }
                public Delegation obtain(TrustedCall call,BackendCallBinding binding) {
                    db.update("UPDATE backend_services SET protocol_mode=? WHERE service_ref=?",L3LiteClient.MODE_LITE_V2,TestFixtures.SERVICE);
                    return original.obtain(call,binding);
                }
            };
            try (var module=new L3Module(db,Clock.systemUTC(),TestFixtures.settings(),new TestFixtures.RecordingIntake(),ServiceCredentialResolver.NOOP,identities)) {
                TestFixtures.seed(module,backend.baseUrl());
                var outcome=module.access().submitCommand(TestFixtures.submit("op-switch","hello"),TestFixtures.call()).toCompletableFuture().get();
                assertEquals(DispatchStatus.NOT_SENT,outcome.status());
                assertEquals(ChannelErrorCode.UNAVAILABLE,outcome.error().errorCode());
                assertEquals(0,backend.callCount());
                assertEquals("REGISTERED",db.queryOne("SELECT phase FROM dispatches WHERE operation_ref='op-switch' AND request_digest IS NULL",r->r.getString(1)));
            }
        }
    }

    @Test
    void historicalLiteMessageWithRegisteredSinkUsesItsReceiptWithoutResending() throws Exception {
        try (Db db=TestFixtures.db(tempDir); TestBackend backend=new TestBackend(call -> {
            if ("POST".equals(call.method())) return TestBackend.Response.status(503);
            String key=call.path().substring(call.path().lastIndexOf('/')+1);
            return TestBackend.Response.json(200, """
                {"request_key":"%s","status":"accepted","action":"message.submit","resource_epoch":1,
                 "principal":"user-1","session_id":"%s","receipt":{"request_id":"channel:%s",
                 "action":"message.submit","session_id":"%s","owner":"user-1","state":"accepted"}}
                """.formatted(key,TestFixtures.SESSION,key,TestFixtures.SESSION));
        }); var module=module(TestFixtures.settings(),backend,db)) {
            backend.liteInteractions=true;
            module.events().registerSink(TestFixtures.SINK,TestFixtures.SERVICE,"fixture");
            var submitted=module.access().submitCommand(TestFixtures.submit("op-history","hello"),TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.OUTCOME_UNKNOWN,submitted.status());
            assertEquals(1,db.update("UPDATE dispatches SET request_digest=substr(request_digest,6) WHERE operation_ref='op-history' AND request_digest LIKE 'lite:%'"));
            var recovered=module.access().lookupOperation("op-history",TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.AGENT_ACCEPTED,recovered.status());
            assertEquals(1L,backend.calls().stream().filter(c -> "POST".equals(c.method())).count());
        }
    }

    @Test
    void resumeUsesBoundBackendRequestAndPreservesItsReceipt() throws Exception {
        Db db=TestFixtures.db(tempDir);
        try(TestBackend backend=new TestBackend(call->{
                String key=com.netlivecowork.channel.contract.json.Json.text(
                    com.netlivecowork.channel.contract.json.Json.read(call.body()),"request_key");
                String digest=db.queryOne("SELECT request_digest FROM dispatches WHERE operation_ref=?",
                    rs->rs.getString(1),"op-resume");
                return TestBackend.Response.json(200,"{\"request_key\":\""+key+"\",\"status\":\"accepted\",\"request_digest\":\""+digest+"\"}");
             });L3Module module=module(TestFixtures.settings(),backend,db)) {
            var command=TestFixtures.command("op-resume",TestFixtures.TARGET,
                CommandType.SESSION_RESUME,new CommandPayload.SessionResume());
            var outcome=module.access().submitCommand(command,TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.AGENT_ACCEPTED,outcome.status());
            assertInstanceOf(OperationResult.SessionResume.class,
                ((ReceiptPayload.Completed)outcome.receipt().payload()).result());
            assertTrue(backend.lastCall().path().endsWith("/sessions/session-1/resume"));
            assertEquals(DispatchStatus.AGENT_ACCEPTED,module.access().lookupOperation("op-resume",TestFixtures.call())
                .toCompletableFuture().get().status());
            assertEquals(1,backend.callCount());
        }
    }

    @Test
    void unknownResumeIsQueriedByOriginalKeyWithoutResending() throws Exception {
        Db db=TestFixtures.db(tempDir);
        try(TestBackend backend=new TestBackend(call->{
                String key="resume-key";
                if("POST".equals(call.method()))
                    key=com.netlivecowork.channel.contract.json.Json.text(
                        com.netlivecowork.channel.contract.json.Json.read(call.body()),"request_key");
                if("GET".equals(call.method()))
                    key=call.path().substring(call.path().lastIndexOf('/')+1);
                String digest=db.queryOne("SELECT request_digest FROM dispatches WHERE operation_ref=?",
                    rs->rs.getString(1),"op-resume-unknown");
                String status="POST".equals(call.method())?"unknown":"accepted";
                return TestBackend.Response.json(200,"{\"request_key\":\""+key+"\",\"status\":\""+status
                    +"\",\"request_digest\":\""+digest+"\"}");
             });L3Module module=module(TestFixtures.settings(),backend,db)) {
            var command=TestFixtures.command("op-resume-unknown",TestFixtures.TARGET,
                CommandType.SESSION_RESUME,new CommandPayload.SessionResume());
            assertEquals(DispatchStatus.OUTCOME_UNKNOWN,module.access().submitCommand(command,TestFixtures.call())
                .toCompletableFuture().get().status());
            assertEquals("SENT_UNKNOWN",scalarPhase(db,"op-resume-unknown"));
            var found=module.access().lookupOperation("op-resume-unknown",TestFixtures.call())
                .toCompletableFuture().get();
            assertEquals(DispatchStatus.AGENT_ACCEPTED,found.status());
            assertEquals(1,backend.calls().stream().filter(c->"POST".equals(c.method())).count());
            assertTrue(backend.lastCall().path().contains("/resumptions/"));
        }
    }

    @Test
    void unknownTargetIsNotSentWithoutHttp() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.status(202));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandOutcome outcome = module.access()
                .submitCommand(TestFixtures.submit("op-1", "target-missing", "hello"), TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.IDENTITY_UNBOUND.name(), outcome.error().code());
            assertEquals(0, backend.callCount());
        }
    }

    @Test
    void scopeMismatchIsPermissionDeniedWithoutHttp() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.status(202));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandOutcome outcome = module.access()
                .submitCommand(TestFixtures.submit("op-2", "hello"), TestFixtures.call("tenant-1", "ws-other"))
                .toCompletableFuture().get();

            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.PERMISSION_DENIED.name(), outcome.error().code());
            assertEquals(0, backend.callCount());
        }
    }

    @Test
    void acceptedAnswerYieldsAgentAcceptedReceipt() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(202, accepted(call)));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandPacket command = TestFixtures.submit("op-3", "hello");
            CommandOutcome outcome = module.access().submitCommand(command, TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(DispatchStatus.AGENT_ACCEPTED, outcome.status());
            ReceiptPacket receipt = outcome.receipt();
            assertNotNull(receipt);
            ReceiptPayload.Accepted accepted = assertInstanceOf(ReceiptPayload.Accepted.class, receipt.payload());
            assertEquals(ReceiptPayload.AcceptedBy.AGENT, accepted.acceptedBy());
            assertEquals(command.packetId(), receipt.correlation().causationId());
            assertEquals(command.correlation().flowId(), receipt.correlation().flowId());
            assertEquals(command.context().operationRef(), receipt.context().operationRef());
            assertEquals(Layer.L3, receipt.producer().layer());
            assertEquals("l3-backend", receipt.producer().componentRef());
            assertEquals("AGENT_ACCEPTED", scalarPhase(db, "op-3"));
            assertTrue(backend.lastCall().path().endsWith("/sessions/session-1/messages"));
            assertTrue(backend.lastCall().body().contains("\"event_sink_ref\":\"sink-1\""));
            assertTrue(backend.lastCall().body().contains("\"agent_id\":\"agent-1\""));

            // 存储的回执可再次解码，供 lookupOperation 与后续转交复用。
            OperationLookup lookup = module.access().lookupOperation("op-3", TestFixtures.call())
                .toCompletableFuture().get();
            assertEquals(DispatchStatus.AGENT_ACCEPTED, lookup.status());
            assertInstanceOf(ReceiptPayload.Accepted.class, lookup.receipt().payload());
        }
    }

    @Test
    void repeatedSubmitUsesOneHttpCallAndStoredReceipt() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(202, accepted(call)));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandPacket command = TestFixtures.submit("op-4", "hello");
            CommandOutcome first = module.access().submitCommand(command, TestFixtures.call())
                .toCompletableFuture().get();
            CommandOutcome second = module.access().submitCommand(command, TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(1, backend.callCount());
            assertEquals(DispatchStatus.AGENT_ACCEPTED, second.status());
            assertEquals(first.receipt().packetId(), second.receipt().packetId());
        }
    }

    @Test
    void differentPayloadWithSameOperationRefConflictsWithoutHttp() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(202, accepted(call)));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            module.access().submitCommand(TestFixtures.submit("op-5", "first body"), TestFixtures.call())
                .toCompletableFuture().get();
            CommandOutcome conflict = module.access()
                .submitCommand(TestFixtures.submit("op-5", "different body"), TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(1, backend.callCount());
            assertEquals(DispatchStatus.NOT_SENT, conflict.status());
            assertEquals(ChannelErrorCode.REQUEST_CONFLICT.name(), conflict.error().code());
            assertInstanceOf(ReceiptPayload.Rejected.class, conflict.receipt().payload());
            // 原关联不被覆盖。
            assertEquals("AGENT_ACCEPTED", scalarPhase(db, "op-5"));
        }
    }

    @Test
    void timeoutKeepsOutcomeUnknownAndDispatchSentUnknown() throws Exception {
        Db db = TestFixtures.db(tempDir);
        L3Settings settings = TestFixtures.settings(300L, 2, false, false);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.delayed(202, "{\"status\":\"accepted\"}", 1_500L));
             L3Module module = module(settings, backend, db)) {
            CommandOutcome outcome = module.access().submitCommand(TestFixtures.submit("op-6", "slow"), TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(DispatchStatus.OUTCOME_UNKNOWN, outcome.status());
            assertEquals(ChannelErrorCode.OUTCOME_UNKNOWN.name(), outcome.error().code());
            assertEquals("SENT_UNKNOWN", scalarPhase(db, "op-6"));

            OperationLookup lookup = module.access().lookupOperation("op-6", TestFixtures.call())
                .toCompletableFuture().get();
            assertEquals(DispatchStatus.OUTCOME_UNKNOWN, lookup.status());
            // 后端核对同样超时：保持未知并不伪造回执（INV-23、67）。
            if (lookup.receipt() != null) {
                assertInstanceOf(ReceiptPayload.Unknown.class, lookup.receipt().payload());
            }
        }
    }

    @Test
    void badRequestMapsToInvalidArgument() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(400, rejection(call, "INVALID_REQUEST")));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandOutcome outcome = module.access().submitCommand(TestFixtures.submit("op-7", "bad"), TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.INVALID_ARGUMENT.name(), outcome.error().code());
            ReceiptPayload.Rejected rejected = assertInstanceOf(ReceiptPayload.Rejected.class, outcome.receipt().payload());
            assertEquals(ChannelErrorCode.INVALID_ARGUMENT.name(), rejected.error().code());
            assertEquals("NOT_SENT", scalarPhase(db, "op-7"));
        }
    }

    @Test
    void rateLimitedMapsToRateLimited() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(429, rejection(call, "RATE_LIMITED")));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandOutcome outcome = module.access().submitCommand(TestFixtures.submit("op-8", "later"), TestFixtures.call())
                .toCompletableFuture().get();

            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.RATE_LIMITED.name(), outcome.error().code());
        }
    }

    @Test
    void interactionRespondIsOutsideV1AndRejectedWithoutHttp() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(200, "{\"status\":\"accepted\"}"));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            module.registerInteraction("interaction-1", TestFixtures.TARGET, "backend-hitl-9", 1L);
            CommandPacket command = TestFixtures.interactionRespond("op-9", "interaction-1", 1L,
                InteractionResponse.Approve.plain());
            CommandOutcome outcome = module.access().submitCommand(command, TestFixtures.call())
                .toCompletableFuture().get();

            // v1 后端未定义显式交互响应接口：明确能力不足，不转旧 hitl 接口绕过（backend-http-v1 §1）。
            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.UNSUPPORTED_CAPABILITY.name(), outcome.error().code());
            assertEquals(0, backend.callCount());
        }
    }

    @Test
    void interactionWithAppliedEvidenceCompletes() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(200, "{\"applied\":true}"));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            module.registerInteraction("interaction-2", TestFixtures.TARGET, "backend-hitl-10", 1L);
            CommandPacket command = TestFixtures.interactionRespond("op-10", "interaction-2", 1L,
                InteractionResponse.Approve.plain());
            CommandOutcome outcome = module.access().submitCommand(command, TestFixtures.call())
                .toCompletableFuture().get();

            // 受理不等于已生效；v1 无显式响应接口，同样按能力不足拒绝而不是猜测应用。
            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.UNSUPPORTED_CAPABILITY.name(), outcome.error().code());
            assertEquals(0, backend.callCount());
        }
    }

    @Test
    void interactionWithStaleRevisionIsRejectedWithoutHttp() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.json(200, "{\"applied\":true}"));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            module.registerInteraction("interaction-3", TestFixtures.TARGET, "backend-hitl-11", 2L);
            CommandOutcome outcome = module.access().submitCommand(
                TestFixtures.interactionRespond("op-11", "interaction-3", 1L, InteractionResponse.Approve.plain()),
                TestFixtures.call()).toCompletableFuture().get();

            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.UNSUPPORTED_CAPABILITY.name(), outcome.error().code());
            assertEquals(0, backend.callCount());
        }
    }

    @Test
    void pendingInteractionIsActionableNotAnIdempotencyConflict() throws Exception {
        assertStateRejection("INTERACTION_PENDING", "CoWork");
    }

    @Test
    void busySessionIsActionableAndKeepsBackendRetryability() throws Exception {
        assertStateRejection("SESSION_BUSY", "仍在运行");
    }

    private void assertStateRejection(String code, String hint) throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(call -> TestBackend.Response.json(409, rejection(call, code)));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            CommandPacket command = TestFixtures.submit("state-rejection", "hello");
            CommandOutcome outcome = module.access().submitCommand(command, TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.NOT_SENT, outcome.status());
            assertEquals(ChannelErrorCode.UNAVAILABLE.name(), outcome.error().code());
            assertFalse(outcome.error().retryable());
            assertTrue(outcome.error().message().contains(hint));
            var lookup = module.access().lookupOperation("state-rejection", TestFixtures.call()).toCompletableFuture().get();
            assertEquals(outcome.receipt(), lookup.receipt());
            assertEquals(outcome.error(), lookup.error(), "lookup must preserve the structured rejection, including retryability");
            assertEquals(1, backend.callCount(), "rejection and lookup must not automatically resend input");
            assertEquals("NOT_SENT", scalarPhase(db, "state-rejection"));
        }
    }

    @Test
    void sessionGetQueryNeverWritesDispatchRows() throws Exception {
        Db db = TestFixtures.db(tempDir);
        try (TestBackend backend = new TestBackend(
                call -> TestBackend.Response.json(200, """
                    {"title":"Team session (backend)","status":"waiting","revision":17,
                     "observed_at":"2026-10-31T03:00:00Z"}
                    """));
             L3Module module = module(TestFixtures.settings(), backend, db)) {
            ReceiptPacket receipt = module.access()
                .query(TestFixtures.command("q-1", TestFixtures.TARGET, CommandType.SESSION_GET,
                    new CommandPayload.SessionGet()), TestFixtures.call())
                .toCompletableFuture().get();

            ReceiptPayload.Completed completed = assertInstanceOf(ReceiptPayload.Completed.class,
                receipt.payload());
            OperationResult.SessionGet result = assertInstanceOf(OperationResult.SessionGet.class,
                completed.result());
            assertEquals(TestFixtures.TARGET, result.session().targetRef());
            assertEquals("Team session (backend)", result.session().label());
            assertTrue(result.session().available(), "read access does not imply ability to submit a new turn");
            assertEquals("waiting", result.session().execution().status());
            assertEquals(17, result.session().execution().revision());
            assertEquals(Instant.parse("2026-10-31T03:00:00Z"), result.session().execution().observedAt());
            backend.handler(call -> TestBackend.Response.json(200, """
                {"title":"Team session (backend)","status":"completed","revision":25,
                 "observed_at":"2026-10-31T03:01:00Z"}
                """));
            var updated = module.access().query(TestFixtures.command("q-2", TestFixtures.TARGET,
                CommandType.SESSION_GET, new CommandPayload.SessionGet()), TestFixtures.call()).toCompletableFuture().get();
            var next = (OperationResult.SessionGet) ((ReceiptPayload.Completed) updated.payload()).result();
            assertEquals("completed", next.session().execution().status(), "queries must read fresh backend state");
            assertEquals(25, next.session().execution().revision());
            assertEquals(0, count(db, "dispatches"));
        }
    }

    private L3Module module(L3Settings settings, TestBackend backend, Db db) {
        L3Module module = new L3Module(db, Clock.systemUTC(), settings, new TestFixtures.RecordingIntake(),
            ServiceCredentialResolver.NOOP, TestFixtures.identities());
        TestFixtures.seed(module, backend.baseUrl());
        return module;
    }

    /** 后端 v1 的 202 受理体：request_key/accepted_at/retain_until（backend-http-v1 §5）。 */
    private static String accepted(TestBackend.Call call) {
        String requestKey = com.netlivecowork.channel.contract.json.Json.read(call.body())
            .path("request_key").asText();
        Instant now = Instant.now();
        return "{\"request_key\":\"" + requestKey + "\",\"status\":\"accepted\",\"accepted_at\":\""
            + now + "\",\"retain_until\":\"" + now.plusSeconds(3_600) + "\"}";
    }

    /** 后端 v1 的确定性拒绝体：结构化 error 携带原请求键（backend-http-v1 §5）。 */
    private static String rejection(TestBackend.Call call, String code) {
        String requestKey = com.netlivecowork.channel.contract.json.Json.read(call.body())
            .path("request_key").asText();
        return "{\"error\":{\"code\":\"" + code + "\",\"message\":\"definite rejection\",\"retryable\":false},"
            + "\"request_key\":\"" + requestKey + "\"}";
    }

    private static String scalarPhase(Db db, String operationRef) {
        return TestFixtures.scalar(db, "SELECT phase FROM dispatches WHERE operation_ref=?", operationRef);
    }

    private static int count(Db db, String table) {
        Long value = db.queryOne("SELECT COUNT(*) FROM " + table, rs -> rs.getLong(1));
        return value == null ? 0 : value.intValue();
    }

    @Test void negotiatedInteractionUsesStructuredDedicatedEndpointAndBoundEvidence() throws Exception {
        Db db=TestFixtures.db(tempDir);
        try(TestBackend backend=new TestBackend(call->{
            var body=com.netlivecowork.channel.contract.json.Json.read(call.body());
            String digest=TestFixtures.scalar(db,"SELECT request_digest FROM dispatches WHERE operation_ref=?","op-structured");
            return TestBackend.Response.json(200,"{\"request_key\":\""+body.path("request_key").asText()+"\",\"status\":\"applied\",\"request_digest\":\""+digest+"\",\"source_event_id\":\"decision-1\"}");
        });L3Module module=module(TestFixtures.settings(),backend,db)) {
            backend.interactions=true;module.registerInteraction("interaction-safe",TestFixtures.TARGET,"backend-hit-safe",10L);
            var result=module.access().submitCommand(TestFixtures.interactionRespond("op-structured","interaction-safe",10L,InteractionResponse.Approve.plain()),TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.AGENT_ACCEPTED,result.status());assertInstanceOf(ReceiptPayload.Completed.class,result.receipt().payload());
            assertEquals(1,backend.callCount());assertTrue(backend.lastCall().path().endsWith("/interactions/backend-hit-safe/responses"));
            var body=com.netlivecowork.channel.contract.json.Json.read(backend.lastCall().body());assertEquals(10,body.path("expected_revision").asInt());
            assertEquals("approve",body.path("response").path("kind").asText());assertFalse(body.has("action"));
        }
    }
    @Test void unprovedHttp200RemainsUnknownAndLookupNeverResendsTheDecision() throws Exception {
        Db db=TestFixtures.db(tempDir);
        try(TestBackend backend=new TestBackend(call->TestBackend.Response.json(200,"{\"applied\":true}"));
            L3Module module=module(TestFixtures.settings(),backend,db)) {
            backend.interactions=true;module.registerInteraction("interaction-unknown",TestFixtures.TARGET,"backend-hit",10L);
            var command=TestFixtures.interactionRespond("op-unknown-interaction","interaction-unknown",10L,InteractionResponse.Approve.plain());
            assertEquals(DispatchStatus.OUTCOME_UNKNOWN,module.access().submitCommand(command,TestFixtures.call()).toCompletableFuture().get().status());
            assertEquals("SENT_UNKNOWN",scalarPhase(db,"op-unknown-interaction"));
            assertEquals(DispatchStatus.OUTCOME_UNKNOWN,module.access().lookupOperation("op-unknown-interaction",TestFixtures.call()).toCompletableFuture().get().status());
            assertEquals(1,backend.calls().stream().filter(c->c.method().equals("POST")).count());
            assertTrue(backend.lastCall().path().contains("/interaction-responses/"));
        }
    }
    @Test void backendInteractionStaleIsDefiniteAndNotAnUnknownWrite() throws Exception {
        Db db=TestFixtures.db(tempDir);
        try(TestBackend backend=new TestBackend(call->TestBackend.Response.json(409,rejection(call,"INTERACTION_STALE")));
            L3Module module=module(TestFixtures.settings(),backend,db)) {
            backend.interactions=true;module.registerInteraction("interaction-stale",TestFixtures.TARGET,"backend-hit",10L);
            var result=module.access().submitCommand(TestFixtures.interactionRespond("op-stale-interaction","interaction-stale",10L,InteractionResponse.Approve.plain()),TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.NOT_SENT,result.status());assertEquals("INTERACTION_STALE",result.error().code());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void liteInteractionDiscoversAndConfirmsTheOriginalDecision(boolean loseResponse) throws Exception {
        verifyLiteInteractionDecision(loseResponse, false);
    }

    @Test void lostLiteInteractionCanBeConfirmedAfterRollback() throws Exception {
        verifyLiteInteractionDecision(true, true);
    }

    private void verifyLiteInteractionDecision(boolean loseResponse, boolean rollback) throws Exception {
        var key = new java.util.concurrent.atomic.AtomicReference<String>();
        var epoch = new java.util.concurrent.atomic.AtomicReference<Long>();
        var db = TestFixtures.db(tempDir);
        try (var backend = new TestBackend(call -> {
            if (call.method().equals("GET") && call.path().endsWith("/interactions")) {
                String session = call.path().substring(TestBackend.PREFIX.length() + "/sessions/".length(),
                    call.path().length() - "/interactions".length());
                return TestBackend.Response.json(200, """
                    {"session_id":"%s","resource_epoch":%s,"events":[{
                      "version":"1","eventId":"event-hitl","type":"interaction.required",
                      "occurredAt":"2026-12-02T01:00:00Z","resource":{"sessionId":"%s","taskId":"task-1"},
                      "payload":{"interaction":{"backendInteractionId":"hitl-lite","revision":7,
                        "prompt":{"kind":"approval","content":[{"partId":"text","type":"text","text":"Approve?",
                          "format":"plain"}],"allowedResponses":["approve","reject"]}}}
                    }]}
                    """.formatted(session, epoch.get(), session));
            }
            if (call.method().equals("POST")) {
                var request = com.netlivecowork.channel.contract.json.Json.read(call.body());
                key.set(request.path("request_key").asText());
                assertFalse(request.has("event_sink_ref"));
                assertEquals(7, request.path("expected_revision").asInt());
                if (loseResponse) return TestBackend.Response.status(503);
            } else {
                assertTrue(call.path().endsWith("/receipts/" + key.get()));
                assertTrue(call.query().contains("action=interaction.respond"));
                assertTrue(call.query().contains("principal=user-1"));
            }
            String session = db.queryOne("SELECT session_id FROM dispatches WHERE operation_ref=?",
                rs -> rs.getString(1), "op-lite");
            return TestBackend.Response.json(200, """
                {"request_key":"%s","status":"applied","action":"interaction.respond","resource_epoch":%s,
                 "principal":"user-1","session_id":"%s","receipt":{"request_id":"channel:%s",
                   "action":"interaction.respond","session_id":"%s","owner":"user-1","state":"accepted",
                   "interaction_id":"hitl-lite","interaction_revision":7,"source_event_id":"decision-1",
                   "outcome":"accepted"}}
                """.formatted(key.get(), epoch.get(), session, key.get(), session));
        }); var module = module(TestFixtures.settings(), backend, db)) {
            module.lite().setProtocolMode(TestFixtures.SERVICE, L3LiteClient.MODE_LITE_V2);
            backend.liteInteractions = true;
            backend.dualProtocol = rollback;
            epoch.set(module.registry().target(TestFixtures.TARGET).resourceEpoch());
            var query = TestFixtures.command("op-lite-query", TestFixtures.TARGET,
                com.netlivecowork.channel.contract.CommandType.SESSION_GET,
                new com.netlivecowork.channel.contract.CommandPayload.SessionGet());
            assertInstanceOf(ReceiptPayload.Completed.class,
                module.access().query(query, TestFixtures.call()).toCompletableFuture().get().payload());
            var events = module.access().readInteractionEvents(TestFixtures.TARGET, TestFixtures.call())
                .toCompletableFuture().get();
            assertEquals(1, events.size());
            module.registerInteraction("interaction-lite", TestFixtures.TARGET, "hitl-lite", 7L);
            var command = TestFixtures.interactionRespond("op-lite", "interaction-lite", 7,
                InteractionResponse.Approve.plain());
            var submitted = module.access().submitCommand(command, TestFixtures.call()).toCompletableFuture().get();
            assertEquals(loseResponse ? DispatchStatus.OUTCOME_UNKNOWN : DispatchStatus.AGENT_ACCEPTED, submitted.status());
            if (rollback) module.cutover().rollbackToV1(TestFixtures.SERVICE);
            var result = module.access().lookupOperation("op-lite", TestFixtures.call()).toCompletableFuture().get();
            assertEquals(DispatchStatus.AGENT_ACCEPTED, result.status());
            if (rollback) assertTrue(module.lite().isRolledBackToV1(TestFixtures.SERVICE));
            assertInstanceOf(ReceiptPayload.Completed.class, result.receipt().payload());
            assertEquals(1, backend.calls().stream().filter(call -> call.method().equals("POST")).count());
        }
    }
}
