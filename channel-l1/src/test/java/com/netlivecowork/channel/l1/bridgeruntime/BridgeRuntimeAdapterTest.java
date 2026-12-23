package com.netlivecowork.channel.l1.bridgeruntime;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.contract.adapter.*;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

final class BridgeRuntimeAdapterTest {

    static final class FakeTransport implements BridgeRuntimeAdapterInstance.SidecarTransport {
        final List<Map.Entry<String, ObjectNode>> calls = new CopyOnWriteArrayList<>();
        volatile boolean running;
        BridgeRuntimeAdapterInstance owner;
        final AtomicReference<CompletableFuture<JsonNode>> nextPushResponse = new AtomicReference<>();
        final AtomicReference<CompletableFuture<JsonNode>> nextOutboundResponse = new AtomicReference<>();

        @Override
        public void start() {
            running = true;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public CompletableFuture<JsonNode> request(String method, ObjectNode payload, long timeoutMs) {
            calls.add(Map.entry(method, payload.deepCopy()));
            if ("auth.qrcode.run".equals(method)) {
                String authRef = payload.path("authRef").asText();
                // Emit qrcode_generated asynchronously
                CompletableFuture.runAsync(() -> owner.handleSidecarNotification("auth.qrcode.snapshot",
                    Json.obj()
                        .put("authRef", authRef)
                        .put("type", "qrcode_generated")
                        .put("qrcode", "qr-raw-1")
                        .put("expiresAt", Instant.now().plusSeconds(120).toString())
                        .set("display", Json.obj().put("qrcode", "https://welink/qr/1"))));
                return new CompletableFuture<>(); // stays pending until confirmed/cancelled
            }
            if ("runtime.start".equals(method)) {
                return CompletableFuture.completedFuture(Json.obj());
            }
            if ("runtime.status".equals(method)) {
                return CompletableFuture.completedFuture(Json.obj().put("state", "ready"));
            }
            if ("run.push".equals(method)) {
                var response = nextPushResponse.getAndSet(null);
                if (response != null) return response;
                return CompletableFuture.completedFuture(Json.obj().put("ackedSeq", payload.path("seq").asLong()));
            }
            if ("outbound.emit".equals(method)) {
                var response = nextOutboundResponse.getAndSet(null);
                if (response != null) return response;
                return CompletableFuture.completedFuture(Json.obj());
            }
            return CompletableFuture.completedFuture(Json.obj());
        }

        @Override
        public void close() {
            running = false;
        }
    }

    private AdapterHost stubHost(AtomicReference<VerifiedIngress> capturedIngress,
                                 AtomicReference<IngressRequest> capturedReq,
                                 AtomicReference<String> storedSecret,
                                 AtomicReference<ResolvedDestination> resolvedDest) {
        return stubHost(capturedIngress, capturedReq, storedSecret, resolvedDest, request ->
            CompletableFuture.completedFuture(new ChannelResponse.Accepted(request.requestId(), "op-1", "task-1")));
    }

    private AdapterHost stubHost(AtomicReference<VerifiedIngress> capturedIngress,
                                 AtomicReference<IngressRequest> capturedReq,
                                 AtomicReference<String> storedSecret,
                                 AtomicReference<ResolvedDestination> resolvedDest,
                                 Function<IngressRequest, CompletionStage<ChannelResponse>> submit) {
        IngressPort ingress = new IngressPort() {
            @Override
            public CompletionStage<IngressResolution> resolve(VerifiedIngress input) {
                capturedIngress.set(input);
                if (input.externalReplyTarget() != null) {
                    resolvedDest.set(new ResolvedDestination("dest-1", 1L, input.externalReplyTarget().protocolData()));
                }
                return CompletableFuture.completedFuture(new IngressResolution("adm-1",
                    new IngressRequest.Identity("welink-1", "user-alice"),
                    new IngressRequest.Routing("scope-1", "dest-1")));
            }

            @Override
            public CompletionStage<ChannelResponse> submit(String admissionRef, IngressRequest request) {
                capturedReq.set(request);
                return submit.apply(request);
            }

            @Override
            public CompletionStage<ChannelResponse> lookup(String admissionRef, String requestId) {
                return CompletableFuture.completedFuture(new ChannelResponse.Unknown(requestId, null, null));
            }

            @Override
            public CompletionStage<ChannelOperation> resolveAction(String admissionRef, String actionRef) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }
        };

        SecretAccess secrets = new SecretAccess() {
            long rev = 0;

            @Override
            public CompletionStage<SecretValue> read(String name) {
                String v = storedSecret.get();
                if (v == null) {
                    return CompletableFuture.failedFuture(
                        new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "not provisioned"));
                }
                return CompletableFuture.completedFuture(new SecretValue(v, rev, null));
            }

            @Override
            public CompletionStage<Void> replace(String name, long expectedRevision, String value) {
                rev = expectedRevision + 1;
                storedSecret.set(value);
                return CompletableFuture.completedFuture(null);
            }
        };

        var storedState = new ConcurrentHashMap<String, ProtocolStateEntry>();
        ProtocolStateStore state = new ProtocolStateStore() {
            @Override public CompletionStage<ProtocolStateEntry> get(String key) {
                return CompletableFuture.completedFuture(storedState.get(key));
            }
            @Override public CompletionStage<Long> put(String key, Long expectedRevision, JsonNode value) {
                var entry = storedState.compute(key, (ignored, previous) ->
                    new ProtocolStateEntry(previous == null ? 1 : previous.revision() + 1, value.deepCopy()));
                return CompletableFuture.completedFuture(entry.revision());
            }
            @Override public CompletionStage<Void> remove(String key, long expectedRevision) {
                storedState.remove(key);
                return CompletableFuture.completedFuture(null);
            }
        };

        DestinationResolver destinations = (ref, rev) -> CompletableFuture.completedFuture(resolvedDest.get());
        FileAccess files = (fileRef, deliveryId) -> CompletableFuture.failedFuture(new UnsupportedOperationException());
        InboundDispositionPort dispositions = new InboundDispositionPort() {
            @Override public CompletionStage<InboundDisposition> find(String sourceEventId) { return CompletableFuture.completedFuture(null); }
            @Override public CompletionStage<DispositionResult> recordRejected(String sourceEventId, String contentDigest, String code) { return CompletableFuture.completedFuture(null); }
            @Override public CompletionStage<Void> markGap(String sourceEventId, String reason) { return CompletableFuture.completedFuture(null); }
        };
        ConnectionEventSink events = e -> CompletableFuture.completedFuture(null);
        return new AdapterHost(ingress, events, secrets, state, destinations, files, dispositions);
    }

    @Test
    void interleavedRepliesUseTheirOwnRunsAndRetryTerminalInPlace() {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<ChannelResponse> secondAcceptance = new CompletableFuture<>();
        CompletableFuture<Void> secondSubmitted = new CompletableFuture<>();
        var host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            new AtomicReference<>(), request -> {
                if ("wl-second".equals(request.requestId())) {
                    secondSubmitted.complete(null);
                    return secondAcceptance;
                }
                return CompletableFuture.completedFuture(new ChannelResponse.Accepted(request.requestId(), "op-first", null));
            });
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config, host, ignored -> transport);
        instance.activate().toCompletableFuture().join();
        instance.handleProviderRequest("provider.runMessage", runInput("first"));
        var second = CompletableFuture.supplyAsync(() -> instance.handleProviderRequest("provider.runMessage", runInput("second")));
        secondSubmitted.orTimeout(5, TimeUnit.SECONDS).join();

        var attempt = new DeliveryAttempt(1000);
        var secondMessage = reply("op-second", "task-second", false);
        try {
            assertInstanceOf(DeliveryReceipt.Accepted.class,
                instance.deliver(reply("op-first", "task-first", false), attempt).toCompletableFuture().join());
            assertEquals("first", transport.calls.getFirst().getValue().path("runId").asText());
            assertInstanceOf(DeliveryReceipt.Failed.class, instance.deliver(secondMessage, attempt).toCompletableFuture().join());
        } finally {
            secondAcceptance.complete(new ChannelResponse.Accepted("wl-second", "op-second", null));
        }
        second.orTimeout(5, TimeUnit.SECONDS).join();

        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(secondMessage, attempt).toCompletableFuture().join());
        var terminal = reply("op-first", "task-first", true);
        transport.nextPushResponse.set(CompletableFuture.failedFuture(new IllegalStateException("IPC unavailable")));
        assertInstanceOf(DeliveryReceipt.Failed.class, instance.deliver(terminal, attempt).toCompletableFuture().join());
        var receipt = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(terminal, attempt).toCompletableFuture().join());
        assertTrue(receipt.receiptRef().startsWith("wl-run-first-"));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(reply("op-second", "task-second", true), attempt).toCompletableFuture().join());

        assertEquals(List.of("first", "second", "first", "first", "second"), transport.calls.stream()
            .filter(call -> "run.push".equals(call.getKey()))
            .map(call -> call.getValue().path("runId").asText()).toList());
        assertTrue(transport.calls.stream().noneMatch(call -> "outbound.emit".equals(call.getKey())));
    }

    @Test
    void sharedTaskWithoutAnOperationDoesNotChooseAnActiveRun() {
        var transport = new FakeTransport();
        var host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            new AtomicReference<>(), request -> CompletableFuture.completedFuture(
                new ChannelResponse.Accepted(request.requestId(), "op-" + request.requestId(), "shared-task")));
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config, host, ignored -> transport);
        instance.activate().toCompletableFuture().join();
        instance.handleProviderRequest("provider.runMessage", runInput("first"));
        instance.handleProviderRequest("provider.runMessage", runInput("second"));

        var receipt = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(reply(null, "shared-task", false), new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertTrue(receipt.receiptRef().startsWith("wl-out-"));
        assertTrue(transport.calls.stream().noneMatch(call -> "run.push".equals(call.getKey())));
    }

    @Test
    void privateProactiveDeliveryOmitsProgressAndLabelsChildCompletion() {
        var transport = new FakeTransport();
        var destination = new ResolvedDestination("dest-1", 1L, Json.obj().put("sendUserAccount", "alice"));
        var host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            new AtomicReference<>(destination));
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config, host, ignored -> transport);
        instance.activate().toCompletableFuture().join();
        var reply = reply(null, "task-child", true);
        var packet = reply.packet();
        var progress = new EventPacket("1", "ev-progress", EventType.TASK_PROGRESS, packet.createdAt(),
            packet.correlation(), packet.context(), packet.producer(), packet.source(), packet.occurredAt(), null,
            new EventPayload.TaskProgress(1, "intermediate reasoning", null));
        var completion = new EventPacket("1", packet.packetId(), EventType.TASK_COMPLETED, packet.createdAt(),
            packet.correlation(), packet.context(), packet.producer(), packet.source(), packet.occurredAt(), null,
            new EventPayload.TaskCompleted(2, List.of(), List.of(), new EventPayload.TaskCompletion(null, "结果", "child")));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(new ChannelDelivery("1", "progress",
            progress, reply.routing(), reply.presentation(), List.of()), new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertTrue(transport.calls.stream().noneMatch(call -> "outbound.emit".equals(call.getKey())));

        var presentation = new ChannelDelivery.Presentation("CoWork", null, new ChannelDelivery.Notification(
            "task_completed", "session_subscription", new ChannelDelivery.Navigation("open_source_session")));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(new ChannelDelivery("1", "child-completion",
            completion, reply.routing(), presentation, List.of()), new DeliveryAttempt(1000)).toCompletableFuture().join());
        var pushed = transport.calls.stream().filter(call -> "outbound.emit".equals(call.getKey())).toList();
        assertEquals(1, pushed.size());
        assertTrue(pushed.getFirst().getValue().path("facts").toString().contains("子任务已完成"));
        assertFalse(pushed.getFirst().getValue().path("facts").toString().contains("intermediate reasoning"));
    }

    @Test
    void proactiveDirectDeliveryReusesLatestDirectToolSessionAndMarksTextMsg() {
        var transport = new FakeTransport();
        var destination = new ResolvedDestination("dest-sub", 1L, Json.obj()
            .put("businessSessionDomain", "im")
            .put("businessSessionType", "direct")
            .put("sendUserAccount", "alice")
            .put("businessSessionId", "alice"));
        var host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            new AtomicReference<>(destination));
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config, host, ignored -> transport);
        instance.activate().toCompletableFuture().join();

        var dmInput = Json.obj().put("runId", "run-dm-1").put("toolSessionId", "ses_real-dm-uuid").put("text", "hi");
        dmInput.putObject("context").put("sendUserAccount", "alice");
        instance.handleProviderRequest("provider.runMessage", dmInput);

        var base = reply(null, "task-desktop", true);
        var presentation = new ChannelDelivery.Presentation("CoWork", null, new ChannelDelivery.Notification(
            "task_completed", "session_subscription", new ChannelDelivery.Navigation("open_source_session")));
        var completion = new EventPacket("1", "ev-sub-1", EventType.TASK_COMPLETED, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(), base.packet().source(),
            base.packet().occurredAt(), null,
            new EventPayload.TaskCompleted(2, List.of(), List.of(), new EventPayload.TaskCompletion("q", "ok", "main")));

        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(new ChannelDelivery("1", "sub-del-1",
            completion, base.routing(), presentation, List.of()), new DeliveryAttempt(1000)).toCompletableFuture().join());

        ObjectNode outbound = transport.calls.stream()
            .filter(call -> "outbound.emit".equals(call.getKey()))
            .map(Map.Entry::getValue)
            .findFirst().orElseThrow();
        assertEquals("ses_real-dm-uuid", outbound.path("toolSessionId").asText());
        assertEquals("im", outbound.path("businessPush").path("businessSessionDomain").asText());
        assertEquals("direct", outbound.path("businessPush").path("businessType").asText());
        assertEquals("alice", outbound.path("businessPush").path("businessId").asText());
        assertEquals("TEXT_MSG",
            outbound.path("facts").get(1).path("extParameters").path("businessExtParam").path("messageType").asText());
    }

    @Test
    void conversationalTaskWaitingWithoutCardClosesActiveRunWhilePendingCardKeepsRunOpen() {
        var transport = new FakeTransport();
        var destination = new ResolvedDestination("dest-1", 1L, Json.obj()
            .put("toolSessionId", "ses_dm_1")
            .put("businessSessionDomain", "im")
            .put("businessSessionType", "direct")
            .put("sendUserAccount", "alice"));
        var host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            new AtomicReference<>(destination), request -> CompletableFuture.completedFuture(
                new ChannelResponse.Accepted(request.requestId(), "op-" + request.requestId(), "task-1")));
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config, host, ignored -> transport);
        instance.activate().toCompletableFuture().join();

        // Case 1: plain text reply followed by interaction_required TaskWaiting (no card) -> closes run
        var dm1 = Json.obj().put("runId", "run-wait-1").put("toolSessionId", "ses_dm_1").put("text", "测试数据1");
        dm1.putObject("context").put("sendUserAccount", "alice");
        instance.handleProviderRequest("provider.runMessage", dm1);

        var base = reply("op-wl-run-wait-1", "task-1", false);
        var msgPacket = new EventPacket("1", "ev-msg-1", EventType.MESSAGE_READY, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(), base.packet().source(),
            base.packet().occurredAt(), null,
            new EventPayload.MessageReady(new ChannelMessage("m1", List.of(new ContentPart.Text("p1", "请告诉我需要做什么")), null)));
        instance.deliver(new ChannelDelivery("1", "del-msg-1", msgPacket, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join();

        var waitPacket = new EventPacket("1", "ev-wait-1", EventType.TASK_WAITING, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(), base.packet().source(),
            base.packet().occurredAt(), null, new EventPayload.TaskWaiting(2, "interaction_required"));
        var waitReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-wait-1", waitPacket, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertTrue(waitReceipt.receiptRef().startsWith("wl-run-run-wait-1-"));
        var closePush = transport.calls.stream()
            .filter(c -> "run.push".equals(c.getKey()) && "run-wait-1".equals(c.getValue().path("runId").asText())
                && c.getValue().has("end"))
            .findFirst();
        assertTrue(closePush.isPresent(), "Conversational TaskWaiting without card must close ActiveRun");
        assertEquals("completed", closePush.get().getValue().path("end").path("outcome").asText());

        // Case 2: text reply + pending question card + interaction_required TaskWaiting -> keeps run open for card reply
        var dm2 = Json.obj().put("runId", "run-card-2").put("toolSessionId", "ses_dm_1").put("text", "帮我选一下");
        dm2.putObject("context").put("sendUserAccount", "alice");
        instance.handleProviderRequest("provider.runMessage", dm2);

        var base2 = reply("op-wl-run-card-2", "task-2", false);
        var msgPacket2 = new EventPacket("1", "ev-msg-2", EventType.MESSAGE_READY, base2.packet().createdAt(),
            base2.packet().correlation(), base2.packet().context(), base2.packet().producer(), base2.packet().source(),
            base2.packet().occurredAt(), null,
            new EventPayload.MessageReady(new ChannelMessage("m2", List.of(new ContentPart.Text("p1", "请选择")), null)));
        instance.deliver(new ChannelDelivery("1", "del-msg-2", msgPacket2, base2.routing(), base2.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join();

        var qPrompt = new InteractionPrompt.Questions(
            List.of(),
            List.of(new QuestionItem("q1",
                List.of(new ContentPart.Text("qt", "选哪个")),
                true,
                new QuestionItem.Input.ChoiceInput(false, false, List.of(new QuestionItem.ChoiceOption("opt1", "A", "desc", false))))),
            Set.of(InteractionPrompt.AllowedResponse.ANSWER));
        var cardPacket = new EventPacket("1", "ev-card-2", EventType.INTERACTION_REQUIRED, base2.packet().createdAt(),
            base2.packet().correlation(), base2.packet().context(), base2.packet().producer(), base2.packet().source(),
            base2.packet().occurredAt(), null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("int-2", 1L, null, qPrompt)));
        instance.deliver(new ChannelDelivery("1", "del-card-2", cardPacket, base2.routing(), base2.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join();

        var waitPacket2 = new EventPacket("1", "ev-wait-2", EventType.TASK_WAITING, base2.packet().createdAt(),
            base2.packet().correlation(), base2.packet().context(), base2.packet().producer(), base2.packet().source(),
            base2.packet().occurredAt(), null, new EventPayload.TaskWaiting(2, "interaction_required"));
        var waitReceipt2 = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-wait-2", waitPacket2, base2.routing(), base2.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertTrue(waitReceipt2.receiptRef().startsWith("wl-noop-"));
        assertTrue(transport.calls.stream().noneMatch(
            c -> "run.push".equals(c.getKey()) && "run-card-2".equals(c.getValue().path("runId").asText())
                && c.getValue().has("end")));
    }

    @Test
    void redundantRequestReplyTerminalsAfterRunCloseDoNotEmitOutboundAndProactiveCardsEmit() {
        var transport = new FakeTransport();
        var destination = new ResolvedDestination("dest-1", 1L, Json.obj()
            .put("toolSessionId", "ses_dm_99")
            .put("sendUserAccount", "alice")
            .put("businessSessionDomain", "im")
            .put("businessSessionType", "direct"));
        var host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            new AtomicReference<>(destination), request -> CompletableFuture.completedFuture(
                new ChannelResponse.Accepted(request.requestId(), "op-" + request.requestId(), "task-1")));
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config, host, ignored -> transport);
        instance.activate().toCompletableFuture().join();

        var dm = Json.obj().put("runId", "run-dup-1").put("toolSessionId", "ses_dm_99").put("text", "你好");
        dm.putObject("context").put("sendUserAccount", "alice");
        instance.handleProviderRequest("provider.runMessage", dm);

        var base = reply("op-wl-run-dup-1", "task-1", false);
        var msgPacket = new EventPacket("1", "ev-msg-dup", EventType.MESSAGE_READY, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(), base.packet().source(),
            base.packet().occurredAt(), null,
            new EventPayload.MessageReady(new ChannelMessage("m1", List.of(new ContentPart.Text("p1", "你好！")), null)));
        instance.deliver(new ChannelDelivery("1", "del-msg-dup", msgPacket, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join();

        // Conversational TaskWaiting closes run-dup-1
        var waitPacket = new EventPacket("1", "ev-wait-dup", EventType.TASK_WAITING, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(), base.packet().source(),
            base.packet().occurredAt(), null, new EventPayload.TaskWaiting(2, "interaction_required"));
        instance.deliver(new ChannelDelivery("1", "del-wait-dup", waitPacket, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join();

        // Subsequent request_reply TaskCompleted snapshots (including historical task snapshots) must NOT emit outbound
        var reqReplyNotice = new ChannelDelivery.Presentation("存量会话", null,
            new ChannelDelivery.Notification("task_completed", "request_reply",
                new ChannelDelivery.Navigation("open_source_session")));
        for (int i = 1; i <= 3; i++) {
            var dupDone = new EventPacket("1", "ev-done-" + i, EventType.TASK_COMPLETED, base.packet().createdAt(),
                base.packet().correlation(), base.packet().context(), base.packet().producer(), base.packet().source(),
                base.packet().occurredAt(), null, new EventPayload.TaskCompleted(10 + i, List.of(), List.of(), null));
            var r = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
                new ChannelDelivery("1", "del-done-" + i, dupDone, base.routing(), reqReplyNotice, List.of()),
                new DeliveryAttempt(1000)).toCompletableFuture().join());
            assertTrue(r.receiptRef().startsWith("wl-noop-"), "expected wl-noop for duplicate request_reply completion");
        }
        // Even an unknown/post-restart live request_reply TaskCompleted (completion == null) must NOT emit outbound
        var restartBase = reply("op-post-restart", "task-old", false);
        var restartDone = new EventPacket("1", "ev-restart-done", EventType.TASK_COMPLETED, restartBase.packet().createdAt(),
            restartBase.packet().correlation(), restartBase.packet().context(), restartBase.packet().producer(),
            restartBase.packet().source(), restartBase.packet().occurredAt(), null,
            new EventPayload.TaskCompleted(99, List.of(), List.of(), null));
        var restartReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-restart-done", restartDone, restartBase.routing(), reqReplyNotice, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertTrue(restartReceipt.receiptRef().startsWith("wl-noop-"));
        assertTrue(transport.calls.stream().noneMatch(c -> "outbound.emit".equals(c.getKey())));

        // Proactive subscription InteractionRequired (question card) emits question.ask via outbound.emit
        var qPrompt = new InteractionPrompt.Questions(
            List.of(),
            List.of(new QuestionItem("q1",
                List.of(new ContentPart.Text("qt", "选择部署环境")),
                true,
                new QuestionItem.Input.ChoiceInput(false, false, List.of(new QuestionItem.ChoiceOption("o1", "生产", "prod", false))))),
            Set.of(InteractionPrompt.AllowedResponse.ANSWER));
        var subCardBase = reply(null, "task-desktop", true);
        var subCardPacket = new EventPacket("1", "ev-sub-card", EventType.INTERACTION_REQUIRED, subCardBase.packet().createdAt(),
            subCardBase.packet().correlation(), subCardBase.packet().context(), subCardBase.packet().producer(),
            subCardBase.packet().source(), subCardBase.packet().occurredAt(), null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-sub-1", 5L, null, qPrompt)));
        var cardReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-sub-card", subCardPacket, subCardBase.routing(), subCardBase.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertTrue(cardReceipt.receiptRef().startsWith("wl-out-run_"));
        var outboundCards = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList();
        assertEquals(1, outboundCards.size());
        assertEquals("ses_dm_99", outboundCards.getFirst().getValue().path("toolSessionId").asText());
        assertTrue(outboundCards.getFirst().getValue().path("facts").toString().contains("question.ask"));
    }

    private static ObjectNode runInput(String runId) {
        var input = Json.obj().put("runId", runId).put("toolSessionId", "session").put("text", runId);
        input.putObject("context").put("sendUserAccount", "alice");
        return input;
    }

    private static ObjectNode groupInput(String runId, String groupId, String messageId) {
        var input = runInput(runId).put("toolSessionId", "session-" + groupId).put("text", "current text");
        ((ObjectNode) input.path("context")).put("assistantAccount", "bot-account");
        ObjectNode ext = input.putObject("extParameters");
        ext.putObject("platformExtParam").put("businessSessionDomain", "im").put("businessSessionType", "group");
        ext.putObject("businessExtParam").put("imGroupId", groupId).put("businessMessageId", messageId)
            .putArray("atList").add("bot-account");
        return input;
    }

    @Test
    void groupMessagesNeedAnExplicitEnablementWithoutChangingDirectChat() {
        assertFalse(new BridgeRuntimeAdapterFactory().describe().configurationSchema().path("properties")
            .path("groupChatEnabled").path("default").asBoolean());
        var ingress = new AtomicReference<VerifiedIngress>();
        var request = new AtomicReference<IngressRequest>();
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config,
            stubHost(ingress, request, new AtomicReference<>(), new AtomicReference<>()), ignored -> new FakeTransport());
        instance.activate().toCompletableFuture().join();

        JsonNode declined = instance.handleProviderRequest("provider.runMessage", groupInput("g", "g1", "m1"));
        assertTrue(declined.has("immediateEnd"));
        assertNull(ingress.get());

        instance.handleProviderRequest("provider.runMessage", runInput("direct"));
        assertEquals(VerifiedIngress.Audience.PERSONAL, ingress.get().externalReplyTarget().audience());
        assertEquals("wl-direct", request.get().requestId());
        assertEquals(ChannelOperation.Interpretation.COMMAND_AWARE,
            ((ChannelOperation.InputSubmit) request.get().operation()).interpretation());
    }

    @Test
    void groupMessagesRequirePlatformMentionAndUseGroupScopedMessageKeys() {
        var ingress = new AtomicReference<VerifiedIngress>();
        var request = new AtomicReference<IngressRequest>();
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj().put("groupChatEnabled", true), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config,
            stubHost(ingress, request, new AtomicReference<>(), new AtomicReference<>(), req ->
                CompletableFuture.completedFuture(new ChannelResponse.Accepted(req.requestId(), req.requestId(), null))),
            ignored -> new FakeTransport());
        instance.activate().toCompletableFuture().join();

        var unmentioned = groupInput("no-at", "g1", "m1").put("text", "@bot-account guessed mention");
        ((ObjectNode) unmentioned.path("extParameters").path("businessExtParam")).remove("atList");
        var mentionedSomeoneElse = groupInput("other-at", "g1", "m2");
        ((ArrayNode) mentionedSomeoneElse.path("extParameters").path("businessExtParam").path("atList"))
            .removeAll().add("different-account");
        var missingGroup = groupInput("no-group", "g1", "m3");
        ((ObjectNode) missingGroup.path("extParameters").path("businessExtParam")).remove("imGroupId");
        var missingMessage = groupInput("no-message", "g1", "");
        for (ObjectNode invalid : List.of(unmentioned, mentionedSomeoneElse, missingGroup, missingMessage)) {
            assertFalse(instance.handleProviderRequest("provider.runMessage", invalid).has("facts"));
            assertNull(ingress.get());
        }

        instance.handleProviderRequest("provider.runMessage", groupInput("first", "g1", "m1"));
        String firstKey = request.get().requestId();
        assertEquals(firstKey, ingress.get().sourceEventKey());

        JsonNode replay = instance.handleProviderRequest("provider.runMessage", groupInput("replay", "g1", "m1"));
        assertEquals(firstKey, request.get().requestId());
        assertTrue(replay.has("immediateEnd"));

        instance.handleProviderRequest("provider.runMessage", groupInput("another", "g2", "m1"));
        assertNotEquals(firstKey, request.get().requestId());
    }

    @Test
    void longGroupReplyKeepsItsRunAndQuoteAcrossUtf8Segments() {
        var transport = new FakeTransport();
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj().put("groupChatEnabled", true).put("groupTextSegmentBytes", 8), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config,
            stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>()),
            ignored -> transport);
        instance.activate().toCompletableFuture().join();
        instance.handleProviderRequest("provider.runMessage", groupInput("group-reply", "g1", "m-original"));

        String originalText = "一行\n🙂再一行\nsecond line";
        var envelope = reply("op-1", "task-1", false);
        var reply = envelope.packet();
        var event = new EventPacket(reply.version(), reply.packetId(), reply.type(), reply.createdAt(),
            reply.correlation(), reply.context(), reply.producer(), reply.source(), reply.occurredAt(), reply.order(),
            new EventPayload.MessageReady(new ChannelMessage("long", List.of(new ContentPart.Text("p", originalText)), null)));
        var delivery = new ChannelDelivery("1", envelope.deliveryId(), event, envelope.routing(), envelope.presentation(), List.of());
        assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(delivery, new DeliveryAttempt(1000)).toCompletableFuture().join());

        ObjectNode push = transport.calls.getLast().getValue();
        assertEquals("group-reply", push.path("runId").asText());
        JsonNode facts = push.path("facts");
        assertTrue(facts.size() > 3);
        var combined = new StringBuilder();
        Set<String> messages = new HashSet<>();
        Set<String> parts = new HashSet<>();
        for (int index = 0; index < facts.size(); index += 3) {
            var begin = facts.get(index);
            var text = facts.get(index + 1);
            var end = facts.get(index + 2);
            assertEquals("message.start", begin.path("type").asText());
            assertEquals("text.done", text.path("type").asText());
            assertEquals("message.done", end.path("type").asText());
            assertEquals(begin.path("messageId"), text.path("messageId"));
            assertEquals(begin.path("messageId"), end.path("messageId"));
            assertTrue(messages.add(text.path("messageId").asText()));
            assertTrue(parts.add(text.path("partId").asText()));
            var business = text.path("extParameters").path("businessExtParam");
            assertEquals("m-original", business.path("quoteMessageId").asText());
            assertEquals("alice", business.path("atList").get(0).asText());
            String segment = text.path("content").asText();
            assertTrue(segment.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 8);
            assertFalse(Character.isHighSurrogate(segment.charAt(segment.length() - 1)));
            combined.append(segment);
        }
        assertEquals(originalText, combined.toString());
    }

    @Test
    void longDirectReplyAndProactiveOutboundSegmentCleanlyAcrossUtf8AndNewlines() {
        var transport = new FakeTransport();
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj().put("groupTextSegmentBytes", 16), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config,
            stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>()),
            ignored -> transport);
        instance.activate().toCompletableFuture().join();
        instance.handleProviderRequest("provider.runMessage", runInput("dm-long").put("toolSessionId", "ses_dm_long"));

        // 1. Direct chat live reply prefers newline boundaries and preserves full UTF-8 content
        String directText = "第一行\n第二行\n超长无换行内容🙂结尾";
        var envelope = reply("op-1", "task-1", false);
        var base = envelope.packet();
        var event = new EventPacket(base.version(), base.packetId(), base.type(), base.createdAt(),
            base.correlation(), base.context(), base.producer(), base.source(), base.occurredAt(), base.order(),
            new EventPayload.MessageReady(new ChannelMessage("dm-msg", List.of(new ContentPart.Text("p", directText)), null)));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", envelope.deliveryId(), event, envelope.routing(), envelope.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join());

        ObjectNode push = transport.calls.getLast().getValue();
        assertEquals("dm-long", push.path("runId").asText());
        JsonNode facts = push.path("facts");
        assertTrue(facts.size() >= 6, facts.toString());
        var combined = new StringBuilder();
        List<String> segments = new ArrayList<>();
        for (int index = 0; index < facts.size(); index += 3) {
            assertEquals("message.start", facts.get(index).path("type").asText());
            assertEquals("text.done", facts.get(index + 1).path("type").asText());
            assertEquals("message.done", facts.get(index + 2).path("type").asText());
            String seg = facts.get(index + 1).path("content").asText();
            assertTrue(seg.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 16, seg);
            assertFalse(Character.isHighSurrogate(seg.charAt(seg.length() - 1)));
            segments.add(seg);
            combined.append(seg);
        }
        assertEquals(directText, combined.toString());
        assertEquals("第一行\n", segments.get(0));

        // 2. Proactive outbound notice also segments cleanly and keeps TEXT_MSG on every segment
        var noticeBase = reply(null, "task-out", true);
        var donePacket = new EventPacket("1", "ev-out-long", EventType.TASK_COMPLETED, noticeBase.packet().createdAt(),
            noticeBase.packet().correlation(), noticeBase.packet().context(), noticeBase.packet().producer(),
            noticeBase.packet().source(), noticeBase.packet().occurredAt(), null,
            new EventPayload.TaskCompleted(2L, List.of(), List.of(),
                new EventPayload.TaskCompletion("长任务", "段落一\n段落二\n段落三很长的内容", "main")));
        var pres = new ChannelDelivery.Presentation("长会话",
            new ChannelDelivery.Source("sws-1", "Cowork · 助手", "长会话", "长任务", "local", null),
            new ChannelDelivery.Notification("task_completed", "session_subscription", new ChannelDelivery.Navigation("open_source_session")));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-out-long", donePacket, noticeBase.routing(), pres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().join());

        ObjectNode outbound = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        JsonNode outFacts = outbound.path("facts");
        assertTrue(outFacts.size() >= 6, outFacts.toString());
        var outCombined = new StringBuilder();
        for (int index = 0; index < outFacts.size(); index += 3) {
            JsonNode textFact = outFacts.get(index + 1);
            String seg = textFact.path("content").asText();
            assertTrue(seg.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= 16, seg);
            assertEquals("TEXT_MSG", textFact.path("extParameters").path("businessExtParam").path("messageType").asText());
            outCombined.append(seg);
        }
        assertTrue(outCombined.toString().contains("段落一\n段落二\n段落三很长的内容"), outCombined.toString());
    }

    @Test
    void subsequentGroupInputDoesNotChangeTheDestinationOrTheOriginalReply() {
        var transport = new FakeTransport();
        var ingress = new AtomicReference<VerifiedIngress>();
        var request = new AtomicReference<IngressRequest>();
        var config = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj().put("groupChatEnabled", true), List.of());
        var instance = new BridgeRuntimeAdapterInstance(config,
            stubHost(ingress, request, new AtomicReference<>(), new AtomicReference<>(), req ->
                CompletableFuture.completedFuture(new ChannelResponse.Accepted(req.requestId(), req.requestId(), "task"))),
            ignored -> transport);
        instance.activate().toCompletableFuture().join();

        instance.handleProviderRequest("provider.runMessage", groupInput("first", "g1", "original"));
        String firstOperation = request.get().requestId();
        var originalDestination = ingress.get().externalReplyTarget().protocolData();
        var laterInput = groupInput("next", "g1", "new").put("toolSessionId", "session-later");
        ((ObjectNode) laterInput.path("context")).put("sendUserAccount", "bob");
        instance.handleProviderRequest("provider.runMessage", laterInput);
        assertEquals(originalDestination, ingress.get().externalReplyTarget().protocolData());

        var accepted = instance.deliver(reply(firstOperation, "task", false), new DeliveryAttempt(1000)).toCompletableFuture().join();
        assertInstanceOf(DeliveryReceipt.Accepted.class, accepted);
        var push = transport.calls.getLast().getValue();
        assertEquals("first", push.path("runId").asText());
        var business = push.path("facts").get(1).path("extParameters").path("businessExtParam");
        assertEquals("original", business.path("quoteMessageId").asText());
        assertEquals("alice", business.path("atList").get(0).asText());

        var terminal = reply(firstOperation, "task", true);
        transport.nextPushResponse.set(CompletableFuture.failedFuture(
            new BridgeRuntimeSidecarClient.SidecarRpcException("run_not_found", "original run closed")));
        var unknown = assertInstanceOf(DeliveryReceipt.Unknown.class,
            instance.deliver(terminal, new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertEquals(terminal.deliveryId(), unknown.deliveryId());
        assertEquals("first", transport.calls.getLast().getValue().path("runId").asText());
        int sentCalls = transport.calls.size();
        assertInstanceOf(DeliveryReceipt.Unknown.class,
            instance.deliver(terminal, new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertEquals(sentCalls, transport.calls.size());
        assertInstanceOf(DeliveryReceipt.Unknown.class,
            instance.deliver(reply("unknown-operation", "task", false), new DeliveryAttempt(1000)).toCompletableFuture().join());
        assertThrows(CompletionException.class, () -> instance.emitProactiveText("session-g1", "direct", "alice",
            "no group push", List.of(), null).toCompletableFuture().join());
        assertTrue(transport.calls.stream().noneMatch(call -> "outbound.emit".equals(call.getKey())));
    }

    private static ChannelDelivery reply(String operation, String task, boolean terminal) {
        Instant now = Instant.now();
        String flow = operation != null ? operation : task;
        String id = flow + (terminal ? "-end" : "-text");
        var packet = new EventPacket("1", id, terminal ? EventType.TASK_COMPLETED : EventType.MESSAGE_READY, now,
            Correlation.of(flow), new PacketContext("t", "w", "target", operation, task),
            new Producer(Layer.L2, "channel-l2"), new EventSource("resource", id), now, null,
            terminal ? new EventPayload.TaskCompleted(1, List.of(), List.of())
                : new EventPayload.MessageReady(new ChannelMessage("message", List.of(new ContentPart.Text("p", flow)), null)));
        return new ChannelDelivery("1", id, packet, new ChannelDelivery.Routing("welink-1", "dest-1", 1L),
            new ChannelDelivery.Presentation("CoWork"), List.of());
    }

    @Test
    void qrAuthPersistsCredentialsAndStartsRuntimeWithoutExposingSecrets() {
        AtomicReference<VerifiedIngress> ingressRef = new AtomicReference<>();
        AtomicReference<IngressRequest> reqRef = new AtomicReference<>();
        AtomicReference<String> secretRef = new AtomicReference<>();
        AtomicReference<ResolvedDestination> destRef = new AtomicReference<>();
        FakeTransport transport = new FakeTransport();

        AdapterInstanceConfig cfg = new AdapterInstanceConfig(
            "tenant-1", "workspace-1", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj().put("env", "uat").put("channel", "netlivecowork").put("groupChatEnabled", true),
            List.of()
        );
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg,
            stubHost(ingressRef, reqRef, secretRef, destRef),
            inst -> { transport.owner = inst; return transport; });

        instance.activate().toCompletableFuture().join();

        AuthSession pending = instance.beginAuth().toCompletableFuture().join();
        assertEquals(AuthSession.Status.PENDING, pending.status());
        assertInstanceOf(AuthSession.Presentation.Qr.class, pending.presentation());
        assertEquals("https://welink/qr/1", ((AuthSession.Presentation.Qr) pending.presentation()).value());

        // Simulate user confirming QR code on WeLink mobile app
        ObjectNode confirmedSnap = Json.obj()
            .put("authRef", pending.authRef())
            .put("type", "confirmed");
        confirmedSnap.set("credentials", Json.obj().put("ak", "ak-secret-1").put("sk", "sk-secret-1"));
        confirmedSnap.set("assistantInfo", Json.obj().put("name", "CoWork助手"));
        instance.handleSidecarNotification("auth.qrcode.snapshot", confirmedSnap);

        AuthSession done = instance.authStatus(pending.authRef()).toCompletableFuture().join();
        assertEquals(AuthSession.Status.COMPLETED, done.status());
        assertEquals("welink:welink-1", done.externalAccountKey());
        // Credentials persisted via SecretAccess and runtime.start invoked
        assertNotNull(secretRef.get());
        assertTrue(secretRef.get().contains("ak-secret-1"));
        assertTrue(transport.calls.stream().anyMatch(e -> "runtime.start".equals(e.getKey())
            && "ak-secret-1".equals(e.getValue().path("ak").asText())
            && "uat".equals(e.getValue().path("env").asText())));
    }

    @Test
    void groupChatUsesCurrentTextAndRepliesWithOriginalQuoteAndMention() {
        AtomicReference<VerifiedIngress> ingressRef = new AtomicReference<>();
        AtomicReference<IngressRequest> reqRef = new AtomicReference<>();
        AtomicReference<String> secretRef = new AtomicReference<>();
        AtomicReference<ResolvedDestination> destRef = new AtomicReference<>();
        FakeTransport transport = new FakeTransport();

        AdapterInstanceConfig cfg = new AdapterInstanceConfig(
            "tenant-1", "workspace-1", "welink-1", 1, 1L, 1L, "welink:welink-1",
            Json.obj().put("env", "prod").put("channel", "netlivecowork")
                .put("groupChatEnabled", true).put("ownerSubject", "host-welink"),
            List.of()
        );
        var decisionResult = new AtomicReference<Function<IngressRequest, ChannelResponse>>(request ->
            new ChannelResponse.Completed(request.requestId(), new OperationResult.InteractionRespond(
                ((ChannelOperation.InteractionRespond) request.operation()).payload().interactionRef())));
        AdapterHost host = stubHost(ingressRef, reqRef, secretRef, destRef, request ->
            CompletableFuture.completedFuture(request.operation() instanceof ChannelOperation.InteractionRespond
                ? decisionResult.get().apply(request)
                : new ChannelResponse.Accepted(request.requestId(), "op-1", "task-1")));
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg, host,
            inst -> { transport.owner = inst; return transport; });
        instance.activate().toCompletableFuture().join();

        // Group chat createSession + runMessage
        JsonNode created = instance.handleProviderRequest("provider.createSession", Json.obj()
            .set("extParameters", Json.obj()
                .set("platformExtParam", Json.obj()
                    .put("businessSessionDomain", "im")
                    .put("businessSessionType", "group")
                    .put("businessSessionId", "grp-99"))));
        String toolSessionId = created.path("toolSessionId").asText();
        assertTrue(toolSessionId.startsWith("ses_"));

        ObjectNode runInput = Json.obj()
            .put("traceId", "t1")
            .put("runId", "run-grp-1")
            .put("toolSessionId", toolSessionId)
            .put("text", "请帮我总结");
        runInput.set("context", Json.obj().put("sendUserAccount", "w3_bob")
            .put("assistantAccount", "bot-account").put("suppressReply", false));
        ObjectNode extParams = Json.obj();
        extParams.set("platformExtParam", Json.obj()
            .put("businessSessionDomain", "im")
            .put("businessSessionType", "group")
            .put("businessSessionId", "grp-99"));
        ObjectNode bizExt = Json.obj()
            .put("imGroupId", "grp-99")
            .put("businessMessageId", "msg-orig-77");
        bizExt.putArray("atList").add("bot-account");
        bizExt.set("chatHistory", Json.arr().add(Json.obj()
            .put("senderAccount", "w3_alice")
            .put("senderName", "Alice")
            .put("content", "部署已完成")
            .put("timestamp", 1700000000000L)
            .put("chatContentType", "TEXT_MSG")));
        extParams.set("businessExtParam", bizExt);
        runInput.set("extParameters", extParams);

        instance.handleProviderRequest("provider.runMessage", runInput);

        assertNotNull(ingressRef.get());
        assertEquals("w3_bob", ingressRef.get().externalSubject().key());
        assertEquals(VerifiedIngress.Audience.SHARED, ingressRef.get().externalReplyTarget().audience());
        assertEquals("welink-group", ingressRef.get().externalScope().namespace());
        assertEquals("grp-99", ingressRef.get().externalScope().key());
        var submitOp = (ChannelOperation.InputSubmit) reqRef.get().operation();
        String submittedText = ((ContentPart.Text) submitOp.content().getFirst()).text();
        assertEquals("请帮我总结", submittedText);
        assertEquals(ChannelOperation.Interpretation.LITERAL, submitOp.interpretation());

        // Deliver MessageReady + TaskCompleted back to WeLink
        Instant now = Instant.now();
        EventPacket msgPkt = new EventPacket("1", "ev-1", EventType.MESSAGE_READY, now,
            new Correlation("flow-1", "op-1"),
            new PacketContext("t", "w", "target-1", "op-1", "task-1"),
            new Producer(Layer.L2, "channel-l2"),
            new EventSource("be", "be-ev-1"), now, null,
            new EventPayload.MessageReady(new ChannelMessage("m1", List.of(new ContentPart.Text("p1", "总结如下")), null)));
        ChannelDelivery msgDel = new ChannelDelivery("1", "del-1", msgPkt,
            new ChannelDelivery.Routing("welink-1", "dest-1", 1L),
            new ChannelDelivery.Presentation("CoWork"), List.of());
        DeliveryReceipt r1 = instance.deliver(msgDel, new DeliveryAttempt(5000)).toCompletableFuture().join();
        assertInstanceOf(DeliveryReceipt.Accepted.class, r1);

        // Verify run.push carries quoteMessageId and atList
        ObjectNode pushCall = transport.calls.stream()
            .filter(e -> "run.push".equals(e.getKey()))
            .map(Map.Entry::getValue)
            .findFirst().orElseThrow();
        JsonNode textDone = pushCall.path("facts").get(1);
        assertEquals("text.done", textDone.path("type").asText());
        assertEquals("msg-orig-77", textDone.path("extParameters").path("businessExtParam").path("quoteMessageId").asText());
        assertEquals("w3_bob", textDone.path("extParameters").path("businessExtParam").path("atList").get(0).asText());

        var prompt=new InteractionPrompt.Approval(List.of(new ContentPart.Text("p","确认")),null,null);
        var card=new EventPacket("1","ev-card",EventType.INTERACTION_REQUIRED,now,msgPkt.correlation(),msgPkt.context(),
            msgPkt.producer(),msgPkt.source(),now,null,new EventPayload.InteractionRequired(new InteractionRequiredPayload("i1",1,null,prompt)));
        var delivery=new ChannelDelivery("1","del-card",card,msgDel.routing(),msgDel.presentation(),List.of());
        assertInstanceOf(DeliveryReceipt.Accepted.class,instance.deliver(delivery,new DeliveryAttempt(5000)).toCompletableFuture().join());
        String id=transport.calls.stream().filter(e->"run.push".equals(e.getKey()))
            .map(e->e.getValue().path("facts").findValue("permissionId")).filter(Objects::nonNull).findFirst().orElseThrow().textValue();
        var response=Json.obj().put("permissionId",id).put("reply","once");
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,()->instance.handleProviderRequest("provider.replyPermission",response));
        response.putObject("context").put("sendUserAccount","w3_reviewer").put("imGroupId", "wrong-room");
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,()->instance.handleProviderRequest("provider.replyPermission",response));
        response.putObject("context").put("sendUserAccount","w3_reviewer").put("imGroupId", "grp-99");
        response.put("reply", "always");
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,()->instance.handleProviderRequest("provider.replyPermission",response));
        response.put("reply", "once");
        var restarted = new BridgeRuntimeAdapterInstance(cfg, host, ignored -> new FakeTransport());
        restarted.activate().toCompletableFuture().join();
        var confirmedDecision = decisionResult.get();
        decisionResult.set(request -> new ChannelResponse.Completed(request.requestId(),
            new OperationResult.InteractionRespond("different-interaction")));
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,
            () -> restarted.handleProviderRequest("provider.replyPermission", response));
        decisionResult.set(confirmedDecision);
        assertTrue(restarted.handleProviderRequest("provider.replyPermission", response).path("applied").asBoolean());
        assertEquals("w3_reviewer",ingressRef.get().externalSubject().key());
        decisionResult.set(request -> ChannelResponse.rejected(request.requestId(),
            ChannelErrorCode.BINDING_CONFLICT, "Interaction revision changed"));
        response.put("reply", "reject");
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,
            () -> restarted.handleProviderRequest("provider.replyPermission", response));
        decisionResult.set(confirmedDecision);

        var choice = new QuestionItem.Input.ChoiceInput(true, true, List.of(
            QuestionItem.ChoiceOption.of("o-1", "SQLite"),
            new QuestionItem.ChoiceOption("o-2", "Postgres", "Shared database", true)));
        var question = new QuestionItem("q-1", List.of(new ContentPart.Text("text", "Which database?")), true, choice);
        var questions = new InteractionPrompt.Questions(List.of(), List.of(question), null);
        var questionCard = new EventPacket("1", "ev-questions", EventType.INTERACTION_REQUIRED, now,
            msgPkt.correlation(), msgPkt.context(), msgPkt.producer(), new EventSource("be", "be-questions"), now, null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-questions", 3, null, questions)));
        var questionDelivery = new ChannelDelivery("1", "del-questions", questionCard, msgDel.routing(),
            msgDel.presentation(), List.of());
        assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(questionDelivery, new DeliveryAttempt(5000)).toCompletableFuture().join());
        JsonNode ask = transport.calls.getLast().getValue().path("facts").get(1);
        assertEquals("question.ask", ask.path("type").asText());
        JsonNode shown = ask.path("questions").get(0);
        assertTrue(shown.path("multiSelect").asBoolean());
        assertEquals("Shared database", shown.path("options").get(1).path("description").asText());
        var answer = Json.obj().put("questionId", ask.path("questionId").asText());
        answer.putArray("answers").addArray().add("Postgres");
        answer.putObject("context").put("sendUserAccount", "w3_reviewer").put("imGroupId", "grp-99");
        assertTrue(restarted.handleProviderRequest("provider.replyQuestion", answer).path("applied").asBoolean());
        var decision = ((ChannelOperation.InteractionRespond) reqRef.get().operation()).payload();
        assertEquals("itx-questions", decision.interactionRef());
        assertEquals(3, decision.expectedRevision());
        var selected = (QuestionAnswer.ChoiceAnswer) ((InteractionResponse.Answer) decision.response()).answers().getFirst();
        assertEquals(List.of("o-2"), selected.optionIds());
    }

    @Test
    void privateMenuAdvertisesListAndGroupMenuOmitsPersonalNavigation() {
        var cfg=new AdapterInstanceConfig("t","w","e",1,1L,1L,"assistant",
            Json.obj().put("groupChatEnabled", true),List.of());
        var ingress=new AtomicReference<VerifiedIngress>();
        var instance=new BridgeRuntimeAdapterInstance(cfg,stubHost(ingress,new AtomicReference<>(),
            new AtomicReference<>(),new AtomicReference<>()), ignored -> new FakeTransport());
        var menu=instance.handleProviderRequest("provider.listSlashCommands",Json.obj()).path("slashCommands");
        var commands=new ArrayList<String>();
        menu.forEach(item -> commands.add(item.path("command").asText()));
        assertTrue(commands.contains("/list"));
        assertFalse(commands.contains("/sessions"));
        var group=Json.obj();
        group.putObject("extParameters").putObject("platformExtParam").put("businessSessionType","group").put("businessSessionId","group-1");
        assertTrue(instance.handleProviderRequest("provider.listSlashCommands",group).path("slashCommands").isEmpty());
        var session=instance.handleProviderRequest("provider.createSession",group);
        var message=groupInput("run-1", "group-1", "m1")
            .put("toolSessionId",session.path("toolSessionId").asText()).put("text","/list");
        instance.handleProviderRequest("provider.runMessage",message);
        assertEquals(VerifiedIngress.Audience.SHARED,ingress.get().externalReplyTarget().audience());
        assertEquals("group-1",ingress.get().externalScope().key());
    }

    @Test
    void managedRuntimeNeedsAnInstalledScriptAndNode(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var script=dir.resolve("sidecar.mjs");
        assertFalse(BridgeRuntimeSidecarClient.runtimeAvailable("node",script));
        java.nio.file.Files.createFile(script);
        assertFalse(BridgeRuntimeSidecarClient.runtimeAvailable(dir.resolve("missing-node").toString(),script));
    }

    @Test
    void activePushClientEnforcesBusinessDirectCookieRule() {
        WelinkActivePushClient client = new WelinkActivePushClient("https://welink.example.com", "soa-token-1");
        WelinkActivePushClient.PushRequest invalid = new WelinkActivePushClient.PushRequest(
            WelinkActivePushClient.AssistantKind.BUSINESS,
            WelinkActivePushClient.BusinessType.DIRECT,
            "l30024469",
            "pa_biz_1",
            "text.done",
            WelinkActivePushClient.textProperties("hello", "TEXT_MSG", List.of(), null),
            null, null, null, null
        );
        ChannelContractException ex = assertThrows(ChannelContractException.class, () -> client.push(invalid));
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT, ex.code());
        assertTrue(ex.getMessage().contains("Cookie"));
    }

    @Test
    void beginAuthReusesStoredCredentialsAfterDisconnectWithoutReScanningQr() throws Exception {
        FakeTransport transport = new FakeTransport();
        AtomicReference<String> storedSecret = new AtomicReference<>(Json.write(Json.obj()
            .put("ak", "ak-first")
            .put("sk", "sk-first")
            .put("assistantAccount", "bot-first")
            .put("assistantName", "First Assistant")));
        AdapterInstanceConfig cfg = new AdapterInstanceConfig("t", "w", "welink-reuse", 1, 1L, 1L, null,
            Json.obj().put("env", "prod").put("channel", "netlivecowork"), List.of());
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg,
            stubHost(new AtomicReference<>(), new AtomicReference<>(), storedSecret, new AtomicReference<>()),
            ignored -> transport);
        transport.owner = instance;

        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        instance.disconnect(1L, StopReason.DISABLED).toCompletableFuture().get(5, TimeUnit.SECONDS);
        transport.calls.clear();

        AuthSession session = instance.beginAuth().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(AuthSession.Status.COMPLETED, session.status());
        assertEquals("welink:welink-reuse", session.externalAccountKey());
        assertTrue(transport.calls.stream().noneMatch(e -> "auth.qrcode.run".equals(e.getKey())));
        assertTrue(transport.calls.stream().anyMatch(e -> "runtime.start".equals(e.getKey())
            && "ak-first".equals(e.getValue().path("ak").asText())));
    }

    @Test
    void directQuestionReplyKeepsStableDestinationAndStreamsResumedReplyIntoOriginalRun() throws Exception {
        FakeTransport transport = new FakeTransport();
        AtomicReference<VerifiedIngress> ingressRef = new AtomicReference<>();
        AtomicReference<IngressRequest> reqRef = new AtomicReference<>();
        AtomicReference<ResolvedDestination> destRef = new AtomicReference<>();
        AtomicReference<String> nextOp = new AtomicReference<>("op-initial");

        AdapterInstanceConfig cfg = new AdapterInstanceConfig("t", "w", "welink-dm", 1, 1L, 1L, "welink:dm",
            Json.obj().put("env", "prod").put("channel", "NetLIVE Cowork"), List.of());
        AdapterHost host = stubHost(ingressRef, reqRef, new AtomicReference<>(Json.write(Json.obj()
            .put("ak", "ak-1").put("sk", "sk-1"))), destRef,
            request -> CompletableFuture.completedFuture(new ChannelResponse.Accepted(
                request.requestId(), nextOp.get(), "task-dm-1")));
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg, host, ignored -> transport);
        transport.owner = instance;
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        ObjectNode msg = Json.obj()
            .put("runId", "run-dm-1")
            .put("toolSessionId", "ses-dm-1")
            .put("text", "请帮我决定部署方案");
        msg.putObject("context").put("sendUserAccount", "n00972691");
        ObjectNode ext = msg.putObject("extParameters");
        ext.putObject("platformExtParam")
            .put("businessSessionDomain", "im")
            .put("businessSessionType", "direct")
            .put("businessSessionId", "n00972691");
        ext.putObject("businessExtParam").put("businessMessageId", "wl-msg-1001");

        instance.handleProviderRequest("provider.runMessage", msg);
        JsonNode initialProto = ingressRef.get().externalReplyTarget().protocolData().deepCopy();
        assertTrue(initialProto.path("businessMessageId").isMissingNode(),
            "Direct chat destination protocolData must not include per-message businessMessageId");

        Instant now = Instant.now();
        var choice = new QuestionItem.Input.ChoiceInput(false, true, List.of(
            QuestionItem.ChoiceOption.of("o-1", "方案 A"),
            QuestionItem.ChoiceOption.of("o-2", "方案 B")));
        var prompt = new InteractionPrompt.Questions(List.of(), List.of(
            new QuestionItem("q-1", List.of(new ContentPart.Text("t", "选哪个方案？")), true, choice)), null);
        var askPacket = new EventPacket("1", "ev-ask", EventType.INTERACTION_REQUIRED, now,
            Correlation.of("flow-dm-1"), new PacketContext("t", "w", "tgt-1", "op-initial", "task-dm-1"),
            new Producer(Layer.L2, "l2"), new EventSource("be", "be-ask"), now, null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-dm-1", 5, null, prompt)));
        var routing = new ChannelDelivery.Routing("welink-dm", "dest-1", 1L);
        var presentation = new ChannelDelivery.Presentation("CoWork");

        var askReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(new ChannelDelivery("1", "del-ask", askPacket, routing, presentation, List.of()),
                new DeliveryAttempt(5000)).toCompletableFuture().join());
        assertTrue(askReceipt.receiptRef().startsWith("wl-run-run-dm-1-"));
        String questionId = transport.calls.getLast().getValue().path("facts").get(1).path("questionId").asText();

        nextOp.set("op-answer");
        ObjectNode replyReq = Json.obj().put("questionId", questionId);
        replyReq.putArray("answers").addArray().add("方案 B");
        replyReq.putObject("context").put("sendUserAccount", "n00972691");
        assertTrue(instance.handleProviderRequest("provider.replyQuestion", replyReq).path("applied").asBoolean());
        assertEquals(initialProto, ingressRef.get().externalReplyTarget().protocolData(),
            "Card reply must keep the exact same destination protocolData so destination_revision does not bump");

        transport.calls.clear();
        var resumedMsg = new EventPacket("1", "ev-resumed", EventType.MESSAGE_READY, now,
            Correlation.of("flow-dm-1"), new PacketContext("t", "w", "tgt-1", "op-answer", "task-dm-1"),
            new Producer(Layer.L2, "l2"), new EventSource("be", "be-resumed"), now, null,
            new EventPayload.MessageReady(new ChannelMessage("msg-resumed",
                List.of(new ContentPart.Text("p1", "已按方案 B 完成。")), null)));
        var resumedReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(new ChannelDelivery("1", "del-resumed", resumedMsg, routing, presentation, List.of()),
                new DeliveryAttempt(5000)).toCompletableFuture().join());
        assertTrue(resumedReceipt.receiptRef().startsWith("wl-run-run-dm-1-"),
            "Resumed message for op-answer must stream into original active run");

        var donePkt = new EventPacket("1", "ev-done", EventType.TASK_COMPLETED, now,
            Correlation.of("flow-dm-1"), new PacketContext("t", "w", "tgt-1", "op-answer", "task-dm-1"),
            new Producer(Layer.L2, "l2"), new EventSource("be", "be-done"), now, null,
            new EventPayload.TaskCompleted(2, List.of("msg-resumed"), List.of()));
        var doneReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(new ChannelDelivery("1", "del-done", donePkt, routing, presentation, List.of()),
                new DeliveryAttempt(5000)).toCompletableFuture().join());
        assertTrue(doneReceipt.receiptRef().startsWith("wl-run-run-dm-1-"));
        assertTrue(transport.calls.stream().noneMatch(call -> "outbound.emit".equals(call.getKey())));
    }

    @Test
    void rejectOnlyApprovalDowngradesToHonestTextWithSourceLabelInsteadOfPermissionCard() throws Exception {
        FakeTransport transport = new FakeTransport();
        AtomicReference<VerifiedIngress> ingressRef = new AtomicReference<>();
        AtomicReference<IngressRequest> reqRef = new AtomicReference<>();
        AtomicReference<ResolvedDestination> destRef = new AtomicReference<>();

        AdapterInstanceConfig cfg = new AdapterInstanceConfig("t", "w", "welink-bash", 1, 1L, 1L, "welink:bash",
            Json.obj().put("env", "prod").put("channel", "NetLIVE Cowork"), List.of());
        AdapterHost host = stubHost(ingressRef, reqRef, new AtomicReference<>(Json.write(Json.obj()
            .put("ak", "ak-1").put("sk", "sk-1"))), destRef,
            request -> CompletableFuture.completedFuture(new ChannelResponse.Accepted(
                request.requestId(), "op-bash", "task-bash")));
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg, host, ignored -> transport);
        transport.owner = instance;
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        ObjectNode msg = Json.obj().put("runId", "run-bash").put("toolSessionId", "ses-bash").put("text", "删掉旧日志");
        msg.putObject("context").put("sendUserAccount", "n00972691");
        msg.putObject("extParameters").putObject("platformExtParam")
            .put("businessSessionDomain", "im").put("businessSessionType", "direct").put("businessSessionId", "n00972691");
        instance.handleProviderRequest("provider.runMessage", msg);

        Instant now = Instant.now();
        var approval = new InteractionPrompt.Approval(
            List.of(new ContentPart.Text("t", "命令执行包含以下需谨慎的操作：\n- rm：删除文件或目录，删除后通常无法恢复")),
            new InteractionPrompt.Approval.Operation("fs:bash_exec", Json.obj(), null),
            java.util.Set.of(InteractionPrompt.AllowedResponse.REJECT));
        var askPacket = new EventPacket("1", "ev-bash-ask", EventType.INTERACTION_REQUIRED, now,
            Correlation.of("flow-bash"), new PacketContext("t", "w", "tgt-1", "op-bash", "task-bash"),
            new Producer(Layer.L2, "l2"), new EventSource("be", "be-bash-ask"), now, null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-bash", 3, null, approval)));
        var routing = new ChannelDelivery.Routing("welink-bash", "dest-1", 1L);
        var presentation = new ChannelDelivery.Presentation("生产运维会话");

        instance.deliver(new ChannelDelivery("1", "del-bash", askPacket, routing, presentation, List.of()),
            new DeliveryAttempt(5000)).toCompletableFuture().join();

        JsonNode facts = transport.calls.getLast().getValue().path("facts");
        for (JsonNode fact : facts) {
            assertNotEquals("permission.ask", fact.path("type").asText(),
                "Reject-only approval must never emit permission.ask card with Approve button");
        }
        String text = facts.get(1).path("content").asText();
        assertTrue(text.contains("[生产运维会话]"), text);
        assertTrue(text.contains("fs:bash_exec"), text);
        assertTrue(text.contains("删除文件或目录"), text);
        assertTrue(text.contains("/reject"), text);
    }

    @Test
    void directCardPersistsAcrossRestartAndEnforcesSenderAndAccountBindingEpoch() throws Exception {
        AtomicReference<VerifiedIngress> ingressRef = new AtomicReference<>();
        AtomicReference<IngressRequest> reqRef = new AtomicReference<>();
        AtomicReference<ResolvedDestination> destRef = new AtomicReference<>();
        AdapterHost sharedHost = stubHost(ingressRef, reqRef, new AtomicReference<>(Json.write(Json.obj()
            .put("ak", "ak-1").put("sk", "sk-1"))), destRef,
            request -> CompletableFuture.completedFuture(new ChannelResponse.Accepted(
                request.requestId(), "op-restored", "task-1")));

        AdapterInstanceConfig cfgEpoch1 = new AdapterInstanceConfig("t", "w", "welink-dm", 1, 1L, 1L, "welink:dm",
            Json.obj().put("env", "prod").put("channel", "NetLIVE Cowork"), List.of());
        FakeTransport transport1 = new FakeTransport();
        BridgeRuntimeAdapterInstance instance1 = new BridgeRuntimeAdapterInstance(cfgEpoch1, sharedHost, ignored -> transport1);
        transport1.owner = instance1;
        instance1.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        ObjectNode msg = Json.obj().put("runId", "run-1").put("toolSessionId", "ses-1").put("text", "选择");
        msg.putObject("context").put("sendUserAccount", "alice");
        msg.putObject("extParameters").putObject("platformExtParam")
            .put("businessSessionDomain", "im").put("businessSessionType", "direct").put("businessSessionId", "alice");
        instance1.handleProviderRequest("provider.runMessage", msg);

        Instant now = Instant.now();
        var choice = new QuestionItem.Input.ChoiceInput(false, false, List.of(
            QuestionItem.ChoiceOption.of("o-1", "选项1")));
        var prompt = new InteractionPrompt.Questions(List.of(), List.of(
            new QuestionItem("q-1", List.of(new ContentPart.Text("t", "选哪一个？")), true, choice)), null);
        var askPacket = new EventPacket("1", "ev-ask", EventType.INTERACTION_REQUIRED, now,
            Correlation.of("flow-1"), new PacketContext("t", "w", "tgt-1", "op-restored", "task-1"),
            new Producer(Layer.L2, "l2"), new EventSource("be", "be-ask"), now, null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-persist", 2, null, prompt)));
        instance1.deliver(new ChannelDelivery("1", "del-1", askPacket,
            new ChannelDelivery.Routing("welink-dm", "dest-1", 1L), new ChannelDelivery.Presentation("CoWork"), List.of()),
            new DeliveryAttempt(5000)).toCompletableFuture().join();
        String questionId = transport1.calls.getLast().getValue().path("facts").get(1).path("questionId").asText();

        // New instance with changed accountBindingEpoch must reject restored card
        AdapterInstanceConfig cfgEpoch2 = new AdapterInstanceConfig("t", "w", "welink-dm", 1, 1L, 2L, "welink:dm",
            Json.obj().put("env", "prod").put("channel", "NetLIVE Cowork"), List.of());
        BridgeRuntimeAdapterInstance wrongEpoch = new BridgeRuntimeAdapterInstance(cfgEpoch2, sharedHost, ignored -> new FakeTransport());
        wrongEpoch.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        ObjectNode reply = Json.obj().put("questionId", questionId);
        reply.putArray("answers").addArray().add("选项1");
        reply.putObject("context").put("sendUserAccount", "alice");
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,
            () -> wrongEpoch.handleProviderRequest("provider.replyQuestion", reply));

        // Fresh restarted instance with same epoch rejects different sender, accepts SDK reply without context
        BridgeRuntimeAdapterInstance restarted = new BridgeRuntimeAdapterInstance(cfgEpoch1, sharedHost, ignored -> new FakeTransport());
        restarted.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);
        ObjectNode wrongSender = Json.obj().put("questionId", questionId);
        wrongSender.putArray("answers").addArray().add("选项1");
        wrongSender.putObject("context").put("sendUserAccount", "bob");
        assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class,
            () -> restarted.handleProviderRequest("provider.replyQuestion", wrongSender));

        // Real @wecode/bridge-runtime-sdk replyQuestion payload has only traceId, questionId, answers (no context)
        ObjectNode sdkReplyWithoutContext = Json.obj().put("traceId", "tr-1").put("questionId", questionId);
        sdkReplyWithoutContext.putArray("answers").addArray().add("选项1");
        assertTrue(restarted.handleProviderRequest("provider.replyQuestion", sdkReplyWithoutContext).path("applied").asBoolean());
        assertEquals("alice", ingressRef.get().externalSubject().key());
        assertNull(sharedHost.protocolState().get("welink-card-" + questionId).toCompletableFuture().join());
    }

    @Test
    void groupBindAcceptsLeadingMentionAndBusinessSessionIdFallbackAndGroupProactivePush() throws Exception {
        AdapterInstanceConfig cfg = new AdapterInstanceConfig("t", "w", "welink-grp", 1, 1L, 1L, "welink:grp",
            Json.obj().put("env", "prod").put("channel", "NetLIVE Cowork")
                .put("groupChatEnabled", true)
                .put("groupIncludeChatHistory", true), List.of());
        FakeTransport transport = new FakeTransport();
        AtomicReference<String> boundGroup = new AtomicReference<>();
        AtomicReference<String> boundCode = new AtomicReference<>();
        AtomicReference<IngressRequest> submittedReq = new AtomicReference<>();
        AdapterHost baseHost = stubHost(new AtomicReference<>(), submittedReq,
            new AtomicReference<>("{\"ak\":\"a\",\"sk\":\"s\",\"assistantAccount\":\"pa_bot\"}"),
            new AtomicReference<>(),
            request -> CompletableFuture.completedFuture(new ChannelResponse.Accepted(request.requestId(), "op-grp-1", "task-1")));
        AdapterHost host = new AdapterHost(
            new IngressPort() {
                @Override public CompletionStage<IngressResolution> resolve(VerifiedIngress ingress) {
                    return baseHost.ingress().resolve(ingress);
                }
                @Override public CompletionStage<ChannelResponse> submit(String admissionRef, IngressRequest request) {
                    return baseHost.ingress().submit(admissionRef, request);
                }
                @Override public CompletionStage<ChannelResponse> lookup(String admissionRef, String requestId) {
                    return baseHost.ingress().lookup(admissionRef, requestId);
                }
                @Override public CompletionStage<ChannelOperation> resolveAction(String admissionRef, String actionRef) {
                    return baseHost.ingress().resolveAction(admissionRef, actionRef);
                }
                @Override public CompletionStage<Void> connectWeLinkGroup(String groupId, String account, String code) {
                    boundGroup.set(groupId);
                    boundCode.set(code);
                    return CompletableFuture.completedFuture(null);
                }
            },
            baseHost.events(), baseHost.secrets(), baseHost.protocolState(), baseHost.destinations(),
            baseHost.files(), baseHost.dispositions(), baseHost.inbox()
        );
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg, host, ignored -> transport);
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        // 1. @CoWork助手\u2005/group-bind <code> with platformExtParam.businessSessionId fallback (no imGroupId)
        ObjectNode bindMsg = Json.obj().put("runId", "run-bind").put("toolSessionId", "ses-g1")
            .put("text", "@CoWork助手\u2005/group-bind abc12345678901234567");
        ObjectNode bindExt = bindMsg.putObject("extParameters");
        bindExt.putObject("platformExtParam").put("businessSessionDomain", "im")
            .put("businessSessionType", "group").put("businessSessionId", "grp-fallback-1");
        ObjectNode bindBiz = bindExt.putObject("businessExtParam").put("businessMessageId", "m-bind-1");
        bindBiz.putArray("atList").add("pa_bot");
        bindMsg.putObject("context").put("sendUserAccount", "alice"); // assistantAccount omitted -> falls back to cachedCredentials
        JsonNode bindRes = instance.handleProviderRequest("provider.runMessage", bindMsg);
        assertEquals("completed", bindRes.path("immediateEnd").path("outcome").asText());
        assertEquals("grp-fallback-1", boundGroup.get());
        assertEquals("abc12345678901234567", boundCode.get());

        // 2. Opt-in groupIncludeChatHistory enriches prompt with ChatHistoryItem[]
        ObjectNode chatMsg = Json.obj().put("runId", "run-hist").put("toolSessionId", "ses-g1").put("text", "总结一下");
        ObjectNode chatExt = chatMsg.putObject("extParameters");
        chatExt.putObject("platformExtParam").put("businessSessionDomain", "im")
            .put("businessSessionType", "group").put("businessSessionId", "grp-fallback-1");
        ObjectNode chatBiz = chatExt.putObject("businessExtParam").put("businessMessageId", "m-chat-1");
        chatBiz.putArray("atList").add("pa_bot");
        chatBiz.putArray("chatHistory").addObject().put("senderAccount", "bob").put("senderName", "Bob").put("content", "方案A已就绪");
        chatMsg.putObject("context").put("assistantAccount", "pa_bot").put("sendUserAccount", "bob");
        instance.handleProviderRequest("provider.runMessage", chatMsg);
        var submitted = (ChannelOperation.InputSubmit) submittedReq.get().operation();
        String text = ((ContentPart.Text) submitted.content().getFirst()).text();
        assertTrue(text.contains("Bob: 方案A已就绪"), text);
        assertTrue(text.contains("总结一下"), text);

        // 3. Authorized group proactive push emits outbound.emit with businessPush.businessType=group
        JsonNode pushed = instance.emitGroupProactiveText("grp-fallback-1", "构建已通过", List.of("bob"), "m-chat-1")
            .toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(pushed.path("runId").asText().isBlank());
        ObjectNode outboundCall = transport.calls.stream()
            .filter(e -> "outbound.emit".equals(e.getKey()))
            .map(Map.Entry::getValue)
            .findFirst().orElseThrow();
        assertEquals("group", outboundCall.path("businessPush").path("businessType").asText());
        assertEquals("grp-fallback-1", outboundCall.path("businessPush").path("businessId").asText());
        assertEquals("m-chat-1", outboundCall.path("facts").get(1).path("extParameters").path("businessExtParam").path("quoteMessageId").asText());
        assertEquals("bob", outboundCall.path("facts").get(1).path("extParameters").path("businessExtParam").path("atList").get(0).asText());
    }

    @Test
    void operationResultsRenderNamesAndLocationsWithoutInternalIds() throws Exception {
        AtomicReference<OperationResult> nextResult = new AtomicReference<>();
        AdapterInstanceConfig cfg = new AdapterInstanceConfig("t", "w", "welink-render", 1, 1L, 1L, "welink:render",
            Json.obj().put("env", "prod").put("channel", "netlivecowork"), List.of());
        AdapterHost host = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            req -> CompletableFuture.completedFuture(new ChannelResponse.Completed(req.requestId(), nextResult.get())));
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg, host, ignored -> new FakeTransport());
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        var localWs = new SessionWorkspace("sws-local-1234567890", "Demo", true, "local");
        var cloudWs = new SessionWorkspace("sws-cloud-abcdef1234", "Demo", true, "cloud");

        // 1. /workspaces shows name + [本地]/[云端], never sws-
        nextResult.set(new OperationResult.WorkspaceList(List.of(localWs, cloudWs),
            new NavigationSelection("scope-1", null, null, 1L)));
        String wsText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-ws")));
        assertTrue(wsText.contains("1. Demo [本地]\n"), wsText);
        assertTrue(wsText.contains("2. Demo [云端]\n"), wsText);
        assertFalse(wsText.contains("sws-"), wsText);

        // 2. /workspace shows cached name + location, never sws-
        nextResult.set(new OperationResult.WorkspaceSelect(new NavigationSelection("scope-1", cloudWs.sessionWorkspaceRef(), null, 2L)));
        String wsSelText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-ws-sel")));
        assertEquals("已选择工作区：Demo [云端]。\n下一步：发送 /list 查看会话并用 /use 序号 切换，或发送 /new 首条消息 新建会话。", wsSelText);
        assertFalse(wsSelText.contains("sws-"), wsSelText);

        // Uncached /workspace fallback does not expose sws-
        nextResult.set(new OperationResult.WorkspaceSelect(new NavigationSelection("scope-1", "sws-uncached-999", null, 3L)));
        String wsSelUncached = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-ws-sel-miss")));
        assertEquals("已选择工作区。\n下一步：发送 /list 查看会话并用 /use 序号 切换，或发送 /new 首条消息 新建会话。", wsSelUncached);
        assertFalse(wsSelUncached.contains("sws-"), wsSelUncached);

        // 3. /list shows name + [本地]/[云端] (or plain name without workspace), never target-
        var localSession = new SessionSummary("target-local-1111", "日报", null, true, null, localWs);
        var cloudSession = new SessionSummary("target-cloud-2222", "方案", null, true, null, cloudWs);
        var plainSession = SessionSummary.of("target-plain-3333", "临时对话");
        nextResult.set(new OperationResult.SessionList(List.of(localSession, cloudSession, plainSession), null));
        String listText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-list")));
        assertTrue(listText.contains("1. 日报 [本地]\n"), listText);
        assertTrue(listText.contains("2. 方案 [云端]\n"), listText);
        assertTrue(listText.contains("3. 临时对话\n"), listText);
        assertFalse(listText.contains("target-"), listText);

        // 4. /use shows cached session name + location, never target-
        nextResult.set(new OperationResult.SessionSelect("scope-1", cloudSession.targetRef(), 4L, cloudWs.sessionWorkspaceRef()));
        String useText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-use")));
        assertEquals("已切换当前目标会话：方案 [云端]。\n现在可以直接发送消息开始对话。", useText);
        assertFalse(useText.contains("target-"), useText);

        // Uncached /use fallback does not expose target-
        nextResult.set(new OperationResult.SessionSelect("scope-1", "target-uncached-999", 5L, null));
        String useUncached = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-use-miss")));
        assertEquals("已切换当前目标会话。\n现在可以直接发送消息开始对话。", useUncached);
        assertFalse(useUncached.contains("target-"), useUncached);

        // 5. /new shows created session name + location, never target-
        var createdSession = new SessionSummary("target-created-4444", "新任务", null, true, null, cloudWs);
        nextResult.set(new OperationResult.SessionCreate(createdSession,
            new NavigationSelection("scope-1", cloudWs.sessionWorkspaceRef(), createdSession.targetRef(), 6L)));
        String createText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-new")));
        assertEquals("已创建并切换到新会话：新任务 [云端]", createText);
        assertFalse(createText.contains("target-"), createText);

        // 6. SelectionGet shows cached session name + location, and uncached fallback hides target-
        nextResult.set(new OperationResult.SelectionGet(new NavigationSelection("scope-1", cloudWs.sessionWorkspaceRef(), createdSession.targetRef(), 6L)));
        String selText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-sel")));
        assertEquals("当前目标会话：新任务 [云端]", selText);
        assertFalse(selText.contains("target-"), selText);

        nextResult.set(new OperationResult.SelectionGet(new NavigationSelection("scope-1", null, "target-uncached-888", 7L)));
        String selUncached = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-sel-miss")));
        assertEquals("当前已绑定目标会话。", selUncached);
        assertFalse(selUncached.contains("target-"), selUncached);

        // 7. /status (SessionGet) renders workspace, session and execution status instead of generic completion
        var statusSession = new SessionSummary("target-created-4444", "新任务", null, true,
            new com.netlivecowork.channel.contract.SessionExecutionState("interrupted", 1L, Instant.now()), cloudWs);
        nextResult.set(new OperationResult.SessionGet(statusSession));
        String statusText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-status")));
        assertTrue(statusText.contains("当前工作区：Demo [云端]"), statusText);
        assertTrue(statusText.contains("当前会话：新任务 [云端]"), statusText);
        assertTrue(statusText.contains("/resume"), statusText);
        assertFalse(statusText.contains("target-"), statusText);
    }

    @Test
    void englishLocaleAdaptsSlashCommandsOperationResultsAndCachedLocationTags() throws Exception {
        AtomicReference<OperationResult> nextResult = new AtomicReference<>();
        AtomicReference<com.netlivecowork.channel.contract.ChannelLocale> activeLocale =
            new AtomicReference<>(com.netlivecowork.channel.contract.ChannelLocale.ZH);
        AdapterInstanceConfig cfg = new AdapterInstanceConfig("t", "w", "welink-i18n", 1, 1L, 1L, "welink:i18n",
            Json.obj().put("env", "prod").put("channel", "netlivecowork"), List.of());
        AdapterHost baseHost = stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
            req -> CompletableFuture.completedFuture(new ChannelResponse.Completed(req.requestId(), nextResult.get())));
        IngressPort localeAwareIngress = new IngressPort() {
            @Override public CompletionStage<IngressResolution> resolve(VerifiedIngress input) { return baseHost.ingress().resolve(input); }
            @Override public CompletionStage<ChannelResponse> submit(String admissionRef, IngressRequest request) { return baseHost.ingress().submit(admissionRef, request); }
            @Override public CompletionStage<ChannelResponse> lookup(String admissionRef, String requestId) { return baseHost.ingress().lookup(admissionRef, requestId); }
            @Override public CompletionStage<ChannelOperation> resolveAction(String admissionRef, String actionRef) { return baseHost.ingress().resolveAction(admissionRef, actionRef); }
            @Override public CompletionStage<com.netlivecowork.channel.contract.ChannelLocale> resolveLocale(String externalSubjectKey) {
                return CompletableFuture.completedFuture(activeLocale.get());
            }
        };
        AdapterHost host = new AdapterHost(localeAwareIngress, baseHost.events(), baseHost.secrets(),
            baseHost.protocolState(), baseHost.destinations(), baseHost.files(), baseHost.dispositions(), baseHost.inbox());
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg, host, ignored -> new FakeTransport());
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        var cloudWs = new SessionWorkspace("sws-cloud-en", "Demo", true, "cloud");

        // Cache workspace in ZH first, then switch to EN and verify location tag updates to [Cloud]
        nextResult.set(new OperationResult.WorkspaceList(List.of(cloudWs),
            new NavigationSelection("scope-1", null, null, 1L)));
        String zhWs = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-zh-ws")));
        assertTrue(zhWs.contains("1. Demo [云端]"), zhWs);

        activeLocale.set(com.netlivecowork.channel.contract.ChannelLocale.EN);

        // Slash commands are returned in English and include /lang & /help
        JsonNode slash = instance.handleProviderRequest("provider.listSlashCommands", Json.obj());
        List<String> commands = new ArrayList<>();
        String workspacesDesc = "";
        for (JsonNode item : slash.path("slashCommands")) {
            String cmd = item.path("command").asText();
            commands.add(cmd);
            if ("/workspaces".equals(cmd)) workspacesDesc = item.path("description").asText();
        }
        assertTrue(commands.contains("/lang"), commands.toString());
        assertTrue(commands.contains("/help"), commands.toString());
        assertTrue(workspacesDesc.contains("Step 1"), workspacesDesc);

        // /lang confirmation
        nextResult.set(new OperationResult.LocaleSet("en", true));
        String langText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-lang-en")));
        assertTrue(langText.contains("Language switched to English"), langText);

        // Cached workspace now renders with [Cloud] in English and next-step hints
        nextResult.set(new OperationResult.WorkspaceSelect(new NavigationSelection("scope-1", cloudWs.sessionWorkspaceRef(), null, 2L)));
        String enWsSel = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-en-ws-sel")));
        assertTrue(enWsSel.contains("Selected workspace: Demo [Cloud]."), enWsSel);
        assertTrue(enWsSel.contains("/list") && enWsSel.contains("/new <first message>"), enWsSel);

        // /status renders in English
        var session = new SessionSummary("target-en-1", "Daily Report", null, true,
            new com.netlivecowork.channel.contract.SessionExecutionState("idle", 1L, Instant.now()), cloudWs);
        nextResult.set(new OperationResult.SessionGet(session));
        String enStatus = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-en-status")));
        assertTrue(enStatus.contains("Workspace: Demo [Cloud]"), enStatus);
        assertTrue(enStatus.contains("Session: Daily Report [Cloud]"), enStatus);
        assertTrue(enStatus.contains("Status: Idle"), enStatus);

        // /help renders CommandHelp payload directly
        nextResult.set(new OperationResult.CommandHelp(
            com.netlivecowork.channel.contract.ChannelMessages.help(com.netlivecowork.channel.contract.ChannelLocale.EN)));
        String enHelp = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-en-help")));
        assertTrue(enHelp.contains("Getting started:") && enHelp.contains("/lang zh|en") && enHelp.contains("/switch"), enHelp);
    }

    @Test
    void proactiveWaitingReplyAndSubscriptionCardRenderFullSourceAndSwitchHint() throws Exception {
        var transport = new FakeTransport();
        var nextResult = new AtomicReference<OperationResult>();
        var cfg = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1", Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(cfg,
            stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
                req -> CompletableFuture.completedFuture(new ChannelResponse.Completed(req.requestId(), nextResult.get()))),
            ignored -> transport);
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        // Register real DM toolSessionId
        instance.handleProviderRequest("provider.runMessage", runInput("r-init").put("toolSessionId", "ses_dm_switch"));

        // 1. Waiting-reply subscription notice (not current session) shows [Local] workspace / session + waiting status + /switch hint
        var base = reply(null, "task-wait-1", true);
        var waitPacket = new EventPacket("1", "ev-wait-sub", EventType.TASK_WAITING, base.packet().createdAt(),
            base.packet().correlation(),
            new PacketContext("t", "w", "target-wait-local", null, "task-wait-1"),
            base.packet().producer(), base.packet().source(), base.packet().occurredAt(), null,
            new EventPayload.TaskWaiting(12L, "interaction_required",
                new EventPayload.TaskCompletion("重构登录页", "需要走 JWT 还是 Session？", "main")));
        var waitPres = new ChannelDelivery.Presentation("登录页重构",
            new ChannelDelivery.Source("sws-local", "Cowork · 研发助手", "登录页重构", "重构登录页", "local", null),
            new ChannelDelivery.Notification("task_waiting", "session_subscription", new ChannelDelivery.Navigation("open_source_session")));
        var waitDelivery = new ChannelDelivery("1", "del-wait-sub", waitPacket, base.routing(), waitPres, List.of());
        var waitRes = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(waitDelivery, new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(waitRes.receiptRef().startsWith("wl-out-run_"));

        var outbound1 = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        String noticeText = outbound1.path("facts").toString();
        assertTrue(noticeText.contains("[本地] Cowork · 研发助手 / 登录页重构"), noticeText);
        assertTrue(noticeText.contains("主任务 · 等待你的回复"), noticeText);
        assertTrue(noticeText.contains("需要走 JWT 还是 Session？"), noticeText);
        assertTrue(noticeText.contains("/switch"), noticeText);

        // 2. Cached source label lets subsequent /switch display session name + [本地]
        nextResult.set(new OperationResult.SessionSelect("scope-1", "target-wait-local", 3L, "sws-local"));
        String switchedText = extractImmediateText(instance.handleProviderRequest("provider.runMessage", runInput("r-sw").put("text", "/switch")));
        assertTrue(switchedText.contains("登录页重构 [本地]"), switchedText);

        // 3. Another reminder for the now-selected session says already in session (no redundant /switch)
        var waitDelivery2 = new ChannelDelivery("1", "del-wait-sub-2", waitPacket, base.routing(), waitPres, List.of());
        assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(waitDelivery2, new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var outbound2 = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        assertTrue(outbound2.path("facts").toString().contains("当前已在此会话中，可直接回复继续"), outbound2.path("facts").toString());

        // 4. Proactive subscription question card includes [云端] workspace / session header
        var qPrompt = new InteractionPrompt.Questions(
            List.of(),
            List.of(new QuestionItem("q1",
                List.of(new ContentPart.Text("qt", "选择发布环境？")),
                true,
                new QuestionItem.Input.ChoiceInput(false, false, List.of(new QuestionItem.ChoiceOption("o1", "生产", "prod", false))))),
            Set.of(InteractionPrompt.AllowedResponse.ANSWER));
        var cardPacket = new EventPacket("1", "ev-card-cloud", EventType.INTERACTION_REQUIRED, base.packet().createdAt(),
            base.packet().correlation(), new PacketContext("t", "w", "target-cloud-1", null, "task-cloud"),
            base.packet().producer(), base.packet().source(), base.packet().occurredAt(), null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-cloud-1", 8L, null, qPrompt)));
        var cardPres = new ChannelDelivery.Presentation("发布检查",
            new ChannelDelivery.Source("sws-cloud", "云端工作空间 · 运维助手", "发布检查", null, "cloud", null), null);
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-card-cloud", cardPacket, base.routing(), cardPres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var outbound3 = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        String cardFacts = outbound3.path("facts").toString();
        assertTrue(cardFacts.contains("question.ask"), cardFacts);
        assertTrue(cardFacts.contains("[云端] 云端工作空间 · 运维助手 / 发布检查"), cardFacts);

        // 5. Resolving the proactive question card on Desktop emits a lightweight notice, clears cache,
        //    and clicking the stale card returns a clear message instead of unknown questionId.
        String staleQuestionId = outbound3.path("facts").get(1).path("questionId").asText();
        var qResolvedPacket = new EventPacket("1", "ev-card-cloud-res", EventType.INTERACTION_RESOLVED, base.packet().createdAt(),
            base.packet().correlation(), cardPacket.context(),
            base.packet().producer(), new EventSource("be", "be-card-cloud-res"), base.packet().occurredAt(), null,
            new EventPayload.InteractionResolved("itx-cloud-1", 9L, EventPayload.Outcome.ANSWERED));
        var qResReceipt = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-card-cloud-res", qResolvedPacket, base.routing(), cardPres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(qResReceipt.receiptRef().startsWith("wl-out-run_"));
        var outboundNotice = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        String closedNotice = outboundNotice.path("facts").toString();
        assertTrue(closedNotice.contains("[云端] 云端工作空间 · 运维助手 / 发布检查"), closedNotice);
        assertTrue(closedNotice.contains("该提问已在其他端处理，无需重复选择。"), closedNotice);

        var staleReplyErr = assertThrows(BridgeRuntimeSidecarClient.SidecarRpcException.class, () ->
            instance.handleProviderRequest("provider.replyQuestion", Json.obj()
                .put("questionId", staleQuestionId)
                .set("answers", Json.arr().add(Json.arr().add("生产")))));
        assertEquals("not_found", staleReplyErr.rpcCode());
        assertTrue(staleReplyErr.getMessage().contains("该提问已在其他端处理或已失效"), staleReplyErr.getMessage());

        // 6. Duplicate/self-handled InteractionResolved after cache cleared is a silent noop (no extra outbound).
        int outboundBeforeNoop = (int) transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).count();
        var noopRes = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-card-cloud-res-2", qResolvedPacket, base.routing(), cardPres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(noopRes.receiptRef().startsWith("wl-out-noop-"));
        assertEquals(outboundBeforeNoop, transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).count());

        // 7. Proactive approval card resolved elsewhere emits permission.reply to close the card.
        var aPrompt = new InteractionPrompt.Approval(
            List.of(new ContentPart.Text("ap", "允许写入 config.yml？")),
            new InteractionPrompt.Approval.Operation("fs:write_file", Json.obj().put("path", "config.yml"), null),
            Set.of(InteractionPrompt.AllowedResponse.APPROVE, InteractionPrompt.AllowedResponse.REJECT));
        var permOpenPacket = new EventPacket("1", "ev-perm-cloud", EventType.INTERACTION_REQUIRED, base.packet().createdAt(),
            base.packet().correlation(), cardPacket.context(),
            base.packet().producer(), new EventSource("be", "be-perm-cloud"), base.packet().occurredAt(), null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-perm-1", 10L, null, aPrompt)));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-perm-cloud", permOpenPacket, base.routing(), cardPres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var permOpenOut = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        String permId = permOpenOut.path("facts").get(0).path("permissionId").asText();
        assertTrue(permId.startsWith("perm_"));

        var permResPacket = new EventPacket("1", "ev-perm-cloud-res", EventType.INTERACTION_RESOLVED, base.packet().createdAt(),
            base.packet().correlation(), cardPacket.context(),
            base.packet().producer(), new EventSource("be", "be-perm-cloud-res"), base.packet().occurredAt(), null,
            new EventPayload.InteractionResolved("itx-perm-1", 11L, EventPayload.Outcome.APPROVED));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-perm-cloud-res", permResPacket, base.routing(), cardPres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var permReplyOut = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        JsonNode permReplyFact = permReplyOut.path("facts").get(0);
        assertEquals("permission.reply", permReplyFact.path("type").asText());
        assertEquals(permId, permReplyFact.path("permissionId").asText());
        assertEquals("once", permReplyFact.path("response").asText());
        assertEquals("fs:write_file", permReplyFact.path("permType").asText());
    }

    @Test
    void interactionClosedElsewherePreservesRunTextSemanticsAndRetriesOnTransientFailure() throws Exception {
        var transport = new FakeTransport();
        var opRef = "op-sync-run";
        var cfg = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1", Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(cfg,
            stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
                req -> CompletableFuture.completedFuture(new ChannelResponse.Accepted(req.requestId(), opRef, "task-sync-1"))),
            ignored -> transport);
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        // 1. Active direct run: open a question card, resolve it elsewhere -> notice emitted,
        //    but run.emittedText stays false so TaskWaiting does NOT close the run and TaskCompleted result IS emitted.
        instance.handleProviderRequest("provider.runMessage", runInput("r-sync-1").put("toolSessionId", "ses_sync_1"));
        var base = reply(opRef, "task-sync-1", true);
        var qPrompt = new InteractionPrompt.Questions(
            List.of(),
            List.of(new QuestionItem("q1", List.of(new ContentPart.Text("qt", "选环境？")), true,
                new QuestionItem.Input.ChoiceInput(false, false, List.of(QuestionItem.ChoiceOption.of("o1", "prod"))))),
            Set.of(InteractionPrompt.AllowedResponse.ANSWER));
        var openPkt = new EventPacket("1", "ev-q-open", EventType.INTERACTION_REQUIRED, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(),
            new EventSource("be", "be-q-open"), base.packet().occurredAt(), null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-run-q", 1L, null, qPrompt)));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-q-open", openPkt, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));

        var resPkt = new EventPacket("1", "ev-q-res", EventType.INTERACTION_RESOLVED, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(),
            new EventSource("be", "be-q-res"), base.packet().occurredAt(), null,
            new EventPayload.InteractionResolved("itx-run-q", 2L, EventPayload.Outcome.ANSWERED));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-q-res", resPkt, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Subsequent TaskWaiting must NOT close the active run because only the system sync notice was sent.
        var waitPkt = new EventPacket("1", "ev-w-after", EventType.TASK_WAITING, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(),
            new EventSource("be", "be-w-after"), base.packet().occurredAt(), null,
            new EventPayload.TaskWaiting(3L, "interaction_required", null));
        var waitAck = assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-w-after", waitPkt, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(waitAck.receiptRef().startsWith("wl-noop-"), waitAck.receiptRef());

        // Final TaskCompleted fallback result IS delivered because run.emittedText remained false.
        var donePkt = new EventPacket("1", "ev-done-after", EventType.TASK_COMPLETED, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(),
            new EventSource("be", "be-done-after"), base.packet().occurredAt(), null,
            new EventPayload.TaskCompleted(4L, List.of(), List.of(), new EventPayload.TaskCompletion("q", "最终答案在此", "main")));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-done-after", donePkt, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var donePush = transport.calls.stream().filter(c -> "run.push".equals(c.getKey())).toList().getLast().getValue();
        assertTrue(donePush.path("facts").toString().contains("最终答案在此"), donePush.toString());
        assertEquals("completed", donePush.path("end").path("outcome").asText());

        // 2. Transient outbound.emit failure on InteractionResolved preserves the cached card so retry succeeds.
        var aPrompt = new InteractionPrompt.Approval(
            List.of(new ContentPart.Text("ap", "允许写入 retry.yml？")),
            new InteractionPrompt.Approval.Operation("fs:write_file", Json.obj().put("path", "retry.yml"), null),
            Set.of(InteractionPrompt.AllowedResponse.APPROVE, InteractionPrompt.AllowedResponse.REJECT));
        var permOpenPkt = new EventPacket("1", "ev-retry-open", EventType.INTERACTION_REQUIRED, base.packet().createdAt(),
            base.packet().correlation(), new PacketContext("t", "w", "target-retry", null, "task-retry"),
            base.packet().producer(), new EventSource("be", "be-retry-open"), base.packet().occurredAt(), null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-retry-1", 10L, null, aPrompt)));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-retry-open", permOpenPkt, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        String retryPermId = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList()
            .getLast().getValue().path("facts").get(0).path("permissionId").asText();

        var permResPkt = new EventPacket("1", "ev-retry-res", EventType.INTERACTION_RESOLVED, base.packet().createdAt(),
            base.packet().correlation(), permOpenPkt.context(), base.packet().producer(),
            new EventSource("be", "be-retry-res"), base.packet().occurredAt(), null,
            new EventPayload.InteractionResolved("itx-retry-1", 11L, EventPayload.Outcome.APPROVED));
        var permResDelivery = new ChannelDelivery("1", "del-retry-res", permResPkt, base.routing(), base.presentation(), List.of());

        transport.nextOutboundResponse.set(
            CompletableFuture.failedFuture(new RuntimeException("transient sidecar disconnect")));
        assertInstanceOf(DeliveryReceipt.Failed.class,
            instance.deliver(permResDelivery, new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));

        // Retry now succeeds and emits permission.reply, then clears the card.
        var retryAccepted = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(permResDelivery, new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(retryAccepted.receiptRef().startsWith("wl-out-run_"));
        var permReplyOut = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList().getLast().getValue();
        assertEquals("permission.reply", permReplyOut.path("facts").get(0).path("type").asText());
        assertEquals(retryPermId, permReplyOut.path("facts").get(0).path("permissionId").asText());

        // Subsequent duplicate delivery is now a noop.
        var dupNoop = assertInstanceOf(DeliveryReceipt.Accepted.class,
            instance.deliver(permResDelivery, new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertTrue(dupNoop.receiptRef().startsWith("wl-out-noop-"));
    }

    @Test
    void welinkRendersWebSourcesForLiveReplyAndProactiveReceiptWithLocaleTruncationAndEscaping() throws Exception {
        var transport = new FakeTransport();
        var opRef = "op-web-src";
        var cfg = new AdapterInstanceConfig("t", "w", "welink-1", 1, 1L, 1L, "welink:welink-1", Json.obj(), List.of());
        var instance = new BridgeRuntimeAdapterInstance(cfg,
            stubHost(new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(), new AtomicReference<>(),
                req -> CompletableFuture.completedFuture(new ChannelResponse.Accepted(req.requestId(), opRef, "task-src"))),
            ignored -> transport);
        instance.activate().toCompletableFuture().get(5, TimeUnit.SECONDS);

        // 1. Live reply appends Markdown sources with escaped brackets and respects max 10 items
        instance.handleProviderRequest("provider.runMessage", runInput("r-src-1").put("toolSessionId", "ses_src_1"));
        var base = reply(opRef, "task-src", true);
        var twelve = new java.util.ArrayList<com.netlivecowork.channel.contract.WebSource>();
        twelve.add(new com.netlivecowork.channel.contract.WebSource(
            "https://arxiv.org/abs/2612.36344", "Paper [1] (Certifiable)", "arxiv.org", "fetch"));
        for (int i = 2; i <= 12; i++) {
            twelve.add(new com.netlivecowork.channel.contract.WebSource(
                "https://example.org/p" + i, "Source " + i, "example.org", "search"));
        }
        var msgPkt = new EventPacket("1", "ev-msg-src", EventType.MESSAGE_READY, base.packet().createdAt(),
            base.packet().correlation(), base.packet().context(), base.packet().producer(),
            new EventSource("be", "be-msg-src"), base.packet().occurredAt(), null,
            new EventPayload.MessageReady(new ChannelMessage("m-src-1",
                List.of(new ContentPart.Text("t", "调研结论如下")), null, twelve)));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-msg-src", msgPkt, base.routing(), base.presentation(), List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var pushText = transport.calls.stream().filter(c -> "run.push".equals(c.getKey())).toList()
            .getLast().getValue().path("facts").get(1).path("content").asText();
        assertTrue(pushText.contains("调研结论如下"), pushText);
        assertTrue(pushText.contains("参考来源："), pushText);
        assertTrue(pushText.contains("[Paper \\[1\\] (Certifiable)](https://arxiv.org/abs/2612.36344)"), pushText);
        assertTrue(pushText.contains("其余 2 条请在 CoWork 查看"), pushText);

        // 2. Proactive subscription receipt appends max 5 sources before /switch hint
        var seven = twelve.subList(0, 7);
        var donePkt = new EventPacket("1", "ev-sub-src", EventType.TASK_COMPLETED, base.packet().createdAt(),
            base.packet().correlation(), new PacketContext("t", "w", "target-sub-src", null, "task-sub-src"),
            base.packet().producer(), new EventSource("be", "be-sub-src"), base.packet().occurredAt(), null,
            new EventPayload.TaskCompleted(10L, List.of(), List.of(),
                new EventPayload.TaskCompletion("调研论文", "已完成两篇调研", "main", seven)));
        var subPres = new ChannelDelivery.Presentation("论文调研",
            new ChannelDelivery.Source("sws-1", "研发助手", "论文调研", "调研论文", "local", null),
            new ChannelDelivery.Notification("task_completed", "session_subscription", new ChannelDelivery.Navigation("open_source_session")));
        assertInstanceOf(DeliveryReceipt.Accepted.class, instance.deliver(
            new ChannelDelivery("1", "del-sub-src", donePkt, base.routing(), subPres, List.of()),
            new DeliveryAttempt(1000)).toCompletableFuture().get(5, TimeUnit.SECONDS));
        var outText = transport.calls.stream().filter(c -> "outbound.emit".equals(c.getKey())).toList()
            .getLast().getValue().path("facts").toString();
        assertTrue(outText.contains("参考来源："), outText);
        assertTrue(outText.contains("其余 2 条请在 CoWork 查看"), outText);
        assertTrue(outText.indexOf("参考来源：") < outText.indexOf("/switch"), outText);

        // 3. English formatting uses Sources: and English truncation suffix
        String enBlock = BridgeRuntimeAdapterInstance.formatSourcesBlock(seven, ChannelLocale.EN, 5, "d-en");
        assertTrue(enBlock.startsWith("Sources:\n"), enBlock);
        assertTrue(enBlock.contains("… and 2 more in CoWork"), enBlock);
    }

    private static String extractImmediateText(JsonNode response) {
        StringBuilder sb = new StringBuilder();
        for (JsonNode fact : response.path("facts")) {
            if ("text.done".equals(fact.path("type").asText())) {
                sb.append(fact.path("content").asText(""));
            }
        }
        return sb.toString();
    }
}
