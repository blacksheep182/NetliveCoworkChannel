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
}
