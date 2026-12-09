package com.netlivecowork.channel.l1.bridgeruntime;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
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

        ProtocolStateStore state = new ProtocolStateStore() {
            @Override public CompletionStage<ProtocolStateEntry> get(String key) { return CompletableFuture.completedFuture(null); }
            @Override public CompletionStage<Long> put(String key, Long expectedRevision, JsonNode value) { return CompletableFuture.completedFuture(1L); }
            @Override public CompletionStage<Void> remove(String key, long expectedRevision) { return CompletableFuture.completedFuture(null); }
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

    private static ObjectNode runInput(String runId) {
        var input = Json.obj().put("runId", runId).put("toolSessionId", "session").put("text", runId);
        input.putObject("context").put("sendUserAccount", "alice");
        return input;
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
    void groupChatInjectsHistoryAndRepliesWithQuoteAndAtList() {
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
        BridgeRuntimeAdapterInstance instance = new BridgeRuntimeAdapterInstance(cfg,
            stubHost(ingressRef, reqRef, secretRef, destRef),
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
        runInput.set("context", Json.obj().put("sendUserAccount", "w3_bob").put("suppressReply", false));
        ObjectNode extParams = Json.obj();
        extParams.set("platformExtParam", Json.obj()
            .put("businessSessionDomain", "im")
            .put("businessSessionType", "group")
            .put("businessSessionId", "grp-99"));
        ObjectNode bizExt = Json.obj()
            .put("imGroupId", "grp-99")
            .put("businessMessageId", "msg-orig-77");
        bizExt.set("chatHistory", Json.arr().add(Json.obj()
            .put("senderAccount", "w3_alice")
            .put("senderName", "Alice")
            .put("content", "部署已完成")
            .put("timestamp", 1700000000000L)
            .put("chatContentType", "TEXT_MSG")));
        extParams.set("businessExtParam", bizExt);
        runInput.set("extParameters", extParams);

        instance.handleProviderRequest("provider.runMessage", runInput);

        // Verify SHARED audience and injected group chat history
        assertNotNull(ingressRef.get());
        assertEquals("w3_bob", ingressRef.get().externalSubject().key());
        assertEquals(VerifiedIngress.Audience.SHARED, ingressRef.get().externalReplyTarget().audience());
        assertEquals("welink-group", ingressRef.get().externalScope().namespace());
        assertEquals("grp-99", ingressRef.get().externalScope().key());
        var submitOp = (ChannelOperation.InputSubmit) reqRef.get().operation();
        String submittedText = ((ContentPart.Text) submitOp.content().getFirst()).text();
        assertTrue(submittedText.contains("[群聊上下文]"));
        assertTrue(submittedText.contains("Alice(w3_alice): 部署已完成"));
        assertTrue(submittedText.contains("[发言人: w3_bob] 请帮我总结"));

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
        response.putObject("context").put("sendUserAccount","w3_reviewer");
        assertTrue(instance.handleProviderRequest("provider.replyPermission",response).path("applied").asBoolean());
        assertEquals("w3_reviewer",ingressRef.get().externalSubject().key());
    }

    @Test
    void privateMenuAdvertisesListAndGroupMenuOmitsPersonalNavigation() {
        var cfg=new AdapterInstanceConfig("t","w","e",1,1L,1L,"assistant",Json.obj(),List.of());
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
        // Subsequent messages need not repeat the route supplied at session creation.
        var session=instance.handleProviderRequest("provider.createSession",group);
        var message=Json.obj().put("toolSessionId",session.path("toolSessionId").asText()).put("runId","run-1").put("text","/list");
        message.putObject("context").put("sendUserAccount","sender");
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
}
