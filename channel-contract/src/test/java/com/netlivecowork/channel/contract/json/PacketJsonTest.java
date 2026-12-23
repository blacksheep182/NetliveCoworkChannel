package com.netlivecowork.channel.contract.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.netlivecowork.channel.contract.Actor;
import com.netlivecowork.channel.contract.AgentEventPayload;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelDelivery;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.ChannelMessage;
import com.netlivecowork.channel.contract.CommandPacket;
import com.netlivecowork.channel.contract.CommandPayload;
import com.netlivecowork.channel.contract.CommandType;
import com.netlivecowork.channel.contract.ContentPart;
import com.netlivecowork.channel.contract.Correlation;
import com.netlivecowork.channel.contract.EventPacket;
import com.netlivecowork.channel.contract.EventPayload;
import com.netlivecowork.channel.contract.EventSource;
import com.netlivecowork.channel.contract.EventType;
import com.netlivecowork.channel.contract.InteractionPrompt;
import com.netlivecowork.channel.contract.InteractionRequiredPayload;
import com.netlivecowork.channel.contract.Layer;
import com.netlivecowork.channel.contract.NormalizedContentPart;
import com.netlivecowork.channel.contract.PacketContext;
import com.netlivecowork.channel.contract.Producer;
import com.netlivecowork.channel.contract.QuestionItem;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.WebSource;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** 契约 JSON 的编解码对称性与严格拒绝（data-contracts.md 约定）。 */
class PacketJsonTest {

    @Test void approvalResponseOrderIsStableOnTheWire() {
        var prompt = Json.obj().put("kind", "approval");
        prompt.putArray("content");
        prompt.putArray("allowedResponses").add("reject").add("approve");
        assertEquals(Json.arr().add("approve").add("reject"),
            ContentJson.encode(ContentJson.decodePrompt(prompt)).get("allowedResponses"));
    }

    @Test void fileSizeMustBeAnIntegerInStandaloneAndNestedMetadata() {
        var meta = Json.obj().put("name", "a.bin").put("mediaType", "application/octet-stream").put("sizeBytes", "12");
        var grant = Json.obj().put("backendFileId", "bf-1");
        grant.set("metadata", meta);
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT,
            assertThrows(ChannelContractException.class, () -> ContentJson.decodeMetadata(meta)).code());
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT,
            assertThrows(ChannelContractException.class, () -> ContentJson.decodeBackendFile(grant)).code());
        meta.put("sizeBytes", 12);
        assertEquals(12L, ContentJson.decodeBackendFile(grant).metadata().sizeBytes());
    }

    private static final Instant NOW = Instant.parse("2026-10-27T08:00:00Z");
    private static final Producer L2 = new Producer(Layer.L2, "test-l2");

    private CommandPacket command(CommandPayload payload, CommandType type) {
        return new CommandPacket("1", "cmd-1", type, NOW, Correlation.of("flow-1"),
            new PacketContext("tenant-1", "workspace-1", "target-1", "op-1", null), L2,
            Actor.of("caller-1"), payload);
    }

    @Test
    void acceptanceAuthorityIsIndependentOfAnOptionalTaskId() {
        var confirmed = new com.netlivecowork.channel.contract.ChannelResponse.Accepted("r", "op", null,
            com.netlivecowork.channel.contract.ReceiptPayload.AcceptedBy.AGENT);
        assertEquals(confirmed, PacketJson.decChannelResponse(Json.write(PacketJson.enc(confirmed))));
        var legacy = PacketJson.enc(confirmed);legacy.remove("acceptedBy");
        var decoded = (com.netlivecowork.channel.contract.ChannelResponse.Accepted)
            PacketJson.decChannelResponse(Json.write(legacy));
        assertEquals(com.netlivecowork.channel.contract.ReceiptPayload.AcceptedBy.CHANNEL, decoded.acceptedBy());
        legacy.put("acceptedBy", "invented");
        assertThrows(ChannelContractException.class, () -> PacketJson.decChannelResponse(Json.write(legacy)));
    }

    @Test
    void sessionExecutionSnapshotSurvivesResultRoundTrip() {
        var execution = new com.netlivecowork.channel.contract.SessionExecutionState("waiting", 17, NOW);
        var session = new com.netlivecowork.channel.contract.SessionSummary("target-1", "会话", null, true, execution);
        var packet = new com.netlivecowork.channel.contract.OperationResult.SessionGet(session);
        assertEquals(packet, PacketJson.decOperationResult(Json.read(Json.write(PacketJson.enc(packet)))));
        var legacy = Json.write(PacketJson.enc(packet)).replace(
            ",\"execution\":{\"status\":\"waiting\",\"revision\":17,\"observedAt\":\"" + NOW + "\"}", "");
        var result = (com.netlivecowork.channel.contract.OperationResult.SessionGet)
            PacketJson.decOperationResult(Json.read(legacy));
        assertEquals(null, result.session().execution());
        assertThrows(ChannelContractException.class,
            () -> PacketJson.decOperationResult(Json.read(Json.write(PacketJson.enc(packet)).replace("\"revision\":17", "\"revision\":0"))));
    }

    @Test
    void commandPacketRoundTrips() {
        CommandPacket packet = command(new CommandPayload.InputSubmit(new ChannelMessage("msg-1",
            List.of(new ContentPart.Text("p1", "你好", ContentPart.Text.Format.PLAIN)), null),
            com.netlivecowork.channel.contract.ChannelOperation.Interpretation.COMMAND_AWARE),
            CommandType.INPUT_SUBMIT);
        CommandPacket decoded = PacketJson.decCommand(Json.write(PacketJson.enc(packet)));
        assertEquals(packet, decoded);
    }

    @Test
    void eventPacketWithInteractionPromptRoundTrips() {
        InteractionPrompt prompt = new InteractionPrompt.Questions(
            List.of(new ContentPart.Text("p1", "请选择范围")),
            List.of(new QuestionItem("q1", List.of(new ContentPart.Text("p2", "范围?")), true,
                new QuestionItem.Input.ChoiceInput(false, true,
                    List.of(QuestionItem.ChoiceOption.of("o1", "本月"))))),
            Set.of(InteractionPrompt.AllowedResponse.ANSWER));
        EventPacket packet = new EventPacket("1", "event-1", EventType.INTERACTION_REQUIRED, NOW,
            Correlation.of("flow-1"), new PacketContext("tenant-1", "workspace-1", "target-1", "op-1", "task-1"),
            L2, new EventSource("resource-1", "be-1"), NOW, null,
            new EventPayload.InteractionRequired(new InteractionRequiredPayload("itx-1", 2, null, prompt)));
        EventPacket decoded = PacketJson.decEvent(Json.write(PacketJson.enc(packet)));
        assertEquals(packet, decoded);
    }

    @Test
    void deliveryRoundTripsWithActions() {
        EventPacket packet = new EventPacket("1", "event-2", EventType.MESSAGE_READY, NOW,
            Correlation.of("flow-1"), new PacketContext("tenant-1", "workspace-1", "target-1", null, null), L2,
            new EventSource("resource-1", "be-2"), NOW, null,
            new EventPayload.MessageReady(new ChannelMessage("msg-2",
                List.of(new ContentPart.Text("p1", "完成")), null)));
        ChannelDelivery delivery = new ChannelDelivery("1", "delivery-1", packet,
            new ChannelDelivery.Routing("entry-1", "dest-1", 3L),
            new ChannelDelivery.Presentation("报表助手"), List.of(new ChannelDelivery.Action("act-1", "批准")));
        ChannelDelivery decoded = PacketJson.decDelivery(Json.write(PacketJson.enc(delivery)));
        assertEquals(delivery, decoded);
    }

    @Test
    void agentEventIsParsedStrictly() {
        String event = """
            {"version":"1","eventId":"evt-1","type":"message.ready","occurredAt":"2026-10-27T00:00:00Z",
             "resource":{"sessionId":"s-1"},
             "correlation":{"requestKey":"rk-1"},
             "payload":{"content":[{"partId":"p1","type":"text","text":"hi","format":"plain"}],
                        "backendMessageId":"bm-1"}}
            """;
        var parsed = PacketJson.decAgentEvent(event);
        assertEquals(EventType.MESSAGE_READY, parsed.eventType());
        assertEquals("bm-1", ((AgentEventPayload.MessageReady) parsed.payload()).backendMessageId());

        String unknownField = event.replace("\"eventId\":\"evt-1\"", "\"eventId\":\"evt-1\",\"extra\":1");
        ChannelContractException failure = assertThrows(ChannelContractException.class,
            () -> PacketJson.decAgentEvent(unknownField));
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT, failure.code());

        String unknownType = event.replace("\"type\":\"message.ready\"", "\"type\":\"text.done\"");
        assertThrows(ChannelContractException.class, () -> PacketJson.decAgentEvent(unknownType));
    }

    @Test
    void normalizedContentRoundTrips() {
        VerifiedBackendEvent verified = new VerifiedBackendEvent("be-1",
            new EventSource("svc/session/1", "evt-1"), "op-1", "target-1", null,
            EventType.MESSAGE_READY, NOW, null,
            new AgentEventPayload.MessageReady(List.of(
                new NormalizedContentPart.Text("p1", "结果", ContentPart.Text.Format.MARKDOWN),
                new NormalizedContentPart.Image("p2", new com.netlivecowork.channel.contract.BackendFileGrant(
                    "bf-1", new com.netlivecowork.channel.contract.FileMetadata("chart.png", "image/png", 128L)),
                    "趋势图")), "bm-1", null));
        VerifiedBackendEvent decoded = PacketJson.decVerifiedEvent(Json.write(PacketJson.enc(verified)));
        assertEquals(verified, decoded);
    }

    @Test
    void duplicatePartIdIsRejected() {
        ChannelContractException failure = assertThrows(ChannelContractException.class,
            () -> new ChannelMessage("msg-1", List.of(new ContentPart.Text("p1", "a"),
                new ContentPart.Text("p1", "b")), null));
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT, failure.code());
    }

    @Test
    void receiptRequiresCausation() {
        ChannelContractException failure = assertThrows(ChannelContractException.class,
            () -> new com.netlivecowork.channel.contract.ReceiptPacket("1", "receipt-1", NOW,
                Correlation.of("flow-1"), new PacketContext("tenant-1", "workspace-1", null, "op-1", null), L2,
                new com.netlivecowork.channel.contract.ReceiptPayload.Accepted(
                    com.netlivecowork.channel.contract.ReceiptPayload.AcceptedBy.AGENT)));
        assertTrue(failure.getMessage().contains("causationId"));
    }

    @Test
    void oversizedLongDuplicateKeysAndOverflowPageLimitAreRejected() {
        var overflow = Json.read("{\"revision\":9223372036854775808}");
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT,
            assertThrows(ChannelContractException.class, () -> Json.reqLong(overflow, "revision")).code());
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT,
            assertThrows(ChannelContractException.class, () -> Json.optLong(overflow, "revision", 0L)).code());
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT,
            assertThrows(ChannelContractException.class, () -> Json.read("{\"a\":1,\"a\":2}")).code());
        var bigLimit = Json.read("{\"limit\":3000000000}");
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT,
            assertThrows(ChannelContractException.class, () -> PacketJson.decPage(bigLimit)).code());
    }

    @Test
    void sessionCreateCommandRoundTripsStrictly() {
        CommandPacket packet = new CommandPacket("1", "cmd-create-1", CommandType.SESSION_CREATE, NOW,
            Correlation.of("flow-create-1"), new PacketContext("tenant-1", "workspace-1", null, "op-create-1", null),
            L2, Actor.of("caller-1"), new CommandPayload.SessionCreate("ws-1", "hello", 3L));
        CommandPacket decoded = PacketJson.decCommand(Json.write(PacketJson.enc(packet)));
        assertEquals(packet, decoded);
    }

    @Test
    void rejectsDeeplyNestedJsonExceedingStreamReadConstraints() {
        StringBuilder deep = new StringBuilder();
        for (int i = 0; i < 80; i++) {
            deep.append("{\"a\":");
        }
        deep.append("1");
        for (int i = 0; i < 80; i++) {
            deep.append("}");
        }
        ChannelContractException ex = assertThrows(ChannelContractException.class,
            () -> Json.read(deep.toString()));
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT, ex.code());
    }

    @Test
    void allowsLargeBase64StringAndRejectsFloatingPointFileSize() {
        String largeBase64 = "A".repeat(2 * 1024 * 1024);
        var parsed = Json.read("{\"bodyBase64\":\"" + largeBase64 + "\"}");
        assertEquals(largeBase64.length(), parsed.path("bodyBase64").asText().length());

        var floatMeta = Json.read("{\"name\":\"a.bin\",\"mediaType\":\"application/octet-stream\",\"sizeBytes\":12.9}");
        ChannelContractException ex = assertThrows(ChannelContractException.class,
            () -> ContentJson.decodeMetadata(floatMeta));
        assertEquals(ChannelErrorCode.INVALID_ARGUMENT, ex.code());
    }

    @Test
    void webSourcesRoundTripAndOmitEmptyFieldForLegacyCompatibility() {
        var sources = List.of(
            new WebSource("https://arxiv.org/abs/2612.36344", "Paper One", "arxiv.org", "fetch"),
            new WebSource("https://example.com/path%20with%20space?a=1%7C2&f%5B0%5D=100%25real&ok=%E4%B8%AD", "Tricky URL", "example.com", "search"),
            new WebSource("https://arxiv.org/abs/2612.36294", "Paper Two", "arxiv.org", "search"));

        // MessageReady with sources round-trips; without sources omits the "sources" key completely.
        var msgWith = new ChannelMessage("msg-src", List.of(new ContentPart.Text("t", "body")), null, sources);
        var msgJson = ContentJson.encode(msgWith);
        assertEquals(3, msgJson.path("sources").size());
        assertEquals(msgWith, ContentJson.decodeMessage(msgJson));

        var msgWithout = new ChannelMessage("msg-plain", List.of(new ContentPart.Text("t", "body")), null);
        var plainJson = ContentJson.encode(msgWithout);
        assertFalse(plainJson.has("sources"));
        assertEquals(List.of(), ContentJson.decodeMessage(plainJson).sources());

        // TaskCompleted with completion.sources round-trips; legacy completion JSON without sources decodes to empty list.
        var completed = new EventPacket("1", "ev-src", EventType.TASK_COMPLETED, NOW,
            Correlation.of("flow-1"), new PacketContext("t", "w", "target-1", null, "task-1"), L2,
            new EventSource("res", "src-1"), NOW, null,
            new EventPayload.TaskCompleted(5L, List.of(), List.of(),
                new EventPayload.TaskCompletion("q", "r", "main", sources)));
        var completedNode = PacketJson.enc(completed);
        assertEquals(3, completedNode.path("payload").path("completion").path("sources").size());
        var decoded = PacketJson.decEvent(completedNode);
        assertEquals(sources, ((EventPayload.TaskCompleted) decoded.payload()).completion().sources());

        var legacyCompleted = PacketJson.enc(new EventPacket("1", "ev-old", EventType.TASK_COMPLETED, NOW,
            Correlation.of("flow-1"), new PacketContext("t", "w", "target-1", null, "task-1"), L2,
            new EventSource("res", "src-2"), NOW, null,
            new EventPayload.TaskCompleted(6L, List.of(), List.of(),
                new EventPayload.TaskCompletion("q", "r", "main"))));
        assertFalse(legacyCompleted.path("payload").path("completion").has("sources"));
        assertEquals(List.of(), ((EventPayload.TaskCompleted) PacketJson.decEvent(legacyCompleted).payload()).completion().sources());
    }
}
