package com.netlivecowork.channel.contract.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.*;
import java.time.Instant;
import java.util.*;

/** 公共包的 JSON 编解码：持久化与 HTTP 传输共用同一格式，未知类型/字段一律拒绝。 */
public final class PacketJson {

    private PacketJson() {
    }

    // ---- envelope parts --------------------------------------------------------------

    private static ObjectNode encEnvelope(Packet packet, String type) {
        ObjectNode node = Json.obj().put("version", packet.version()).put("packetId", packet.packetId())
            .put("kind", packet.kind());
        Json.putOpt(node, "type", type);
        node.put("createdAt", packet.createdAt().toString());
        node.set("correlation", enc(packet.correlation()));
        node.set("context", enc(packet.context()));
        node.set("producer", enc(packet.producer()));
        return node;
    }

    public static ObjectNode enc(Correlation correlation) { return Json.toNode(correlation); }
    public static Correlation decCorrelation(JsonNode node) { return Json.fromNode(node, Correlation.class); }
    public static ObjectNode enc(PacketContext context) { return Json.toNode(context); }
    public static PacketContext decContext(JsonNode node) { return Json.fromNode(node, PacketContext.class); }
    public static ObjectNode enc(Producer producer) { return Json.toNode(producer); }
    public static Producer decProducer(JsonNode node) { return Json.fromNode(node, Producer.class); }
    public static ObjectNode enc(Actor actor) { return Json.toNode(actor); }
    public static Actor decActor(JsonNode node) { return Json.fromNode(node, Actor.class); }
    public static ObjectNode enc(EventSource source) { return Json.toNode(source); }
    public static EventSource decSource(JsonNode node) { return Json.fromNode(node, EventSource.class); }
    public static ObjectNode enc(EventOrder order) { return Json.toNode(order); }
    public static EventOrder decOrder(JsonNode node) {
        Json.onlyFields(node, "scopeRef", "sequence");
        return new EventOrder(Json.text(node, "scopeRef"), Json.reqLong(node, "sequence"));
    }

    public static ObjectNode enc(ChannelError error) { return Json.toNode(error); }
    public static ChannelError decError(JsonNode node) {
        Json.onlyFields(node, "code", "message", "retryable", "field", "retryAfterMs");
        Long retryAfter = node.hasNonNull("retryAfterMs") ? Json.reqLong(node, "retryAfterMs") : null;
        return new ChannelError(Json.text(node, "code"), Json.optText(node, "message"),
            Json.optBool(node, "retryable", false), Json.optText(node, "field"), retryAfter);
    }

    // ---- command ---------------------------------------------------------------------

    public static ObjectNode enc(CommandPacket packet) {
        ObjectNode node = encEnvelope(packet, packet.type().wire());
        node.set("actor", enc(packet.actor()));
        node.set("payload", enc(packet.type(), packet.payload()));
        return node;
    }

    public static CommandPacket decCommand(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "version", "packetId", "kind", "type", "createdAt", "correlation", "context",
            "producer", "actor", "payload");
        CommandType type = CommandType.parse(Json.text(node, "type"));
        return new CommandPacket(Json.text(node, "version"), Json.text(node, "packetId"), type,
            Json.instant(node, "createdAt"), decCorrelation(Json.obj(node, "correlation")),
            decContext(Json.obj(node, "context")), decProducer(Json.obj(node, "producer")),
            decActor(Json.obj(node, "actor")), decCommandPayload(type, Json.obj(node, "payload")));
    }

    private static ObjectNode enc(CommandType type, CommandPayload payload) {
        ObjectNode node = Json.obj();
        switch (payload) {
            case CommandPayload.InputSubmit s -> { node.set("message", ContentJson.encode(s.message())); node.put("interpretation", s.interpretation().wire()); }
            case CommandPayload.SessionList l -> { Json.putOpt(node, "agentRef", l.agentRef()).set("page", enc(l.page())); Json.putOpt(node, "sessionWorkspaceRef", l.sessionWorkspaceRef()); }
            case CommandPayload.SessionSelect s -> node.put("scopeRef", s.scopeRef()).put("expectedBindingRevision", s.expectedBindingRevision());
            case CommandPayload.SessionCreate c -> node.put("sessionWorkspaceRef", c.sessionWorkspaceRef()).put("userPrompt", c.userPrompt()).put("expectedBindingRevision", c.expectedBindingRevision());
            case CommandPayload.SelectionGet ignored -> {}
            case CommandPayload.WorkspaceList ignored -> {}
            case CommandPayload.WorkspaceSelect s -> node.put("scopeRef", s.scopeRef()).put("sessionWorkspaceRef", s.sessionWorkspaceRef()).put("expectedBindingRevision", s.expectedBindingRevision());
            case CommandPayload.SessionGet ignored -> {}
            case CommandPayload.SessionResume ignored -> {}
            case CommandPayload.TaskGet ignored -> {}
            case CommandPayload.TaskCancel c -> Json.putOpt(node, "reason", c.reason());
            case CommandPayload.InteractionRespond r -> node.setAll(enc(r.payload()));
            case CommandPayload.CommandHelp ignored -> {}
            case CommandPayload.LocaleSet l -> Json.putOpt(node, "locale", l.locale());
        }
        return node;
    }

    private static CommandPayload decCommandPayload(CommandType type, JsonNode node) {
        return switch (type) {
            case INPUT_SUBMIT -> { Json.onlyFields(node, "message", "interpretation"); yield new CommandPayload.InputSubmit(ContentJson.decodeMessage(Json.obj(node, "message")), interpretation(Json.optText(node, "interpretation"))); }
            case SESSION_LIST -> { Json.onlyFields(node, "agentRef", "page", "sessionWorkspaceRef"); JsonNode page = Json.optObj(node, "page"); yield new CommandPayload.SessionList(Json.optText(node, "agentRef"), page == null ? PageRequest.first() : decPage(page), Json.optText(node, "sessionWorkspaceRef")); }
            case SESSION_SELECT -> { Json.onlyFields(node, "scopeRef", "expectedBindingRevision"); yield new CommandPayload.SessionSelect(Json.text(node, "scopeRef"), Json.reqLong(node, "expectedBindingRevision")); }
            case SESSION_CREATE -> { Json.onlyFields(node, "sessionWorkspaceRef", "userPrompt", "expectedBindingRevision"); yield new CommandPayload.SessionCreate(Json.text(node, "sessionWorkspaceRef"), Json.text(node, "userPrompt"), Json.reqLong(node, "expectedBindingRevision")); }
            case SELECTION_GET -> { Json.onlyFields(node); yield new CommandPayload.SelectionGet(); }
            case WORKSPACE_LIST -> { Json.onlyFields(node); yield new CommandPayload.WorkspaceList(); }
            case WORKSPACE_SELECT -> { Json.onlyFields(node, "scopeRef", "sessionWorkspaceRef", "expectedBindingRevision"); yield new CommandPayload.WorkspaceSelect(Json.text(node, "scopeRef"), Json.text(node, "sessionWorkspaceRef"), Json.reqLong(node, "expectedBindingRevision")); }
            case SESSION_GET -> { Json.onlyFields(node); yield new CommandPayload.SessionGet(); }
            case SESSION_RESUME -> { Json.onlyFields(node); yield new CommandPayload.SessionResume(); }
            case TASK_GET -> { Json.onlyFields(node); yield new CommandPayload.TaskGet(); }
            case TASK_CANCEL -> { Json.onlyFields(node, "reason"); yield new CommandPayload.TaskCancel(Json.optText(node, "reason")); }
            case INTERACTION_RESPOND -> new CommandPayload.InteractionRespond(decRespondPayload(node));
            case COMMAND_HELP -> { Json.onlyFields(node); yield new CommandPayload.CommandHelp(); }
            case LOCALE_SET -> { Json.onlyFields(node, "locale"); yield new CommandPayload.LocaleSet(Json.optText(node, "locale")); }
        };
    }

    public static ChannelOperation.Interpretation interpretation(String wire) {
        if (wire == null) return ChannelOperation.Interpretation.LITERAL;
        for (var v : ChannelOperation.Interpretation.values()) if (v.wire().equals(wire)) return v;
        throw Json.invalid("unknown interpretation: " + wire);
    }

    public static ObjectNode enc(PageRequest page) {
        ObjectNode node = Json.putOpt(Json.obj(), "cursor", page.cursor());
        if (page.limit() != null) node.put("limit", page.limit());
        return node;
    }

    public static PageRequest decPage(JsonNode node) {
        Json.onlyFields(node, "cursor", "limit");
        Integer limit = null;
        if (node.hasNonNull("limit")) {
            long raw = Json.reqLong(node, "limit");
            if (raw < 1 || raw > PageRequest.MAX_LIMIT) throw Json.invalid("page.limit out of range");
            limit = (int) raw;
        }
        return new PageRequest(Json.optText(node, "cursor"), limit);
    }

    public static ObjectNode enc(InteractionRespondPayload payload) {
        ObjectNode node = Json.obj().put("interactionRef", payload.interactionRef())
            .put("expectedRevision", payload.expectedRevision());
        node.set("response", ContentJson.encode(payload.response()));
        return node;
    }

    public static InteractionRespondPayload decRespondPayload(JsonNode node) {
        Json.onlyFields(node, "interactionRef", "expectedRevision", "response");
        return new InteractionRespondPayload(Json.text(node, "interactionRef"),
            Json.reqLong(node, "expectedRevision"), ContentJson.decodeResponse(Json.obj(node, "response")));
    }

    // ---- event -----------------------------------------------------------------------

    public static ObjectNode enc(EventPacket packet) {
        ObjectNode node = encEnvelope(packet, packet.type().wire());
        node.set("source", enc(packet.source()));
        node.put("occurredAt", packet.occurredAt().toString());
        Json.setOpt(node, "order", packet.order() == null ? null : enc(packet.order()));
        node.set("payload", enc(packet.type(), packet.payload()));
        return node;
    }

    public static EventPacket decEvent(String json) { return decEvent(Json.read(json)); }

    public static EventPacket decEvent(JsonNode node) {
        Json.onlyFields(node, "version", "packetId", "kind", "type", "createdAt", "correlation", "context",
            "producer", "source", "occurredAt", "order", "payload");
        EventType type = EventType.parse(Json.text(node, "type"));
        JsonNode orderNode = Json.optObj(node, "order");
        return new EventPacket(Json.text(node, "version"), Json.text(node, "packetId"), type,
            Json.instant(node, "createdAt"), decCorrelation(Json.obj(node, "correlation")),
            decContext(Json.obj(node, "context")), decProducer(Json.obj(node, "producer")),
            decSource(Json.obj(node, "source")), Json.instant(node, "occurredAt"),
            orderNode == null ? null : decOrder(orderNode), decEventPayload(type, Json.obj(node, "payload")));
    }

    private static ObjectNode enc(EventType type, EventPayload payload) {
        ObjectNode node = Json.obj();
        switch (payload) {
            case EventPayload.MessageReady r -> node.set("message", ContentJson.encode(r.message()));
            case EventPayload.TaskStarted s -> node.put("revision", s.revision());
            case EventPayload.TaskProgress p -> Json.putOpt(Json.putOpt(node.put("revision", p.revision()), "summary", p.summary()), "progress", p.progress());
            case EventPayload.TaskWaiting w -> { Json.putOpt(node.put("revision", w.revision()), "reason", w.reason()); putCompletion(node, w.completion()); }
            case EventPayload.TaskCompleted c -> { node.put("revision", c.revision()).set("resultMessageRefs", Json.strArray(c.resultMessageRefs())); node.set("fileRefs", Json.strArray(c.fileRefs())); putCompletion(node, c.completion()); }
            case EventPayload.TaskFailed f -> { node.put("revision", f.revision()).set("error", enc(f.error())); node.set("resultMessageRefs", Json.strArray(f.resultMessageRefs())); putCompletion(node, f.completion()); }
            case EventPayload.TaskCancelled c -> { Json.putOpt(node.put("revision", c.revision()), "reason", c.reason()); putCompletion(node, c.completion()); }
            case EventPayload.TaskArtifact a -> node.set("fileRefs", Json.strArray(a.fileRefs()));
            case EventPayload.InteractionRequired r -> {
                var p = r.payload();
                Json.putOpt(node.put("interactionRef", p.interactionRef()).put("revision", p.revision()), "expiresAt", p.expiresAt());
                node.set("prompt", ContentJson.encode(p.prompt()));
            }
            case EventPayload.InteractionResolved r -> node.put("interactionRef", r.interactionRef()).put("revision", r.revision()).put("outcome", r.outcome().wire());
            case EventPayload.InteractionExpired e -> Json.putOpt(node.put("interactionRef", e.interactionRef()).put("revision", e.revision()), "reason", e.reason());
            case EventPayload.InteractionCancelled c -> Json.putOpt(node.put("interactionRef", c.interactionRef()).put("revision", c.revision()), "reason", c.reason());
        }
        return node;
    }

    private static EventPayload decEventPayload(EventType type, JsonNode node) {
        return switch (type) {
            case MESSAGE_READY -> { Json.onlyFields(node, "message"); yield new EventPayload.MessageReady(ContentJson.decodeMessage(Json.obj(node, "message"))); }
            case TASK_STARTED -> { Json.onlyFields(node, "revision"); yield new EventPayload.TaskStarted(Json.reqLong(node, "revision")); }
            case TASK_PROGRESS -> { Json.onlyFields(node, "revision", "summary", "progress"); yield new EventPayload.TaskProgress(Json.reqLong(node, "revision"), Json.optText(node, "summary"), Json.optDouble(node, "progress")); }
            case TASK_WAITING -> { Json.onlyFields(node, "revision", "reason", "completion"); yield new EventPayload.TaskWaiting(Json.reqLong(node, "revision"), Json.optText(node, "reason"), completion(node)); }
            case TASK_COMPLETED -> { Json.onlyFields(node, "revision", "resultMessageRefs", "fileRefs", "completion"); yield new EventPayload.TaskCompleted(Json.reqLong(node, "revision"), strings(node, "resultMessageRefs"), strings(node, "fileRefs"), completion(node)); }
            case TASK_FAILED -> { Json.onlyFields(node, "revision", "error", "resultMessageRefs", "completion"); yield new EventPayload.TaskFailed(Json.reqLong(node, "revision"), decError(Json.obj(node, "error")), strings(node, "resultMessageRefs"), completion(node)); }
            case TASK_CANCELLED -> { Json.onlyFields(node, "revision", "reason", "completion"); yield new EventPayload.TaskCancelled(Json.reqLong(node, "revision"), Json.optText(node, "reason"), completion(node)); }
            case TASK_ARTIFACT -> { Json.onlyFields(node, "fileRefs"); yield new EventPayload.TaskArtifact(strings(node, "fileRefs")); }
            case INTERACTION_REQUIRED -> { Json.onlyFields(node, "interactionRef", "revision", "expiresAt", "prompt"); yield new EventPayload.InteractionRequired(new InteractionRequiredPayload(Json.text(node, "interactionRef"), Json.reqLong(node, "revision"), Json.optInstant(node, "expiresAt"), ContentJson.decodePrompt(Json.obj(node, "prompt")))); }
            case INTERACTION_RESOLVED -> { Json.onlyFields(node, "interactionRef", "revision", "outcome"); yield new EventPayload.InteractionResolved(Json.text(node, "interactionRef"), Json.reqLong(node, "revision"), EventPayload.Outcome.parse(Json.text(node, "outcome"))); }
            case INTERACTION_EXPIRED -> { Json.onlyFields(node, "interactionRef", "revision", "reason"); yield new EventPayload.InteractionExpired(Json.text(node, "interactionRef"), Json.reqLong(node, "revision"), Json.optText(node, "reason")); }
            case INTERACTION_CANCELLED -> { Json.onlyFields(node, "interactionRef", "revision", "reason"); yield new EventPayload.InteractionCancelled(Json.text(node, "interactionRef"), Json.reqLong(node, "revision"), Json.optText(node, "reason")); }
        };
    }

    private static List<String> strings(JsonNode node, String field) {
        return Json.mapList(Json.optArray(node, field), JsonNode::asText);
    }

    // ---- receipt & result ------------------------------------------------------------

    public static ObjectNode enc(ReceiptPacket packet) {
        ObjectNode node = encEnvelope(packet, null);
        ObjectNode payload = Json.obj();
        switch (packet.payload()) {
            case ReceiptPayload.Accepted a -> payload.put("status", "accepted").put("acceptedBy", a.acceptedBy().name().toLowerCase());
            case ReceiptPayload.Completed c -> payload.put("status", "completed").set("result", enc(c.result()));
            case ReceiptPayload.Rejected r -> payload.put("status", "rejected").set("error", enc(r.error()));
            case ReceiptPayload.Unknown u -> payload.put("status", "unknown").set("error", enc(u.error()));
        }
        node.set("payload", payload);
        return node;
    }

    public static ObjectNode enc(OperationResult result) {
        ObjectNode node = Json.obj().put("type", result.type().wire());
        switch (result) {
            case OperationResult.InputSubmit s -> Json.putOpt(node, "taskRef", s.taskRef());
            case OperationResult.SessionList l -> { node.set("items", Json.mapArray(l.items(), PacketJson::enc)); Json.putOpt(node, "nextCursor", l.nextCursor()); }
            case OperationResult.SessionCreate c -> { node.set("session", enc(c.session())); node.set("selection", enc(c.selection())); }
            case OperationResult.WorkspaceList l -> { node.set("items", Json.mapArray(l.items(), PacketJson::enc)); node.set("selection", enc(l.selection())); }
            case OperationResult.SelectionGet g -> node.set("selection", enc(g.selection()));
            case OperationResult.WorkspaceSelect s -> node.set("selection", enc(s.selection()));
            case OperationResult.SessionGet g -> {
                node.set("session", enc(g.session()));
                if (g.interactions() != null) node.set("interactions", Json.mapArray(g.interactions(), PacketJson::enc));
            }
            case OperationResult.SessionResume r -> node.put("targetRef", r.targetRef());
            case OperationResult.SessionSelect s -> node.put("scopeRef", s.scopeRef()).put("targetRef", s.targetRef()).put("revision", s.revision()).put("sessionWorkspaceRef", s.sessionWorkspaceRef());
            case OperationResult.TaskGet g -> node.set("task", enc(g.task()));
            case OperationResult.TaskCancel c -> node.put("taskRef", c.taskRef()).put("status", c.status().wire());
            case OperationResult.InteractionRespond r -> node.put("interactionRef", r.interactionRef()).put("status", "applied");
            case OperationResult.CommandHelp h -> node.put("text", h.text());
            case OperationResult.LocaleSet l -> node.put("locale", l.locale()).put("updated", l.updated());
        }
        return node;
    }

    public static ObjectNode enc(SessionWorkspace workspace) { return Json.toNode(workspace); }
    public static ObjectNode enc(NavigationSelection selection) {
        return Json.obj().put("scopeRef", selection.scopeRef()).put("sessionWorkspaceRef", selection.sessionWorkspaceRef())
            .put("targetRef", selection.targetRef()).put("revision", selection.revision());
    }
    private static NavigationSelection decSelection(JsonNode node) {
        Json.onlyFields(node, "scopeRef", "sessionWorkspaceRef", "targetRef", "revision");
        return new NavigationSelection(Json.text(node, "scopeRef"), Json.optText(node, "sessionWorkspaceRef"),
            Json.optText(node, "targetRef"), Json.reqLong(node, "revision"));
    }
    private static SessionWorkspace decWorkspace(JsonNode node) {
        Json.onlyFields(node, "sessionWorkspaceRef", "label", "canCreate", "location");
        return new SessionWorkspace(Json.text(node, "sessionWorkspaceRef"), Json.text(node, "label"),
            node.path("canCreate").asBoolean(false), Json.optText(node, "location"));
    }

    public static ObjectNode enc(SessionSummary summary) {
        ObjectNode node = Json.obj().put("targetRef", summary.targetRef()).put("label", summary.label()).put("available", summary.available());
        Json.putOpt(node, "agentRef", summary.agentRef());
        Json.setOpt(node, "workspace", summary.workspace() == null ? null : enc(summary.workspace()));
        if (summary.execution() != null) {
            var e = summary.execution();
            ObjectNode facts = Json.putOpt(Json.obj().put("status", e.status()).put("revision", e.revision()).put("observedAt", e.observedAt().toString()), "rawStatus", e.rawStatus());
            if (e.input() != null) facts.set("input", Json.toNode(e.input()));
            node.set("execution", facts);
        }
        return node;
    }

    public static ObjectNode enc(TaskSnapshot snapshot) {
        ObjectNode node = Json.obj().put("taskRef", snapshot.taskRef()).put("targetRef", snapshot.targetRef()).put("status", snapshot.status().wire());
        if (!snapshot.summary().isEmpty()) node.set("summary", Json.mapArray(snapshot.summary(), ContentJson::encode));
        return node;
    }

    public static ObjectNode enc(ChannelResponse response) {
        ObjectNode node = Json.obj();
        switch (response) {
            case ChannelResponse.Completed c -> node.put("requestId", c.requestId()).put("status", "completed").set("result", enc(c.result()));
            case ChannelResponse.Accepted a -> Json.putOpt(node.put("requestId", a.requestId()).put("status", "accepted").put("operationRef", a.operationRef()).put("acceptedBy", a.acceptedBy().name().toLowerCase()), "taskRef", a.taskRef());
            case ChannelResponse.Rejected r -> node.put("requestId", r.requestId()).put("status", "rejected").set("error", enc(r.error()));
            case ChannelResponse.Unknown u -> Json.putOpt(node.put("requestId", u.requestId()).put("status", "unknown"), "operationRef", u.operationRef()).set("error", enc(u.error()));
        }
        return node;
    }

    public static ObjectNode enc(DeliveryReceipt receipt) {
        ObjectNode node = Json.obj();
        switch (receipt) {
            case DeliveryReceipt.Accepted a -> Json.putOpt(node.put("deliveryId", a.deliveryId()).put("status", "accepted"), "receiptRef", a.receiptRef());
            case DeliveryReceipt.Failed f -> node.put("deliveryId", f.deliveryId()).put("status", "failed").set("error", enc(f.error()));
            case DeliveryReceipt.Unknown u -> node.put("deliveryId", u.deliveryId()).put("status", "unknown").set("error", enc(u.error()));
        }
        return node;
    }

    public static ObjectNode enc(DeliveryAttempt attempt) { return Json.toNode(attempt); }

    private static void putCompletion(ObjectNode node, EventPayload.TaskCompletion completion) {
        if (completion == null) return;
        ObjectNode c = Json.obj();
        Json.putOpt(c, "query", completion.query());
        Json.putOpt(c, "result", completion.result());
        Json.putOpt(c, "taskScope", completion.taskScope());
        ContentJson.putSources(c, completion.sources());
        node.set("completion", c);
    }

    private static EventPayload.TaskCompletion completion(JsonNode node) {
        if (!node.has("completion")) return null;
        JsonNode value = Json.obj(node, "completion");
        Json.onlyFields(value, "query", "result", "taskScope", "sources");
        return new EventPayload.TaskCompletion(Json.optText(value, "query"), Json.optText(value, "result"),
            Json.optText(value, "taskScope"), ContentJson.decodeSources(value.get("sources")));
    }

    // ---- delivery --------------------------------------------------------------------

    public static ObjectNode enc(ChannelDelivery delivery) {
        ObjectNode node = Json.obj().put("version", delivery.version()).put("deliveryId", delivery.deliveryId());
        node.set("packet", enc(delivery.packet()));
        node.set("routing", Json.toNode(delivery.routing()));
        ObjectNode presentation = Json.obj().put("sourceLabel", delivery.presentation().sourceLabel());
        Json.setOpt(presentation, "source", delivery.presentation().source() == null ? null : Json.mapper().valueToTree(delivery.presentation().source()));
        Json.setOpt(presentation, "notification", delivery.presentation().notification() == null ? null : Json.mapper().valueToTree(delivery.presentation().notification()));
        node.set("presentation", presentation);
        node.set("actions", Json.mapArray(delivery.actions(), Json::toNode));
        return node;
    }

    public static ChannelDelivery decDelivery(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "version", "deliveryId", "packet", "routing", "presentation", "actions");
        JsonNode routing = Json.obj(node, "routing");
        Json.onlyFields(routing, "entryRef", "destinationRef", "destinationRevision");
        JsonNode pres = Json.obj(node, "presentation");
        Json.onlyFields(pres, "sourceLabel", "source", "notification");
        ChannelDelivery.Source source = pres.has("source") ? Json.fromNode(Json.obj(pres, "source"), ChannelDelivery.Source.class) : null;
        ChannelDelivery.Notification notification = pres.has("notification") ? Json.fromNode(Json.obj(pres, "notification"), ChannelDelivery.Notification.class) : null;
        List<ChannelDelivery.Action> actions = Json.mapList(Json.optArray(node, "actions"), a -> Json.fromNode(a, ChannelDelivery.Action.class));
        return new ChannelDelivery(Json.text(node, "version"), Json.text(node, "deliveryId"), decEvent(Json.obj(node, "packet")),
            new ChannelDelivery.Routing(Json.text(routing, "entryRef"), Json.text(routing, "destinationRef"), Json.reqLong(routing, "destinationRevision")),
            new ChannelDelivery.Presentation(Json.text(pres, "sourceLabel"), source, notification), actions);
    }

    // ---- backend events --------------------------------------------------------------

    public static ObjectNode enc(VerifiedBackendEvent event) {
        ObjectNode node = Json.obj().put("backendEventRef", event.backendEventRef());
        node.set("source", enc(event.source()));
        Json.putOpt(node, "operationRef", event.operationRef());
        Json.putOpt(node, "targetRef", event.targetRef());
        Json.putOpt(node, "taskRef", event.taskRef());
        node.put("type", event.type().wire()).put("occurredAt", event.occurredAt().toString());
        Json.setOpt(node, "order", event.order() == null ? null : enc(event.order()));
        node.set("payload", enc(event.type(), event.payload()));
        Json.setOpt(node, "observation", event.observation() == null ? null : Json.toNode(event.observation()));
        return node;
    }

    public static VerifiedBackendEvent decVerifiedEvent(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "backendEventRef", "source", "operationRef", "targetRef", "taskRef", "type",
            "occurredAt", "order", "payload", "observation");
        EventType type = EventType.parse(Json.text(node, "type"));
        JsonNode orderNode = Json.optObj(node, "order");
        JsonNode obs = Json.optObj(node, "observation");
        VerifiedBackendEvent.Observation observation = obs == null ? null : new VerifiedBackendEvent.Observation(
            Json.text(obs, "serviceRef"), Json.text(obs, "sinkRef"), Json.text(obs, "ref"),
            Json.reqLong(obs, "revision"), Json.text(obs, "eventDigest"));
        return new VerifiedBackendEvent(Json.text(node, "backendEventRef"), decSource(Json.obj(node, "source")),
            Json.optText(node, "operationRef"), Json.optText(node, "targetRef"), Json.optText(node, "taskRef"),
            type, Json.instant(node, "occurredAt"), orderNode == null ? null : decOrder(orderNode),
            decAgentPayload(type, Json.obj(node, "payload")), observation);
    }

    public static ObjectNode enc(AgentEvent event) {
        ObjectNode node = Json.obj().put("version", event.version()).put("eventId", event.eventId())
            .put("type", event.type()).put("occurredAt", event.occurredAt().toString());
        node.set("resource", Json.toNode(event.resource()));
        Json.setOpt(node, "correlation", event.correlation() == null ? null : Json.toNode(event.correlation()));
        Json.setOpt(node, "order", event.order() == null ? null : enc(event.order()));
        node.set("payload", enc(event.eventType(), event.payload()));
        return node;
    }

    public static AgentEvent decAgentEvent(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "version", "eventId", "type", "occurredAt", "resource", "correlation", "order", "payload");
        JsonNode resNode = Json.obj(node, "resource");
        Json.onlyFields(resNode, "sessionId", "runId", "taskId");
        JsonNode corrNode = Json.optObj(node, "correlation");
        AgentEvent.AgentCorrelation correlation = null;
        if (corrNode != null) {
            Json.onlyFields(corrNode, "requestKey", "causedByEventId");
            correlation = new AgentEvent.AgentCorrelation(Json.optText(corrNode, "requestKey"), Json.optText(corrNode, "causedByEventId"));
        }
        JsonNode orderNode = Json.optObj(node, "order");
        EventType type = EventType.parse(Json.text(node, "type"));
        AgentEventPayload payload = decAgentPayload(type, Json.obj(node, "payload"));
        if (payload instanceof AgentEventPayload.InteractionRequired req && resNode.hasNonNull("taskId")) {
            var v = req.interaction();
            payload = new AgentEventPayload.InteractionRequired(new BackendInteraction(v.backendInteractionId(), v.revision(), v.expiresAt(), v.prompt(), Json.text(resNode, "taskId")));
        }
        return new AgentEvent(Json.text(node, "version"), Json.text(node, "eventId"), Json.text(node, "type"),
            Json.instant(node, "occurredAt"),
            new AgentEvent.Resource(Json.text(resNode, "sessionId"), Json.optText(resNode, "runId"), Json.optText(resNode, "taskId")),
            correlation, orderNode == null ? null : decOrder(orderNode), payload);
    }

    private static ObjectNode enc(EventType type, AgentEventPayload payload) {
        ObjectNode node = Json.obj();
        switch (payload) {
            case AgentEventPayload.MessageReady r -> { node.set("content", Json.mapArray(r.content(), ContentJson::encode)); Json.putOpt(node.put("backendMessageId", r.backendMessageId()), "replyToBackendMessageId", r.replyToBackendMessageId()); ContentJson.putSources(node, r.sources()); }
            case AgentEventPayload.TaskStarted s -> node.put("backendTaskId", s.backendTaskId()).put("revision", s.revision());
            case AgentEventPayload.TaskProgress p -> Json.putOpt(Json.putOpt(node.put("backendTaskId", p.backendTaskId()).put("revision", p.revision()), "summary", p.summary()), "progress", p.progress());
            case AgentEventPayload.TaskWaiting w -> { Json.putOpt(node.put("backendTaskId", w.backendTaskId()).put("revision", w.revision()), "reason", w.reason()); putCompletion(node, w.completion()); }
            case AgentEventPayload.TaskCompleted c -> { node.put("backendTaskId", c.backendTaskId()).put("revision", c.revision()).set("backendResultMessageIds", Json.strArray(c.backendResultMessageIds())); node.set("files", Json.mapArray(c.files(), ContentJson::encode)); putCompletion(node, c.completion()); }
            case AgentEventPayload.TaskFailed f -> { node.put("backendTaskId", f.backendTaskId()).put("revision", f.revision()).set("error", enc(f.error())); node.set("backendResultMessageIds", Json.strArray(f.backendResultMessageIds())); putCompletion(node, f.completion()); }
            case AgentEventPayload.TaskCancelled c -> { Json.putOpt(node.put("backendTaskId", c.backendTaskId()).put("revision", c.revision()), "reason", c.reason()); putCompletion(node, c.completion()); }
            case AgentEventPayload.TaskArtifact a -> node.put("backendTaskId", a.backendTaskId()).set("files", Json.mapArray(a.files(), ContentJson::encode));
            case AgentEventPayload.InteractionRequired r -> {
                var i = r.interaction();
                ObjectNode itx = Json.putOpt(node.putObject("interaction").put("backendInteractionId", i.backendInteractionId()).put("revision", i.revision()), "expiresAt", i.expiresAt());
                itx.set("prompt", ContentJson.encode(i.prompt()));
                Json.putOpt(itx, "backendTaskId", i.backendTaskId());
            }
            case AgentEventPayload.InteractionResolved r -> node.put("outcome", r.outcome().wire()).set("ref", Json.toNode(r.ref()));
            case AgentEventPayload.InteractionExpired e -> { node.set("ref", Json.toNode(e.ref())); Json.putOpt(node, "reason", e.reason()); }
            case AgentEventPayload.InteractionCancelled c -> { node.set("ref", Json.toNode(c.ref())); Json.putOpt(node, "reason", c.reason()); }
        }
        return node;
    }

    private static List<BackendFileGrant> decFiles(JsonNode node) {
        return Json.mapList(Json.optArray(node, "files"), ContentJson::decodeBackendFile);
    }

    private static AgentEventPayload decAgentPayload(EventType type, JsonNode node) {
        return switch (type) {
            case MESSAGE_READY -> { Json.onlyFields(node, "content", "backendMessageId", "replyToBackendMessageId", "sources"); yield new AgentEventPayload.MessageReady(ContentJson.decodeNormalizedContent(node.get("content")), Json.text(node, "backendMessageId"), Json.optText(node, "replyToBackendMessageId"), ContentJson.decodeSources(node.get("sources"))); }
            case TASK_STARTED -> { Json.onlyFields(node, "backendTaskId", "revision"); yield new AgentEventPayload.TaskStarted(Json.text(node, "backendTaskId"), Json.reqLong(node, "revision")); }
            case TASK_PROGRESS -> { Json.onlyFields(node, "backendTaskId", "revision", "summary", "progress"); yield new AgentEventPayload.TaskProgress(Json.text(node, "backendTaskId"), Json.reqLong(node, "revision"), Json.optText(node, "summary"), Json.optDouble(node, "progress")); }
            case TASK_WAITING -> { Json.onlyFields(node, "backendTaskId", "revision", "reason", "completion"); yield new AgentEventPayload.TaskWaiting(Json.text(node, "backendTaskId"), Json.reqLong(node, "revision"), Json.optText(node, "reason"), completion(node)); }
            case TASK_COMPLETED -> { Json.onlyFields(node, "backendTaskId", "revision", "backendResultMessageIds", "files", "completion"); yield new AgentEventPayload.TaskCompleted(Json.text(node, "backendTaskId"), Json.reqLong(node, "revision"), strings(node, "backendResultMessageIds"), decFiles(node), completion(node)); }
            case TASK_FAILED -> { Json.onlyFields(node, "backendTaskId", "revision", "error", "backendResultMessageIds", "completion"); yield new AgentEventPayload.TaskFailed(Json.text(node, "backendTaskId"), Json.reqLong(node, "revision"), decError(Json.obj(node, "error")), strings(node, "backendResultMessageIds"), completion(node)); }
            case TASK_CANCELLED -> { Json.onlyFields(node, "backendTaskId", "revision", "reason", "completion"); yield new AgentEventPayload.TaskCancelled(Json.text(node, "backendTaskId"), Json.reqLong(node, "revision"), Json.optText(node, "reason"), completion(node)); }
            case TASK_ARTIFACT -> { Json.onlyFields(node, "backendTaskId", "files"); yield new AgentEventPayload.TaskArtifact(Json.text(node, "backendTaskId"), decFiles(node)); }
            case INTERACTION_REQUIRED -> {
                Json.onlyFields(node, "interaction");
                JsonNode i = Json.obj(node, "interaction");
                Json.onlyFields(i, "backendInteractionId", "revision", "expiresAt", "prompt", "backendTaskId");
                yield new AgentEventPayload.InteractionRequired(new BackendInteraction(Json.text(i, "backendInteractionId"), Json.reqLong(i, "revision"), Json.optInstant(i, "expiresAt"), ContentJson.decodePrompt(Json.obj(i, "prompt")), Json.optText(i, "backendTaskId")));
            }
            case INTERACTION_RESOLVED -> { Json.onlyFields(node, "ref", "outcome"); yield new AgentEventPayload.InteractionResolved(Json.fromNode(Json.obj(node, "ref"), BackendInteractionRef.class), EventPayload.Outcome.parse(Json.text(node, "outcome"))); }
            case INTERACTION_EXPIRED -> { Json.onlyFields(node, "ref", "reason"); yield new AgentEventPayload.InteractionExpired(Json.fromNode(Json.obj(node, "ref"), BackendInteractionRef.class), Json.optText(node, "reason")); }
            case INTERACTION_CANCELLED -> { Json.onlyFields(node, "ref", "reason"); yield new AgentEventPayload.InteractionCancelled(Json.fromNode(Json.obj(node, "ref"), BackendInteractionRef.class), Json.optText(node, "reason")); }
        };
    }

    // ---- ingress ---------------------------------------------------------------------

    public static IngressRequest decIngress(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "version", "requestId", "identity", "routing", "operation");
        JsonNode op = Json.obj(node, "operation");
        Json.onlyFields(op, "type", "payload");
        JsonNode payload = op.get("payload");
        if (payload == null || payload.isNull()) payload = Json.obj();
        if (!payload.isObject()) throw Json.invalid("operation.payload must be an object");
        return new IngressRequest(Json.text(node, "version"), Json.text(node, "requestId"),
            Json.fromNode(Json.obj(node, "identity"), IngressRequest.Identity.class),
            Json.fromNode(Json.obj(node, "routing"), IngressRequest.Routing.class),
            decOperation(Json.text(op, "type"), payload));
    }

    public static ObjectNode enc(IngressRequest request) {
        ObjectNode node = Json.obj().put("version", request.version()).put("requestId", request.requestId());
        node.set("identity", Json.toNode(request.identity()));
        node.set("routing", Json.toNode(request.routing()));
        node.set("operation", enc(request.operation()));
        return node;
    }

    public static ObjectNode enc(ChannelOperation operation) {
        ObjectNode node = Json.obj().put("type", operation.type());
        node.set("payload", encPayload(operation));
        return node;
    }

    private static ObjectNode encPayload(ChannelOperation operation) {
        ObjectNode node = Json.obj();
        switch (operation) {
            case ChannelOperation.InputSubmit s -> {
                Json.putOpt(node, "targetRef", s.targetRef()).put("interpretation", s.interpretation().wire());
                Json.putOpt(node, "expectedBindingRevision", s.expectedBindingRevision());
                node.set("content", Json.mapArray(s.content(), ContentJson::encode));
                Json.putOpt(node, "replyToMessageRef", s.replyToMessageRef());
            }
            case ChannelOperation.SessionList l -> { Json.putOpt(node, "agentRef", l.agentRef()).set("page", enc(l.page())); Json.putOpt(node, "sessionWorkspaceRef", l.sessionWorkspaceRef()); }
            case ChannelOperation.SessionSelect s -> {
                node.put("targetRef", s.targetRef()).put("expectedBindingRevision", s.expectedBindingRevision());
                if (s.allowWorkspaceChange()) node.put("allowWorkspaceChange", true);
            }
            case ChannelOperation.SessionCreate c -> node.put("sessionWorkspaceRef", c.sessionWorkspaceRef()).put("userPrompt", c.userPrompt()).put("expectedBindingRevision", c.expectedBindingRevision());
            case ChannelOperation.SelectionGet ignored -> {}
            case ChannelOperation.WorkspaceList ignored -> {}
            case ChannelOperation.WorkspaceSelect s -> node.put("sessionWorkspaceRef", s.sessionWorkspaceRef()).put("expectedBindingRevision", s.expectedBindingRevision());
            case ChannelOperation.SessionGet g -> node.put("targetRef", g.targetRef());
            case ChannelOperation.SessionResume r -> node.put("targetRef", r.targetRef());
            case ChannelOperation.TaskGet g -> node.put("taskRef", g.taskRef());
            case ChannelOperation.TaskCancel c -> Json.putOpt(node.put("taskRef", c.taskRef()), "reason", c.reason());
            case ChannelOperation.InteractionRespond r -> node.setAll(enc(r.payload()));
            case ChannelOperation.CommandHelp ignored -> {}
            case ChannelOperation.LocaleSet l -> Json.putOpt(node, "locale", l.locale());
        }
        return node;
    }

    public static ChannelOperation decOperation(String type, JsonNode node) {
        return switch (type) {
            case "input.submit" -> { Json.onlyFields(node, "targetRef", "interpretation", "content", "replyToMessageRef", "type", "expectedBindingRevision"); yield new ChannelOperation.InputSubmit(Json.optText(node, "targetRef"), interpretation(Json.optText(node, "interpretation")), ContentJson.decodeContent(node.get("content")), Json.optText(node, "replyToMessageRef"), node.has("expectedBindingRevision") ? Json.reqLong(node, "expectedBindingRevision") : null); }
            case "session.list" -> { Json.onlyFields(node, "agentRef", "page", "type", "sessionWorkspaceRef"); JsonNode page = Json.optObj(node, "page"); yield new ChannelOperation.SessionList(Json.optText(node, "agentRef"), page == null ? PageRequest.first() : decPage(page), Json.optText(node, "sessionWorkspaceRef")); }
            case "session.select" -> {
                Json.onlyFields(node, "targetRef", "expectedBindingRevision", "allowWorkspaceChange", "type");
                yield new ChannelOperation.SessionSelect(Json.text(node, "targetRef"), Json.reqLong(node, "expectedBindingRevision"),
                    node.path("allowWorkspaceChange").asBoolean(false));
            }
            case "session.create" -> { Json.onlyFields(node, "sessionWorkspaceRef", "userPrompt", "expectedBindingRevision"); yield new ChannelOperation.SessionCreate(Json.text(node, "sessionWorkspaceRef"), Json.text(node, "userPrompt"), Json.reqLong(node, "expectedBindingRevision")); }
            case "selection.get" -> { Json.onlyFields(node); yield new ChannelOperation.SelectionGet(); }
            case "workspace.list" -> { Json.onlyFields(node); yield new ChannelOperation.WorkspaceList(); }
            case "workspace.select" -> { Json.onlyFields(node, "sessionWorkspaceRef", "expectedBindingRevision"); yield new ChannelOperation.WorkspaceSelect(Json.text(node, "sessionWorkspaceRef"), Json.reqLong(node, "expectedBindingRevision")); }
            case "session.get" -> { Json.onlyFields(node, "targetRef", "type"); yield new ChannelOperation.SessionGet(Json.text(node, "targetRef")); }
            case "session.resume" -> { Json.onlyFields(node, "targetRef", "type"); yield new ChannelOperation.SessionResume(Json.text(node, "targetRef")); }
            case "task.get" -> { Json.onlyFields(node, "taskRef", "type"); yield new ChannelOperation.TaskGet(Json.text(node, "taskRef")); }
            case "task.cancel" -> { Json.onlyFields(node, "taskRef", "reason", "type"); yield new ChannelOperation.TaskCancel(Json.text(node, "taskRef"), Json.optText(node, "reason")); }
            case "interaction.respond" -> { Json.onlyFields(node, "interactionRef", "expectedRevision", "response", "type"); yield new ChannelOperation.InteractionRespond(decRespondPayload(node)); }
            case "command.help" -> { Json.onlyFields(node, "type"); yield new ChannelOperation.CommandHelp(); }
            case "locale.set" -> { Json.onlyFields(node, "locale", "type"); yield new ChannelOperation.LocaleSet(Json.optText(node, "locale")); }
            default -> throw Json.invalid("unknown operation type: " + type);
        };
    }

    public static ChannelResponse decChannelResponse(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "requestId", "status", "result", "operationRef", "taskRef", "error", "acceptedBy");
        String requestId = Json.text(node, "requestId");
        return switch (Json.text(node, "status")) {
            case "completed" -> new ChannelResponse.Completed(requestId, decOperationResult(Json.obj(node, "result")));
            case "accepted" -> new ChannelResponse.Accepted(requestId, Json.text(node, "operationRef"), Json.optText(node, "taskRef"),
                switch (Json.optText(node, "acceptedBy") == null ? "channel" : Json.text(node, "acceptedBy")) {
                    case "channel" -> ReceiptPayload.AcceptedBy.CHANNEL;
                    case "agent" -> ReceiptPayload.AcceptedBy.AGENT;
                    default -> throw Json.invalid("invalid acceptance authority");
                });
            case "rejected" -> new ChannelResponse.Rejected(requestId, decError(Json.obj(node, "error")));
            case "unknown" -> new ChannelResponse.Unknown(requestId, Json.optText(node, "operationRef"), decError(Json.obj(node, "error")));
            default -> throw Json.invalid("unknown response status: " + Json.text(node, "status"));
        };
    }

    public static OperationResult decOperationResult(JsonNode node) {
        Json.onlyFields(node, "type", "taskRef", "items", "nextCursor", "session", "scopeRef", "targetRef",
            "revision", "task", "status", "interactionRef", "subscriptionRef", "sessionWorkspaceRef", "selection",
            "interactions", "text", "locale", "updated");
        return switch (CommandType.parse(Json.text(node, "type"))) {
            case WORKSPACE_LIST -> new OperationResult.WorkspaceList(Json.mapList(Json.array(node, "items"), PacketJson::decWorkspace), decSelection(Json.obj(node, "selection")));
            case SELECTION_GET -> new OperationResult.SelectionGet(decSelection(Json.obj(node, "selection")));
            case WORKSPACE_SELECT -> new OperationResult.WorkspaceSelect(decSelection(Json.obj(node, "selection")));
            case SESSION_CREATE -> new OperationResult.SessionCreate(decSession(Json.obj(node, "session")), decSelection(Json.obj(node, "selection")));
            case INPUT_SUBMIT -> new OperationResult.InputSubmit(Json.optText(node, "taskRef"));
            case SESSION_LIST -> new OperationResult.SessionList(Json.mapList(Json.optArray(node, "items"), PacketJson::decSession), Json.optText(node, "nextCursor"));
            case SESSION_GET -> new OperationResult.SessionGet(decSession(Json.obj(node, "session")), node.has("interactions") ? Json.mapList(Json.array(node, "interactions"), PacketJson::decEvent) : null);
            case SESSION_RESUME -> new OperationResult.SessionResume(Json.text(node, "targetRef"));
            case SESSION_SELECT -> new OperationResult.SessionSelect(Json.text(node, "scopeRef"), Json.text(node, "targetRef"), Json.reqLong(node, "revision"), Json.optText(node, "sessionWorkspaceRef"));
            case TASK_GET -> new OperationResult.TaskGet(decTask(Json.obj(node, "task")));
            case TASK_CANCEL -> new OperationResult.TaskCancel(Json.text(node, "taskRef"), TaskStatus.parse(Json.text(node, "status")));
            case INTERACTION_RESPOND -> new OperationResult.InteractionRespond(Json.text(node, "interactionRef"));
            case COMMAND_HELP -> new OperationResult.CommandHelp(Json.text(node, "text"));
            case LOCALE_SET -> new OperationResult.LocaleSet(Json.text(node, "locale"), node.path("updated").asBoolean(false));
        };
    }

    private static SessionSummary decSession(JsonNode node) {
        Json.onlyFields(node, "targetRef", "label", "available", "agentRef", "execution", "workspace");
        SessionExecutionState execution = null;
        if (node.has("execution")) {
            JsonNode v = Json.obj(node, "execution");
            Json.onlyFields(v, "status", "revision", "observedAt", "rawStatus", "input");
            InputAvailability input = null;
            if (v.has("input")) {
                JsonNode a = Json.obj(v, "input");
                Json.onlyFields(a, "allowed", "mode", "reason");
                if (!a.path("allowed").isBoolean()) throw new IllegalArgumentException("invalid input availability");
                input = new InputAvailability(a.path("allowed").booleanValue(), Json.text(a, "mode"), Json.text(a, "reason"));
            }
            execution = new SessionExecutionState(Json.text(v, "status"), Json.reqLong(v, "revision"), Instant.parse(Json.text(v, "observedAt")), Json.optText(v, "rawStatus"), input);
        }
        return new SessionSummary(Json.text(node, "targetRef"), Json.text(node, "label"), Json.optText(node, "agentRef"),
            Json.optBool(node, "available", true), execution, node.has("workspace") ? decWorkspace(Json.obj(node, "workspace")) : null);
    }

    private static TaskSnapshot decTask(JsonNode node) {
        Json.onlyFields(node, "taskRef", "targetRef", "status", "summary");
        JsonNode content = node.get("summary");
        return new TaskSnapshot(Json.text(node, "taskRef"), Json.text(node, "targetRef"), TaskStatus.parse(Json.text(node, "status")),
            content != null && content.isArray() ? ContentJson.decodeContent(content) : List.of());
    }

    public static DeliveryReceipt decDeliveryReceipt(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "deliveryId", "status", "receiptRef", "error");
        String deliveryId = Json.text(node, "deliveryId");
        return switch (Json.text(node, "status")) {
            case "accepted" -> new DeliveryReceipt.Accepted(deliveryId, Json.optText(node, "receiptRef"));
            case "failed" -> new DeliveryReceipt.Failed(deliveryId, decError(Json.obj(node, "error")));
            case "unknown" -> new DeliveryReceipt.Unknown(deliveryId, decError(Json.obj(node, "error")));
            default -> throw Json.invalid("unknown delivery status");
        };
    }

    public static DeliveryAttempt decDeliveryAttempt(String json) {
        JsonNode node = Json.read(json);
        Json.onlyFields(node, "timeoutMs");
        return new DeliveryAttempt(Json.reqLong(node, "timeoutMs"));
    }

    public static Instant parseInstant(String value) { return Instant.parse(value); }
    public static TaskStatus taskStatus(String wire) { return TaskStatus.parse(wire); }
    public static ContentPart.PartType partType(String wire) {
        for (var t : ContentPart.PartType.values()) if (t.wire().equals(wire)) return t;
        throw Json.invalid("unknown content type: " + wire);
    }
}
