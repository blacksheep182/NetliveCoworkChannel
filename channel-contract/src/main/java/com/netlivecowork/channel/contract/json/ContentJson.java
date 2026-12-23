package com.netlivecowork.channel.contract.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.*;
import java.util.*;

/** 内容、提示、答案与后端文件授权的 JSON 编解码。 */
public final class ContentJson {

    private ContentJson() {
    }

    public static ObjectNode encode(ContentPart part) {
        ObjectNode node = Json.obj().put("partId", part.partId()).put("type", part.type().wire());
        switch (part) {
            case ContentPart.Text t -> node.put("text", t.text()).put("format", t.format().wire());
            case ContentPart.Image i -> Json.putOpt(node.put("fileRef", i.fileRef()), "alt", i.alt());
            case ContentPart.FilePart f -> node.put("fileRef", f.fileRef());
            case ContentPart.MessageReference r -> {
                node.put("messageRef", r.messageRef());
                if (r.preview() != null) {
                    ObjectNode p = node.putObject("preview");
                    p.set("content", Json.mapArray(r.preview().content(), ContentJson::encode));
                    p.put("truncated", r.preview().truncated());
                }
            }
        }
        return node;
    }

    public static ContentPart decodePart(JsonNode node) {
        Json.onlyFields(node, "partId", "type", "text", "format", "fileRef", "alt", "messageRef", "preview");
        return switch (partType(node)) {
            case TEXT -> new ContentPart.Text(Json.text(node, "partId"), Json.text(node, "text"), format(Json.optText(node, "format")));
            case IMAGE -> new ContentPart.Image(Json.text(node, "partId"), Json.text(node, "fileRef"), Json.optText(node, "alt"));
            case FILE -> new ContentPart.FilePart(Json.text(node, "partId"), Json.text(node, "fileRef"));
            case MESSAGE_REFERENCE -> new ContentPart.MessageReference(Json.text(node, "partId"), Json.text(node, "messageRef"), preview(node));
        };
    }

    private static ContentPart.MessageReference.Preview preview(JsonNode node) {
        JsonNode value = Json.optObj(node, "preview");
        if (value == null) return null;
        Json.onlyFields(value, "content", "truncated");
        List<BasicContentPart> parts = Json.mapList(Json.optArray(value, "content"), item -> {
            if (decodePart(item) instanceof BasicContentPart b) return b;
            throw Json.invalid("preview.content cannot contain message references");
        });
        return new ContentPart.MessageReference.Preview(parts, Json.optBool(value, "truncated", false));
    }

    private static ContentPart.PartType partType(JsonNode node) {
        String wire = Json.text(node, "type");
        for (ContentPart.PartType t : ContentPart.PartType.values()) if (t.wire().equals(wire)) return t;
        throw Json.invalid("unknown content part type: " + wire);
    }

    private static ContentPart.Text.Format format(String raw) {
        if (raw == null) return ContentPart.Text.Format.PLAIN;
        for (ContentPart.Text.Format f : ContentPart.Text.Format.values()) if (f.wire().equals(raw)) return f;
        throw Json.invalid("unknown text format: " + raw);
    }

    public static List<ContentPart> decodeContent(JsonNode node) {
        if (node == null || !node.isArray() || node.isEmpty()) throw Json.invalid("content array is required");
        return Json.mapList(node, ContentJson::decodePart);
    }

    public static ArrayNode encodeSources(List<WebSource> sources) {
        ArrayNode arr = Json.arr();
        if (sources == null) return arr;
        for (WebSource s : sources) {
            arr.add(Json.obj().put("url", s.url()).put("title", s.title())
                .put("domain", s.domain()).put("kind", s.kind()));
        }
        return arr;
    }

    public static void putSources(ObjectNode node, List<WebSource> sources) {
        if (sources != null && !sources.isEmpty()) {
            node.set("sources", encodeSources(sources));
        }
    }

    public static List<WebSource> decodeSources(JsonNode node) {
        if (node == null || node.isNull()) return List.of();
        if (!node.isArray()) throw Json.invalid("sources must be an array");
        if (node.size() > WebSource.MAX_COUNT) {
            throw Json.invalid("sources exceeds max count " + WebSource.MAX_COUNT);
        }
        List<WebSource> result = new ArrayList<>(node.size());
        for (JsonNode item : node) {
            if (!item.isObject()) throw Json.invalid("source item must be an object");
            Json.onlyFields(item, "url", "title", "domain", "kind");
            result.add(new WebSource(Json.text(item, "url"), Json.text(item, "title"),
                Json.text(item, "domain"), Json.text(item, "kind")));
        }
        return List.copyOf(result);
    }

    public static ObjectNode encode(ChannelMessage message) {
        ObjectNode node = Json.putOpt(Json.obj().put("messageRef", message.messageRef()), "replyToMessageRef", message.replyToMessageRef());
        node.set("content", Json.mapArray(message.content(), ContentJson::encode));
        putSources(node, message.sources());
        return node;
    }

    public static ChannelMessage decodeMessage(JsonNode node) {
        Json.onlyFields(node, "messageRef", "content", "replyToMessageRef", "sources");
        return new ChannelMessage(Json.text(node, "messageRef"), decodeContent(node.get("content")),
            Json.optText(node, "replyToMessageRef"), decodeSources(node.get("sources")));
    }

    public static ObjectNode encode(NormalizedContentPart part) {
        ObjectNode node = Json.obj().put("partId", part.partId()).put("type", part.type().wire());
        switch (part) {
            case NormalizedContentPart.Text t -> node.put("text", t.text()).put("format", t.format().wire());
            case NormalizedContentPart.Image i -> { node.set("file", encode(i.file())); Json.putOpt(node, "alt", i.alt()); }
            case NormalizedContentPart.FilePart f -> node.set("file", encode(f.file()));
            case NormalizedContentPart.MessageReference r -> {
                node.put("backendMessageId", r.backendMessageId());
                node.set("preview", Json.mapArray(r.preview(), ContentJson::encode));
                node.put("truncated", r.truncated());
            }
        }
        return node;
    }

    public static NormalizedContentPart decodeNormalizedPart(JsonNode node) {
        Json.onlyFields(node, "partId", "type", "text", "format", "file", "alt", "backendMessageId", "preview", "truncated");
        return switch (partType(node)) {
            case TEXT -> new NormalizedContentPart.Text(Json.text(node, "partId"), Json.text(node, "text"), format(Json.optText(node, "format")));
            case IMAGE -> new NormalizedContentPart.Image(Json.text(node, "partId"), decodeBackendFile(Json.obj(node, "file")), Json.optText(node, "alt"));
            case FILE -> new NormalizedContentPart.FilePart(Json.text(node, "partId"), decodeBackendFile(Json.obj(node, "file")));
            case MESSAGE_REFERENCE -> new NormalizedContentPart.MessageReference(Json.text(node, "partId"), Json.text(node, "backendMessageId"),
                Json.mapList(Json.optArray(node, "preview"), item -> {
                    if (decodeNormalizedPart(item) instanceof NormalizedContentPart.Text t) return t;
                    throw Json.invalid("normalized preview may only contain text");
                }), Json.optBool(node, "truncated", false));
        };
    }

    public static List<NormalizedContentPart> decodeNormalizedContent(JsonNode node) {
        if (node == null || !node.isArray() || node.isEmpty()) throw Json.invalid("content array is required");
        return Json.mapList(node, ContentJson::decodeNormalizedPart);
    }

    public static ObjectNode encode(BackendFileGrant grant) { return Json.toNode(grant); }
    public static ObjectNode encode(FileMetadata metadata) { return Json.toNode(metadata); }
    public static FileMetadata decodeMetadata(JsonNode node) {
        Json.onlyFields(node, "name", "mediaType", "sizeBytes");
        return new FileMetadata(Json.text(node, "name"), Json.text(node, "mediaType"), Json.reqLong(node, "sizeBytes"));
    }

    public static BackendFileGrant decodeBackendFile(JsonNode node) {
        Json.onlyFields(node, "backendFileId", "metadata");
        return new BackendFileGrant(Json.text(node, "backendFileId"), decodeMetadata(Json.obj(node, "metadata")));
    }

    public static ObjectNode encode(InteractionPrompt prompt) {
        ObjectNode node = Json.obj();
        switch (prompt) {
            case InteractionPrompt.Approval a -> {
                node.put("kind", "approval").set("content", encodeContent(a.content()));
                if (a.operation() != null) {
                    ObjectNode op = node.putObject("operation").put("name", a.operation().name());
                    op.set("arguments", a.operation().arguments());
                    Json.putOpt(op, "editSchemaRef", a.operation().editSchemaRef());
                }
                node.set("allowedResponses", encodeAllowed(a.allowedResponses()));
            }
            case InteractionPrompt.Questions q -> {
                node.put("kind", "questions").set("content", encodeContent(q.content()));
                node.set("questions", Json.mapArray(q.questions(), ContentJson::encode));
                node.set("allowedResponses", encodeAllowed(q.allowedResponses()));
            }
        }
        return node;
    }

    public static InteractionPrompt decodePrompt(JsonNode node) {
        Json.onlyFields(node, "kind", "content", "operation", "allowedResponses", "questions");
        String kind = Json.text(node, "kind");
        JsonNode contentNode = node.get("content");
        List<ContentPart> content = contentNode != null && contentNode.isArray() && contentNode.isEmpty() ? List.of() : decodeContent(contentNode);
        Set<InteractionPrompt.AllowedResponse> allowed = decodeAllowed(node.get("allowedResponses"));
        return switch (kind) {
            case "approval" -> {
                JsonNode op = Json.optObj(node, "operation");
                InteractionPrompt.Approval.Operation operation = null;
                if (op != null) {
                    Json.onlyFields(op, "name", "arguments", "editSchemaRef");
                    operation = new InteractionPrompt.Approval.Operation(Json.text(op, "name"), op.get("arguments"), Json.optText(op, "editSchemaRef"));
                }
                yield new InteractionPrompt.Approval(content, operation, allowed);
            }
            case "questions" -> new InteractionPrompt.Questions(content, Json.mapList(Json.array(node, "questions"), ContentJson::decodeQuestion), allowed);
            default -> throw Json.invalid("unknown prompt kind: " + kind);
        };
    }

    private static ArrayNode encodeContent(List<ContentPart> content) { return Json.mapArray(content, ContentJson::encode); }
    private static ArrayNode encodeAllowed(Set<InteractionPrompt.AllowedResponse> allowed) {
        return Json.strArray(allowed.stream().map(InteractionPrompt.AllowedResponse::wire).sorted().toList());
    }

    private static Set<InteractionPrompt.AllowedResponse> decodeAllowed(JsonNode array) {
        Set<InteractionPrompt.AllowedResponse> allowed = EnumSet.noneOf(InteractionPrompt.AllowedResponse.class);
        if (array == null || array.isNull()) return allowed;
        if (!array.isArray()) throw Json.invalid("allowedResponses must be an array");
        for (JsonNode item : array) {
            String wire = item.asText();
            boolean matched = false;
            for (InteractionPrompt.AllowedResponse v : InteractionPrompt.AllowedResponse.values()) {
                if (v.wire().equals(wire)) { allowed.add(v); matched = true; }
            }
            if (!matched) throw Json.invalid("unknown allowed response: " + wire);
        }
        return allowed;
    }

    public static ObjectNode encode(QuestionItem item) {
        ObjectNode node = Json.obj().put("questionId", item.questionId()).put("required", item.required());
        node.set("content", encodeContent(item.content()));
        ObjectNode input = node.putObject("input");
        switch (item.input()) {
            case QuestionItem.Input.TextInput ignored -> input.put("type", "text");
            case QuestionItem.Input.ChoiceInput c -> {
                input.put("type", "choice").put("multiple", c.multiple()).put("allowOther", c.allowOther());
                input.set("options", Json.mapArray(c.options(), o -> Json.putOpt(
                    Json.obj().put("optionId", o.optionId()).put("label", o.label()).put("recommended", o.recommended()),
                    "description", o.description())));
            }
        }
        return node;
    }

    public static QuestionItem decodeQuestion(JsonNode node) {
        Json.onlyFields(node, "questionId", "content", "required", "input");
        JsonNode in = Json.obj(node, "input");
        Json.onlyFields(in, "type", "multiple", "allowOther", "options");
        QuestionItem.Input input = switch (Json.text(in, "type")) {
            case "text" -> new QuestionItem.Input.TextInput();
            case "choice" -> new QuestionItem.Input.ChoiceInput(Json.optBool(in, "multiple", false), Json.optBool(in, "allowOther", false),
                Json.mapList(Json.array(in, "options"), o -> {
                    Json.onlyFields(o, "optionId", "label", "description", "recommended");
                    return new QuestionItem.ChoiceOption(Json.text(o, "optionId"), Json.text(o, "label"), Json.optText(o, "description"), Json.optBool(o, "recommended", false));
                }));
            default -> throw Json.invalid("unknown question input type: " + Json.text(in, "type"));
        };
        return new QuestionItem(Json.text(node, "questionId"), decodeContent(node.get("content")), Json.optBool(node, "required", false), input);
    }

    public static ObjectNode encode(InteractionResponse response) {
        ObjectNode node = Json.obj();
        switch (response) {
            case InteractionResponse.Approve a -> Json.setOpt(node.put("kind", "approve"), "modifiedArguments", a.modifiedArguments());
            case InteractionResponse.Reject r -> Json.putOpt(node.put("kind", "reject"), "reason", r.reason());
            case InteractionResponse.Answer a -> node.put("kind", "answer").set("answers", Json.mapArray(a.answers(), ContentJson::encode));
        }
        return node;
    }

    public static InteractionResponse decodeResponse(JsonNode node) {
        Json.onlyFields(node, "kind", "modifiedArguments", "reason", "answers");
        return switch (Json.text(node, "kind")) {
            case "approve" -> new InteractionResponse.Approve(node.get("modifiedArguments"));
            case "reject" -> new InteractionResponse.Reject(Json.optText(node, "reason"));
            case "answer" -> new InteractionResponse.Answer(Json.mapList(Json.array(node, "answers"), ContentJson::decodeAnswer));
            default -> throw Json.invalid("unknown response kind: " + Json.text(node, "kind"));
        };
    }

    public static ObjectNode encode(QuestionAnswer answer) {
        ObjectNode node = Json.obj().put("questionId", answer.questionId());
        switch (answer) {
            case QuestionAnswer.TextAnswer t -> node.put("kind", "text").set("content", encodeContent(t.content()));
            case QuestionAnswer.ChoiceAnswer c -> {
                node.put("kind", "choice").set("optionIds", Json.strArray(c.optionIds()));
                Json.putOpt(node, "otherText", c.otherText());
            }
        }
        return node;
    }

    public static QuestionAnswer decodeAnswer(JsonNode node) {
        Json.onlyFields(node, "questionId", "kind", "content", "optionIds", "otherText");
        return switch (Json.text(node, "kind")) {
            case "text" -> new QuestionAnswer.TextAnswer(Json.text(node, "questionId"), decodeContent(node.get("content")));
            case "choice" -> new QuestionAnswer.ChoiceAnswer(Json.text(node, "questionId"),
                Json.mapList(Json.optArray(node, "optionIds"), JsonNode::asText), Json.optText(node, "otherText"));
            default -> throw Json.invalid("unknown answer kind: " + Json.text(node, "kind"));
        };
    }
}
