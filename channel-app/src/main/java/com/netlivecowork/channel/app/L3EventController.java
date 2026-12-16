package com.netlivecowork.channel.app;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.l3.IngestResult;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

/**
 * 后端事件回传入口（Agent → L3）。接收端按受信登记解析，不接受任意地址（INV-64）。
 * 只有 L3 持久接收并登记可恢复转交后才确认；确认不等待平台投递（INV-31）。
 */
@RestController
final class L3EventController {

    static final int MAX_BODY_BYTES = 1_048_576;

    private final ChannelRuntime runtime;

    L3EventController(ChannelRuntime runtime) {
        this.runtime = runtime;
    }

    @PostMapping(path = "/api/v1/l3/events", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<ObjectNode> receive(@RequestHeader(name = "X-Event-Sink-Ref", required = false) String sinkRef,
                                       @RequestHeader(name = "X-Backend-Resource-Epoch", required = false)
                                       String epoch,
                                       @RequestHeader(name = "X-Event-Sink-Revision", required = false)
                                       String revision,
                                       @RequestHeader(name = "Authorization", required = false)
                                       String authorization,
                                       HttpServletRequest request) throws IOException {
        String token = authorization != null && authorization.startsWith("Bearer ")
                ? authorization.substring(7) : null;
        if (sinkRef == null || !sinkRef.matches("[A-Za-z0-9._~-]{1,128}")
            || !positiveInteger(epoch) || !positiveInteger(revision)) {
            return ResponseEntity.badRequest().body(Json.obj().set("error", Json.obj()
                .put("code", "INVALID_REQUEST").put("message", "Callback source headers are required")
                .put("retryable", false)));
        }
        IngestResult authFailure = runtime.l3().events().authenticateSink(sinkRef, token);
        if (authFailure != null) {
            return errorResponse(authFailure);
        }
        if (request.getContentLengthLong() > MAX_BODY_BYTES) {
            return tooLarge();
        }
        String body = readBounded(request.getInputStream(), MAX_BODY_BYTES);
        if (body == null) {
            return tooLarge();
        }
        IngestResult result = runtime.l3().events().ingest(sinkRef, token,
            Long.parseLong(epoch), Long.parseLong(revision), body);
        if (result.accepted()) {
            return ResponseEntity.ok().body(Json.obj()
                .put("event_id", result.eventId() == null ? "" : result.eventId())
                .put("status", "accepted"));
        }
        return errorResponse(result);
    }

    /** Stateless same-machine wakeup hint from cloud L3-lite Host (triggers immediate cursor pull). */
    @PostMapping(path = "/api/v1/l3/hints", consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<ObjectNode> hint(@RequestHeader(name = "X-Channel-Hint-Auth", required = false) String hintAuth,
                                    HttpServletRequest request) throws IOException {
        if (request.getContentLengthLong() > 4096) {
            return tooLarge();
        }
        String raw = readBounded(request.getInputStream(), 4096);
        if (raw == null) {
            return tooLarge();
        }
        com.fasterxml.jackson.databind.JsonNode body;
        try {
            body = Json.read(raw);
        } catch (RuntimeException e) {
            return ResponseEntity.badRequest().body(Json.obj().set("error", Json.obj()
                .put("code", "INVALID_REQUEST").put("message", "Invalid hint payload").put("retryable", false)));
        }
        String serviceRef = body.path("serviceRef").asText("").trim();
        String sessionId = body.path("sessionId").asText("").trim();
        String kind = body.path("kind").asText("events").trim();
        if (serviceRef.isEmpty() || sessionId.isEmpty()
                || (!"events".equals(kind) && !"completion".equals(kind))) {
            return ResponseEntity.badRequest().body(Json.obj().set("error", Json.obj()
                .put("code", "INVALID_REQUEST").put("message", "serviceRef, sessionId, and valid kind are required")
                .put("retryable", false)));
        }
        try {
            runtime.verifyCloudHint(hintAuth, serviceRef, sessionId, kind);
        } catch (com.netlivecowork.channel.contract.ChannelContractException authError) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(Json.obj().set("error", Json.obj()
                .put("code", authError.code().name()).put("message", authError.getMessage())
                .put("retryable", false)));
        }
        if ("completion".equals(kind)) {
            var target = runtime.l3().registry().targetBySession(serviceRef, sessionId);
            if (target != null && target.enabled()) {
                runtime.l2().notifySessionCompleted(target.targetRef());
            }
        } else {
            runtime.l3().onSessionEventHint(serviceRef, sessionId);
        }
        return ResponseEntity.accepted().body(Json.obj().put("status", "accepted"));
    }

    private static ResponseEntity<ObjectNode> tooLarge() {
        return ResponseEntity.status(HttpStatus.PAYLOAD_TOO_LARGE).body(Json.obj().set("error", Json.obj()
            .put("code", "CONTENT_TOO_LARGE").put("message", "Event exceeds configured limit")
            .put("retryable", false)));
    }

    private static String readBounded(InputStream input, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int total = 0;
        int read;
        while ((read = input.read(buffer)) != -1) {
            total += read;
            if (total > maxBytes) {
                return null;
            }
            out.write(buffer, 0, read);
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    private static ResponseEntity<ObjectNode> errorResponse(IngestResult result) {
        ChannelErrorCode code = result.error().errorCode();
        HttpStatus status = switch (code) {
            case AUTH_REQUIRED, ACCOUNT_MISMATCH -> HttpStatus.UNAUTHORIZED;
            case PERMISSION_DENIED -> HttpStatus.FORBIDDEN;
            case REQUEST_CONFLICT, INTERACTION_STALE -> HttpStatus.CONFLICT;
            case INVALID_ARGUMENT, UNSUPPORTED_VERSION -> HttpStatus.BAD_REQUEST;
            case UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.BAD_REQUEST;
        };
        ObjectNode error = Json.obj().put("code", result.error().code())
            .put("message", result.error().message()).put("retryable", status.is5xxServerError());
        return ResponseEntity.status(status).body(Json.obj().set("error", error));
    }

    private static boolean positiveInteger(String value) {
        if (value == null || !value.matches("[0-9]{1,16}")) return false;
        long parsed = Long.parseLong(value);
        return parsed >= 1 && parsed <= 9_007_199_254_740_991L;
    }
}
