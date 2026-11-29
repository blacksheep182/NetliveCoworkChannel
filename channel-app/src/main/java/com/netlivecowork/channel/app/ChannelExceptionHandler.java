package com.netlivecowork.channel.app;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelError;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.json.Json;
import java.util.concurrent.CompletionException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 统一 HTTP 错误映射，确保所有控制器对同一契约错误码返回一致的状态码与脱敏错误体。
 */
@RestControllerAdvice
final class ChannelExceptionHandler {

    @ExceptionHandler({ChannelContractException.class, CompletionException.class, IllegalArgumentException.class})
    ResponseEntity<ObjectNode> handleContract(RuntimeException error) {
        Throwable actual = error;
        while (actual instanceof CompletionException && actual.getCause() != null) {
            actual = actual.getCause();
        }
        if (actual instanceof ChannelContractException c) {
            return ResponseEntity.status(statusFor(c.code())).body(Json.obj().set("error", errorJson(c.toError())));
        }
        if (actual instanceof IllegalArgumentException iae) {
            return ResponseEntity.badRequest().body(Json.obj().set("error", Json.obj()
                .put("code", ChannelErrorCode.INVALID_ARGUMENT.name())
                .put("message", iae.getMessage() == null ? "invalid argument" : iae.getMessage())
                .put("retryable", false)));
        }
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Json.obj().set("error", Json.obj()
            .put("code", ChannelErrorCode.INTERNAL_ERROR.name())
            .put("message", "internal server error")
            .put("retryable", false)));
    }

    static HttpStatus statusFor(ChannelErrorCode code) {
        return switch (code) {
            case AUTH_REQUIRED, IDENTITY_UNBOUND -> HttpStatus.UNAUTHORIZED;
            case PERMISSION_DENIED -> HttpStatus.FORBIDDEN;
            case INVALID_ARGUMENT, UNSUPPORTED_VERSION, UNSUPPORTED_CONTENT -> HttpStatus.BAD_REQUEST;
            case REQUEST_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case REQUEST_CONFLICT, BINDING_CONFLICT, GRANT_REVISION_CONFLICT,
                 INTERACTION_STALE, DESTINATION_STALE, ACCOUNT_MISMATCH -> HttpStatus.CONFLICT;
            case RATE_LIMITED -> HttpStatus.TOO_MANY_REQUESTS;
            case UNSUPPORTED_CAPABILITY -> HttpStatus.NOT_IMPLEMENTED;
            case UNAVAILABLE, OUTCOME_UNKNOWN -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
    }

    private static ObjectNode errorJson(ChannelError error) {
        ObjectNode node = Json.obj().put("code", error.code()).put("message", error.message())
            .put("retryable", error.retryable());
        if (error.field() != null) {
            node.put("field", error.field());
        }
        return node;
    }
}
