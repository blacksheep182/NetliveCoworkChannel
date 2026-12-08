package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.contract.AgentEvent;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelError;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.EventSource;
import com.netlivecowork.channel.contract.IntakeAck;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.json.PacketJson;
import com.netlivecowork.channel.contract.port.ApplicationIntakePort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.infra.Ids;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 后端事件接入（l3-backend.md §4.1～4.2）：单进程模式下校验通过后在单事务内直接交由 L2 接管并确认（INV-29～31）。
 */
public final class EventIngestService {

    private final BackendRegistry registry;
    private final Db db;
    private final L3Settings settings;
    private final DispatchStore dispatches;
    private final ApplicationIntakePort intake;
    private final SessionCursorStore cursors;
    private final Map<String, Sink> sinks = new ConcurrentHashMap<>();

    EventIngestService(Db db, L3Settings settings, BackendRegistry registry,
                       DispatchStore dispatches, ApplicationIntakePort intake) {
        this.db = db;
        this.settings = settings;
        this.registry = registry;
        this.dispatches = dispatches;
        this.intake = intake;
        this.cursors = new SessionCursorStore(db);
    }

    SessionCursorStore cursors() {
        return cursors;
    }

    /**
     * 登记事件接收端。{@code serviceRef} 把接收端绑定到确定的后端服务：回调里的 sessionId 只有在该服务
     * 已登记资源内才被接受；token 只保存摘要，不保存明文（INV-52）。
     */
    public void registerSink(String sinkRef, String serviceRef, String token) {
        registerSink(sinkRef, serviceRef, token, 1L);
    }

    /**
     * 登记事件接收端及其传输版本。历史版本通过原派发绑定复验；当前凭据始终来自本登记。
     * sink 固定后端身份且版本不回退，受信路径更新不改变原请求接收端（INV-64）。
     */
    public void registerSink(String sinkRef, String serviceRef, String token, long revision) {
        if (sinkRef == null || sinkRef.isBlank() || serviceRef == null || serviceRef.isBlank()
            || token == null || token.isBlank()) {
            throw new IllegalArgumentException("event sink registration requires sinkRef, serviceRef and token");
        }
        if (revision < 1) {
            throw new IllegalArgumentException("event sink revision must be >= 1");
        }
        db.tx(connection -> {
            String priorService = db.queryOne("SELECT service_ref FROM event_sink_registrations WHERE sink_ref=?",
                rs -> rs.getString(1),sinkRef);
            if (priorService != null && !priorService.equals(serviceRef))
                throw new IllegalArgumentException("event sink backend identity cannot change");
            Long priorRevision = db.queryOne("SELECT revision FROM event_sink_registrations WHERE sink_ref=?",
                rs -> rs.getLong(1),sinkRef);
            if (priorRevision != null && revision < priorRevision)
                throw new IllegalArgumentException("event sink revision cannot move backwards");
            db.update("INSERT INTO event_sink_registrations VALUES(?,?,?) ON CONFLICT(sink_ref) DO UPDATE SET revision=excluded.revision",
                sinkRef,serviceRef,revision);
            return null;
        });
        sinks.put(sinkRef, new Sink(serviceRef, Digests.sha256(token), revision));
    }

    /**
     * 兼容入口（无显式传输头断言）：仍验证 sink/凭证与资源归属，但不核对代次。
     * HTTP 回调必须走带 epoch/revision 的重载，不能让客户端省略来源绑定。
     */
    IngestResult ingestFromService(String serviceRef,String sinkRef,String token,long epoch,long revision,String body) {
        Sink sink=sinks.get(sinkRef);
        if(sink==null || !sink.serviceRef().equals(serviceRef))
            return IngestResult.rejected(ChannelErrorCode.PERMISSION_DENIED.error("Device event belongs to another service"));
        return ingest(sinkRef,token,epoch,revision,body);
    }

    public IngestResult ingest(String sinkRef, String presentedToken, String bodyJson) {
        return ingest(sinkRef, presentedToken, 0L, 0L, bodyJson);
    }

    public boolean serves(String sinkRef, String serviceRef) {
        Sink sink = sinks.get(sinkRef);
        return sink != null && sink.serviceRef().equals(serviceRef);
    }

    public IngestResult authenticateSink(String sinkRef, String presentedToken) {
        Sink sink = sinkRef == null ? null : sinks.get(sinkRef);
        if (sink == null) {
            return IngestResult.rejected(ChannelErrorCode.AUTH_REQUIRED.error("event sink is not registered"));
        }
        if (!matches(sink.tokenDigest(), presentedToken)) {
            return IngestResult.rejected(ChannelErrorCode.AUTH_REQUIRED.error("event sink credential mismatch"));
        }
        return null;
    }

    /**
     * 回调入口：验证 sink/凭证与传输记录版本 → 验证事件 → 核对资源代次与原请求关联 →
     * 持久接管 → 确认（backend-http-v1 §7.1）。{@code epoch} / {@code revision} 为 0 表示调用方
     * 未断言，只有进程内既有调用可以使用；HTTP 入口始终传入实际头值。
     */
    public IngestResult ingest(String sinkRef, String presentedToken, long epoch, long revision,
                               String bodyJson) {
        Sink sink = sinkRef == null ? null : sinks.get(sinkRef);
        if (sink == null) {
            return IngestResult.rejected(ChannelErrorCode.AUTH_REQUIRED.error("event sink is not registered"));
        }
        if (!matches(sink.tokenDigest(), presentedToken)) {
            return IngestResult.rejected(ChannelErrorCode.AUTH_REQUIRED.error("event sink credential mismatch"));
        }
        if (revision > sink.revision()) {
            return IngestResult.rejected(ChannelErrorCode.REQUEST_CONFLICT.error(
                "event sink revision does not match the registered transport record"));
        }
        AgentEvent event;
        VerifiedBackendEvent.Observation observation = null;
        String eventJson = bodyJson;
        try {
            var envelope = Json.read(bodyJson);
            if (envelope.has("observation")) {
                Json.onlyFields(envelope, "event", "observation");
                var basis = Json.obj(envelope, "observation");
                Json.onlyFields(basis, "ref", "revision");
                var rawEvent = Json.obj(envelope, "event");
                observation = new VerifiedBackendEvent.Observation(sink.serviceRef(), sinkRef,
                    Json.text(basis, "ref"), Json.reqLong(basis, "revision"), ProtocolJson.digest(rawEvent));
                if (epoch < 1 || revision != sink.revision()) {
                    throw Json.invalid("Observation requires the current registered transport");
                }
                eventJson = Json.write(rawEvent);
                event = BackendEventCodec.decodeSnapshot(eventJson);
                if (event.eventType() != com.netlivecowork.channel.contract.EventType.TASK_COMPLETED) {
                    throw Json.invalid("Unsupported subscription event");
                }
            } else {
                event = epoch > 0 || revision > 0 ? BackendEventCodec.decode(bodyJson) : PacketJson.decAgentEvent(bodyJson);
            }
        } catch (ChannelContractException e) {
            // 未知版本/类型/字段一律拒绝，不生成伪完整事件（INV-33）。
            return IngestResult.rejected(ChannelError.of(ChannelErrorCode.INVALID_ARGUMENT, e.getMessage()));
        }
        TargetRegistration target = registry.targetBySession(sink.serviceRef(), event.resource().sessionId());
        if (target == null) {
            // 填了合法 sessionId 也不跳过资源归属（INV-29）。
            return IngestResult.rejected(ChannelErrorCode.PERMISSION_DENIED.error(
                "event session is not registered for this event sink"));
        }
        if (epoch > 0 && epoch != target.resourceEpoch()) {
            // 代次不符：事件属于已退役的资源化身，不能按最新代次接收（INV-29、51）。
            return IngestResult.rejected(ChannelErrorCode.REQUEST_CONFLICT.error(
                "event resource epoch is not the registered current epoch"));
        }
        if (!target.enabled()) {
            return IngestResult.rejected(ChannelErrorCode.PERMISSION_DENIED.error(
                "event target is disabled"));
        }
        String requestKey = event.correlation() == null ? null : event.correlation().requestKey();
        String operationRef = dispatches.operationRefForRequest(sink.serviceRef(), target.sessionId(), requestKey);
        if (operationRef == null) operationRef = db.queryOne("SELECT operation_ref FROM backend_session_creations WHERE request_key=? AND service_ref=? AND target_ref=? AND resource_epoch=? AND sink_ref=?",
            r -> r.getString(1), requestKey, sink.serviceRef(), target.targetRef(), target.resourceEpoch(), sinkRef);
        if (revision > 0 && revision < sink.revision()) {
            // A trusted path repair keeps the original receiver and request binding.
            // Past versions are admitted only for that exact durable dispatch, never
            // merely because the caller knows a service token or a session ID.
            Dispatch original = dispatches.load(operationRef);
            Long originalRevision = db.queryOne("SELECT sink_revision FROM dispatches WHERE operation_ref=? AND sink_ref=?",
                rs -> rs.getLong(1), operationRef, sinkRef);
            Long creationRevision = db.queryOne("SELECT sink_revision FROM backend_session_creations WHERE operation_ref=? AND sink_ref=? AND target_ref=? AND resource_epoch=?",
                r -> r.getLong(1), operationRef, sinkRef, target.targetRef(), epoch);
            if (creationRevision==null && (original == null || original.resourceEpoch() != epoch
                || originalRevision == null || originalRevision != revision
                || (original.phase() != Dispatch.Phase.SENT_UNKNOWN && original.phase() != Dispatch.Phase.AGENT_ACCEPTED)) || creationRevision!=null && creationRevision!=revision) {
                return IngestResult.rejected(ChannelErrorCode.REQUEST_CONFLICT.error(
                    "past sink revision has no matching original transport binding"));
            }
        }
        String resourceRef = target.resourceRef();
        String backendEventRef = "backend-event-" + Digests.sha256(resourceRef + "\u0000" + event.eventId()).substring(0, 32);
        VerifiedBackendEvent verified = new VerifiedBackendEvent(backendEventRef,
            new EventSource(resourceRef, event.eventId()), operationRef, target.targetRef(), null,
            event.eventType(), event.occurredAt(), event.order(), event.payload(), observation);
        if (intake == null) {
            return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake is not configured"));
        }
        try {
            IntakeAck ack = intake.receiveEvent(verified).toCompletableFuture()
                .get(Math.max(1_000L, settings.httpTimeoutMs()), TimeUnit.MILLISECONDS);
            if (ack != null && ack.accepted()) {
                return IngestResult.accepted(event.eventId());
            }
            return IngestResult.rejected(ack != null && ack.error() != null
                ? ack.error()
                : ChannelErrorCode.UNAVAILABLE.error("application intake did not accept event"));
        } catch (ChannelContractException e) {
            return IngestResult.rejected(e.toError());
        } catch (TimeoutException e) {
            return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake acknowledgement timed out"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("event intake was interrupted"));
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof ChannelContractException contract) {
                return IngestResult.rejected(contract.toError());
            }
            return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake failed"));
        } catch (RuntimeException e) {
            return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake failed"));
        }
    }

    /**
     * L3-lite 有界分页事件入库：在单事务内按原请求因果与显式订阅裁决投递范围，
     * 接管事件并原子单调推进 (service_ref, session_id, resource_epoch) 游标。
     */
    public IngestResult ingestPaginatedEvent(TargetRegistration target, AgentEvent event,
                                             String eventCursor, boolean hasActiveSubscription) {
        if (!target.enabled() || !target.sessionId().equals(event.resource().sessionId())) {
            return IngestResult.rejected(ChannelErrorCode.PERMISSION_DENIED.error("event target is disabled or mismatched"));
        }
        String requestKey = event.correlation() == null ? null : event.correlation().requestKey();
        String operationRef = requestKey == null ? null
            : dispatches.operationRefForRequest(target.serviceRef(), target.sessionId(), requestKey);
        if (operationRef == null && requestKey != null) {
            record CreationBinding(String targetRef, String operationRef) {}
            var creation = db.queryOne("""
                SELECT target_ref, operation_ref FROM backend_session_creations
                WHERE request_key=? AND service_ref=? AND resource_epoch=?
                  AND (target_ref=? OR (target_ref IS NULL AND operation_ref IS NULL
                       AND (protocol_mode=? OR protocol_mode IS NULL)))
                """, r -> new CreationBinding(r.getString(1), r.getString(2)), requestKey, target.serviceRef(),
                target.resourceEpoch(), target.targetRef(), L3LiteClient.MODE_LITE_V2);
            if (creation != null) {
                // The catalog can discover the session before creation recovery binds its target and operation.
                if (creation.targetRef() == null)
                    return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("Session creation is pending recovery"));
                operationRef = creation.operationRef();
            }
        }
        // Strictly scope delivery to causal request correlation OR active explicit subscription.
        if (operationRef == null && !hasActiveSubscription) {
            db.tx(c -> {
                cursors.advanceInTx(target.serviceRef(), target.sessionId(), target.resourceEpoch(), eventCursor);
                return null;
            });
            return IngestResult.accepted(event.eventId());
        }
        if (intake == null) {
            return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake is not configured"));
        }
        String resourceRef = target.resourceRef();
        String backendEventRef = "backend-event-" + Digests.sha256(resourceRef + "\u0000" + event.eventId()).substring(0, 32);
        VerifiedBackendEvent verified = new VerifiedBackendEvent(backendEventRef,
            new EventSource(resourceRef, event.eventId()), operationRef, target.targetRef(), null,
            event.eventType(), event.occurredAt(), event.order(), event.payload());
        return db.tx(c -> {
            try {
                IntakeAck ack = intake.receiveEvent(verified).toCompletableFuture()
                    .get(Math.max(1_000L, settings.httpTimeoutMs()), TimeUnit.MILLISECONDS);
                if (ack != null && ack.accepted()) {
                    cursors.advanceInTx(target.serviceRef(), target.sessionId(), target.resourceEpoch(), eventCursor);
                    return IngestResult.accepted(event.eventId());
                }
                return IngestResult.rejected(ack != null && ack.error() != null
                    ? ack.error()
                    : ChannelErrorCode.UNAVAILABLE.error("application intake did not accept event"));
            } catch (ChannelContractException e) {
                return IngestResult.rejected(e.toError());
            } catch (TimeoutException e) {
                return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake acknowledgement timed out"));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("event intake was interrupted"));
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof ChannelContractException contract) {
                    return IngestResult.rejected(contract.toError());
                }
                return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake failed"));
            } catch (RuntimeException e) {
                return IngestResult.rejected(ChannelErrorCode.UNAVAILABLE.error("application intake failed"));
            }
        });
    }

    VerifiedBackendEvent acceptSnapshot(TargetRegistration target, com.netlivecowork.channel.contract.AgentEvent event, String raw) {
        if (!target.enabled() || !target.sessionId().equals(event.resource().sessionId())) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "Interaction snapshot resource mismatch");
        }
        String request = event.correlation() == null ? null : event.correlation().requestKey();
        String operation = dispatches.operationRefForRequest(target.serviceRef(), target.sessionId(), request);
        String backendEventRef = "backend-event-" + Digests.sha256(target.resourceRef() + "\u0000" + event.eventId()).substring(0, 32);
        return new VerifiedBackendEvent(backendEventRef, new EventSource(target.resourceRef(), event.eventId()),
            operation, target.targetRef(), null, event.eventType(), event.occurredAt(), event.order(), event.payload());
    }

    /** 常量时间比较摘要，不比较明文凭证。 */
    private static boolean matches(String expectedDigest, String presentedToken) {
        byte[] expected = expectedDigest.getBytes(StandardCharsets.US_ASCII);
        byte[] actual = Digests.sha256(presentedToken == null ? "" : presentedToken)
            .getBytes(StandardCharsets.US_ASCII);
        return MessageDigest.isEqual(expected, actual);
    }

    private record Sink(String serviceRef, String tokenDigest, long revision) {
    }
}
