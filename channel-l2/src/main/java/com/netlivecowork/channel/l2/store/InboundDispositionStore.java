package com.netlivecowork.channel.l2.store;

import com.netlivecowork.channel.contract.DispositionResult;
import com.netlivecowork.channel.contract.InboundDisposition;
import com.netlivecowork.channel.contract.port.InboundDispositionPort;
import com.netlivecowork.channel.infra.Db;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * 入站确定性拒绝的权威处置表（S69～S72）：按 entry + 账号代次 + 源事件 ID 稳定保存，
 * 不随连接代次或 Adapter 版本重置；保留窗口覆盖平台重投与未确认批次。
 */
public final class InboundDispositionStore implements InboundDispositionPort {

    /** 保留窗口：覆盖平台最大重投与未确认批次的部署选择；超出边界按缺口核对（S72）。 */
    static final Duration RETENTION = Duration.ofDays(30);

    private final Db db;
    private final Clock clock;
    private final String entryRef;
    private final long accountBindingEpoch;

    public InboundDispositionStore(Db db, Clock clock, String entryRef, long accountBindingEpoch) {
        this.db = db;
        this.clock = clock;
        this.entryRef = entryRef;
        this.accountBindingEpoch = accountBindingEpoch;
    }

    private record Row(String contentDigest, String code, Instant recordedAt, Instant retainUntil, String state) {
    }

    @Override
    public CompletionStage<InboundDisposition> find(String sourceEventId) {
        return CompletableFuture.supplyAsync(() -> {
            Row row = row(sourceEventId);
            if (row == null) {
                return null;
            }
            Instant now = clock.instant();
            return new InboundDisposition(entryRef, accountBindingEpoch, sourceEventId, row.contentDigest(),
                row.code(), row.recordedAt(), row.retainUntil(), now.isAfter(row.retainUntil()),
                "GAP".equals(row.state()));
        });
    }

    @Override
    public CompletionStage<DispositionResult> recordRejected(String sourceEventId, String contentDigest,
                                                              String code) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return record(sourceEventId, contentDigest, code);
            } catch (RuntimeException e) {
                // 落盘失败必须显式返回 FAILED，调用方据此不确认平台游标（S69）。
                return DispositionResult.FAILED;
            }
        });
    }

    private DispositionResult record(String sourceEventId, String contentDigest, String code) {
        return db.tx(connection -> {
            Row existing = row(sourceEventId);
            if (existing != null) {
                if (existing.contentDigest() != null && existing.contentDigest().equals(contentDigest)) {
                    return DispositionResult.DUPLICATE;
                }
                return DispositionResult.CONFLICT;
            }
            Instant now = clock.instant();
            String payload = com.netlivecowork.channel.contract.json.Json.write(
                com.netlivecowork.channel.contract.json.Json.obj()
                    .put("code", code).put("state", "REJECTED").put("recordedAt", now.toString()));
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('DISPOSITION', ?, ?, ?, 0, ?, ?, ?)
                """, entryRef, Long.toString(accountBindingEpoch), sourceEventId, contentDigest, payload,
                now.plus(RETENTION).toString());
            return DispositionResult.RECORDED;
        });
    }

    @Override
    public CompletionStage<Void> markGap(String sourceEventId, String reason) {
        return CompletableFuture.runAsync(() -> {
            Instant now = clock.instant();
            String code = reason == null || reason.isBlank() ? "GAP" : "GAP:" + reason;
            String payload = com.netlivecowork.channel.contract.json.Json.write(
                com.netlivecowork.channel.contract.json.Json.obj()
                    .put("code", code).put("state", "GAP").put("recordedAt", now.toString()));
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('DISPOSITION', ?, ?, ?, 0, NULL, ?, ?)
                ON CONFLICT(kind, k1, k2, k3) DO UPDATE SET payload=excluded.payload, expires_at=excluded.expires_at
                """, entryRef, Long.toString(accountBindingEpoch), sourceEventId, payload,
                now.plus(RETENTION).toString());
        });
    }

    private Row row(String sourceEventId) {
        return db.queryOne("""
            SELECT meta, payload, expires_at FROM l2_kv_store
            WHERE kind='DISPOSITION' AND k1=? AND k2=? AND k3=?
            """, rs -> {
            var n = com.netlivecowork.channel.contract.json.Json.read(Db.str(rs, "payload"));
            return new Row(Db.str(rs, "meta"), n.path("code").asText(),
                Instant.parse(n.path("recordedAt").asText()), Instant.parse(Db.str(rs, "expires_at")),
                n.path("state").asText());
        }, entryRef, Long.toString(accountBindingEpoch), sourceEventId);
    }

    /** 管理展示投影：最近 N 条，不作为保留或去重依据（S70）。 */
    public static List<InboundDisposition> recent(Db db, String entryRef, long epoch, int limit) {
        return db.query("""
            SELECT k3, meta, payload, expires_at FROM l2_kv_store
            WHERE kind='DISPOSITION' AND k1=? AND k2=?
            ORDER BY expires_at DESC LIMIT ?
            """, rs -> {
            var n = com.netlivecowork.channel.contract.json.Json.read(Db.str(rs, "payload"));
            return new InboundDisposition(entryRef, epoch, Db.str(rs, "k3"),
                Db.str(rs, "meta"), n.path("code").asText(), Instant.parse(n.path("recordedAt").asText()),
                Instant.parse(Db.str(rs, "expires_at")), false, "GAP".equals(n.path("state").asText()));
        }, entryRef, Long.toString(epoch), Math.clamp(limit, 1, 200));
    }
}
