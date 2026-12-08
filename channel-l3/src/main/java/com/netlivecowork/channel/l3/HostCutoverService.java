package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.infra.Db;
import java.time.Instant;
import java.util.List;

/**
 * Per-Host (service_ref) cutover & drain coordinator ensuring:
 * 1. Completable legacy in-flight requests are drained before switching to L3_LITE_V2.
 * 2. SENT_UNKNOWN requests keep their original request_key and target_ref intact for reconciliation.
 * 3. Strictly one execution path (L3_V1 OR L3_LITE_V2) is active per Host at any instant.
 * 4. Instant rollback to L3_V1 restores the previous working path without data loss.
 */
public final class HostCutoverService {

    public record DrainSummary(
        String serviceRef,
        String currentMode,
        long inFlightCount,
        long unknownCount,
        List<String> unknownRequestKeys
    ) {
        public boolean readyForCutover() {
            return inFlightCount == 0;
        }
    }

    private final Db db;
    private final L3LiteClient lite;

    public HostCutoverService(Db db, L3LiteClient lite) {
        this.db = db;
        this.lite = lite;
    }

    public DrainSummary drainStatus(String serviceRef) {
        String mode = lite.protocolMode(serviceRef);
        String now = java.time.Instant.now().toString();
        Long inFlight = db.queryOne("""
            SELECT COUNT(*) FROM dispatches
            WHERE service_ref=? AND (phase IN ('REGISTERED', 'QUEUED', 'DISPATCHING')
              OR (phase='SENT_UNKNOWN' AND lease_until IS NOT NULL AND lease_until > ?))
            """, rs -> rs.getLong(1), serviceRef, now);
        List<String> unknownKeys = db.query("""
            SELECT request_key FROM dispatches
            WHERE service_ref=? AND phase='SENT_UNKNOWN'
            ORDER BY created_at
            """, rs -> rs.getString(1), serviceRef);
        return new DrainSummary(serviceRef, mode, (inFlight == null ? 0L : inFlight) + lite.activeCreations(serviceRef), unknownKeys.size(), List.copyOf(unknownKeys));
    }

    /** Atomically switch a single Host to L3_LITE_V2 after verifying in-flight legacy requests are drained. */
    public DrainSummary cutoverToLite(String serviceRef) {
        return db.tx(c -> {
            DrainSummary status = drainStatus(serviceRef);
            if (!status.readyForCutover()) {
                throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,
                    "Drain in-flight legacy requests before switching Host " + serviceRef + " to L3_LITE_V2");
            }
            lite.setProtocolMode(serviceRef, L3LiteClient.MODE_LITE_V2);
            return drainStatus(serviceRef);
        });
    }

    /** Atomically roll back a single Host to L3_V1 while preserving all SENT_UNKNOWN dispatches and cursors. */
    public DrainSummary rollbackToV1(String serviceRef) {
        return db.tx(c -> {
            lite.setProtocolMode(serviceRef, L3LiteClient.MODE_V1_ROLLED_BACK);
            return drainStatus(serviceRef);
        });
    }

    /** Enforce mutual exclusion: reject execution if the caller's path is not the active mode for this Host. */
    public void assertExecutionPath(String serviceRef, String expectedMode) {
        String actual = lite.protocolMode(serviceRef);
        if (!actual.equals(expectedMode)) {
            throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,
                "Host " + serviceRef + " is active on " + actual + ", rejecting " + expectedMode + " execution");
        }
    }

    /** Record audit timestamp when a Host completes allowlist & target migration. */
    public void touchService(String serviceRef) {
        db.update("UPDATE backend_services SET updated_at=? WHERE service_ref=?",
            Instant.now().toString(), serviceRef);
    }
}
