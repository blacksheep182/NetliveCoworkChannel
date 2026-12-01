package com.netlivecowork.channel.l3;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.contract.*;
import com.netlivecowork.channel.infra.Db;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HostCutoverMutualExclusionTest {

    @Test
    void cutoverRequiresDrainPreservesUnknownEnforcesMutualExclusionAndRollsBack(@TempDir Path tempDir) {
        try (Db db = TestFixtures.db(tempDir)) {
            L3Schema.apply(db);
            Clock clock = Clock.systemUTC();
            BackendRegistry registry = new BackendRegistry(db, clock);
            registry.upsertService(new BackendService("svc-1", TestFixtures.TENANT, TestFixtures.WORKSPACE,
                "Local", "http://127.0.0.1:8765", AccessType.LOCAL, "cred-1", true));
            DispatchStore dispatches = new DispatchStore(db, clock);
            EventIngestService ingest = new EventIngestService(db, TestFixtures.settings(), registry, dispatches, null);
            L3LiteClient lite = new L3LiteClient(db, null, TestFixtures.identities(), ingest);
            HostCutoverService cutover = new HostCutoverService(db, lite);

            String now = Instant.now().toString();
            // Seed one in-flight QUEUED dispatch and one SENT_UNKNOWN dispatch
            db.update("""
                INSERT INTO dispatches(operation_ref, packet_id, command_type, target_ref, service_ref, session_id,
                  resource_epoch, request_key, payload_digest, phase, attempts, created_at, updated_at)
                VALUES('op-queued', 'pkt-1', 'INPUT_SUBMIT', 'tgt-1', 'svc-1', 'ses-1', 1, 'req-q-1', 'dig-1', 'QUEUED', 0, ?, ?)
                """, now, now);
            db.update("""
                INSERT INTO dispatches(operation_ref, packet_id, command_type, target_ref, service_ref, session_id,
                  resource_epoch, request_key, payload_digest, phase, attempts, created_at, updated_at)
                VALUES('op-unknown', 'pkt-2', 'INPUT_SUBMIT', 'tgt-1', 'svc-1', 'ses-1', 1, 'req-unk-1', 'dig-2', 'SENT_UNKNOWN', 1, ?, ?)
                """, now, now);

            // 1. Cutover blocked while in-flight QUEUED dispatch exists
            var before = cutover.drainStatus("svc-1");
            assertFalse(before.readyForCutover());
            assertEquals(1L, before.inFlightCount());
            assertEquals(List.of("req-unk-1"), before.unknownRequestKeys());
            var blocked = assertThrows(ChannelContractException.class, () -> cutover.cutoverToLite("svc-1"));
            assertEquals(ChannelErrorCode.REQUEST_CONFLICT, blocked.code());

            // 2. Drain QUEUED dispatch -> cutover succeeds while preserving SENT_UNKNOWN request_key & target_ref
            db.update("UPDATE dispatches SET phase='AGENT_ACCEPTED' WHERE operation_ref='op-queued'");
            var after = cutover.cutoverToLite("svc-1");
            assertEquals(L3LiteClient.MODE_LITE_V2, after.currentMode());
            assertEquals(List.of("req-unk-1"), after.unknownRequestKeys());
            Dispatch preserved = dispatches.load("op-unknown");
            assertNotNull(preserved);
            assertEquals("req-unk-1", preserved.requestKey());
            assertEquals("tgt-1", preserved.targetRef());

            // 3. Mutual exclusion: L3_V1 path is rejected while L3_LITE_V2 is active
            cutover.assertExecutionPath("svc-1", L3LiteClient.MODE_LITE_V2);
            assertThrows(ChannelContractException.class,
                () -> cutover.assertExecutionPath("svc-1", L3LiteClient.MODE_V1));

            // 4. Rollback restores L3_V1 and preserves SENT_UNKNOWN dispatch
            var rolledBack = cutover.rollbackToV1("svc-1");
            assertEquals(L3LiteClient.MODE_V1, rolledBack.currentMode());
            cutover.assertExecutionPath("svc-1", L3LiteClient.MODE_V1);
            assertThrows(ChannelContractException.class,
                () -> cutover.assertExecutionPath("svc-1", L3LiteClient.MODE_LITE_V2));
            assertEquals("req-unk-1", dispatches.load("op-unknown").requestKey());
        }
    }
}
