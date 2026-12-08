package com.netlivecowork.channel.l2.store;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.infra.Db;
import java.util.List;
import org.junit.jupiter.api.Test;

class L2SchemaMigrationTest {

    @Test
    void removedLegacyAdapterStateStaysDeletedAfterRestart(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) {
        for (boolean previouslyMigrated : List.of(false, true)) {
            var file = dir.resolve(previouslyMigrated ? "previous.db" : "fresh.db");
            try (Db db = Db.file(file)) {
                db.ddl("""
                    CREATE TABLE l2_adapter_state(entry_ref TEXT, generation INTEGER, adapter_version TEXT, key TEXT,
                        value TEXT, revision INTEGER, updated_at TEXT, PRIMARY KEY(entry_ref,generation,adapter_version,key))
                    """);
                db.update("INSERT INTO l2_adapter_state VALUES('entry',1,'v1','sync','{}',7,'2026-01-01T00:00:00Z')");
                L2Schema.apply(db);
                var entries = new EntryRepository(db, java.time.Clock.systemUTC());
                assertEquals(7L, entries.state("entry", 1, "v1", "sync").revision());
                entries.removeState("entry", 1, "v1", "sync", 7);
                if (previouslyMigrated) {
                    // The preceding release completed migration without a dedicated adapter-state marker.
                    db.update("DELETE FROM l2_kv_store WHERE kind='MIGRATION' AND k1='legacy_adapter_state_v1'");
                }
            }
            try (Db db = Db.file(file)) {
                L2Schema.apply(db);
                var entries = new EntryRepository(db, java.time.Clock.systemUTC());
                assertNull(entries.state("entry", 1, "v1", "sync"));
                assertEquals(1L, entries.putState("entry", 1, "v1", "sync", null,
                    com.netlivecowork.channel.contract.json.Json.obj()));
            }
        }
    }

    @Test
    void freshDatabaseAppliesSchemaSetsVersionAndUsesHotIndexes() {
        try (Db db = Db.memory()) {
            assertEquals(0, db.userVersion());
            L2Schema.apply(db);
            assertEquals(3, db.userVersion());
            L2Schema.apply(db);
            assertEquals(3, db.userVersion());

            List<String> plan = db.query(
                "EXPLAIN QUERY PLAN SELECT delivery_id FROM l2_outbox WHERE status='PENDING' AND next_attempt_at <= '2026-01-01T00:00:00Z'",
                rs -> rs.getString("detail"));
            assertTrue(plan.stream().anyMatch(line -> line.contains("idx_l2_outbox_poll")),
                "Expected idx_l2_outbox_poll in query plan: " + plan);
        }
    }

    @Test
    void legacyDatabaseMigratesAccessPolicySecretsBindingsAndDeliveryModes() {
        try (Db db = Db.memory()) {
            db.ddl(
                "CREATE TABLE l2_personal_session_access(tenant_ref TEXT,workspace_ref TEXT,principal_ref TEXT,revision INTEGER,target_refs TEXT,PRIMARY KEY(tenant_ref,workspace_ref,principal_ref))",
                "CREATE TABLE l2_secrets(secret_ref TEXT PRIMARY KEY,entry_ref TEXT,purpose TEXT,cipher TEXT,revision INTEGER,key_id TEXT,updated_at TEXT)",
                "CREATE TABLE l2_scope_bindings(tenant_ref TEXT,workspace_ref TEXT,scope_ref TEXT,target_ref TEXT,revision INTEGER,updated_by TEXT,updated_at TEXT,PRIMARY KEY(tenant_ref,workspace_ref,scope_ref))",
                "CREATE TABLE l2_delivery_modes(delivery_id TEXT PRIMARY KEY,handover TEXT)",
                "CREATE TABLE l2_outbox(delivery_id TEXT PRIMARY KEY,tenant_ref TEXT,workspace_ref TEXT,entry_ref TEXT,destination_ref TEXT,destination_revision INTEGER,packet_id TEXT,delivery_json TEXT,status TEXT,attempt_count INTEGER,next_attempt_at TEXT,lease_until TEXT,owner TEXT,receipt_ref TEXT,last_error TEXT,created_at TEXT,updated_at TEXT)"
            );
            db.update("INSERT INTO l2_personal_session_access VALUES('t1','w1','alice',2,'[\"target-1\"]')");
            db.update("INSERT INTO l2_secrets VALUES('sec-1','entry-1','token','cipher-abc',1,'k1','2026-01-01T00:00:00Z')");
            db.update("INSERT INTO l2_scope_bindings VALUES('t1','w1','scope-1','target-1',3,'alice','2026-01-01T00:00:00Z')");
            db.update("INSERT INTO l2_outbox(delivery_id,tenant_ref,workspace_ref,entry_ref,destination_ref,destination_revision,packet_id,delivery_json,status,attempt_count,created_at,updated_at) VALUES('del-1','t1','w1','e1','d1',1,'p1','{}','UNKNOWN',1,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')");
            db.update("INSERT INTO l2_delivery_modes VALUES('del-1','DURABLE_INBOX')");

            L2Schema.apply(db);

            assertEquals("[\"target-1\"]", db.queryOne(
                "SELECT payload FROM l2_kv_store WHERE kind='ACCESS' AND k1=? AND k2='alice' AND k3=''",
                rs -> rs.getString(1), "t1\u0000w1"));
            assertEquals("cipher-abc", db.queryOne(
                "SELECT payload FROM l2_kv_store WHERE kind='SECRET' AND k1='sec-1'",
                rs -> rs.getString(1)));
            assertEquals("target-1", db.queryOne(
                "SELECT meta FROM l2_kv_store WHERE kind='SCOPE_BIND' AND k1=? AND k2='scope-1'",
                rs -> rs.getString(1), "t1\u0000w1"));
            assertEquals("DURABLE_INBOX", db.queryOne(
                "SELECT handover FROM l2_outbox WHERE delivery_id='del-1'",
                rs -> rs.getString(1)));
        }
    }
}
