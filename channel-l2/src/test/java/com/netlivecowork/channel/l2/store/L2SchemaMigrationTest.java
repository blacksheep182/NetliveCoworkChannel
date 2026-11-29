package com.netlivecowork.channel.l2.store;

import static org.junit.jupiter.api.Assertions.*;

import com.netlivecowork.channel.infra.Db;
import java.util.List;
import org.junit.jupiter.api.Test;

class L2SchemaMigrationTest {

    @Test
    void freshDatabaseAppliesSchemaSetsVersionAndUsesHotIndexes() {
        try (Db db = Db.memory()) {
            assertEquals(0, db.userVersion());
            L2Schema.apply(db);
            assertEquals(3, db.userVersion());
            // Idempotent second apply
            L2Schema.apply(db);
            assertEquals(3, db.userVersion());

            List<String> plan = db.query(
                "EXPLAIN QUERY PLAN SELECT delivery_id FROM l2_outbox WHERE status='PENDING' AND next_attempt_at <= '2026-01-01T00:00:00Z'",
                rs -> rs.getString("detail"));
            assertTrue(plan.stream().anyMatch(line -> line.contains("idx_l2_outbox_poll")),
                "Expected idx_l2_outbox_poll in query plan: " + plan);
        }
    }
}
