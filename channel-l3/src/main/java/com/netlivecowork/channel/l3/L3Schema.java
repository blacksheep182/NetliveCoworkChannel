package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.infra.Db;

/** Idempotent schema for L3 backend access and transport state. */
final class L3Schema {

    private L3Schema() {
    }

    private static final String[] DDL = {
        """
        CREATE TABLE IF NOT EXISTS backend_services(
          service_ref TEXT PRIMARY KEY,
          tenant_ref TEXT NOT NULL,
          workspace_ref TEXT NOT NULL,
          label TEXT NOT NULL,
          base_url TEXT NOT NULL,
          access_type TEXT NOT NULL,
          credential_ref TEXT,
          enabled BIGINT NOT NULL,
          updated_at TEXT NOT NULL,
          device_ref TEXT,
          revoked_before TEXT,
          protocol_mode TEXT NOT NULL DEFAULT 'L3_V1')
        """,
        """
        CREATE TABLE IF NOT EXISTS targets(
          target_ref TEXT PRIMARY KEY,
          tenant_ref TEXT NOT NULL,
          workspace_ref TEXT NOT NULL,
          owner_principal_ref TEXT,
          service_ref TEXT NOT NULL,
          session_id TEXT NOT NULL,
          resource_epoch BIGINT NOT NULL,
          label TEXT NOT NULL,
          agent_ref TEXT,
          capabilities TEXT NOT NULL,
          availability TEXT NOT NULL,
          binding_revision BIGINT NOT NULL,
          enabled BIGINT NOT NULL,
          updated_at TEXT NOT NULL,
          UNIQUE(service_ref, session_id, resource_epoch))
        """,
        """
        CREATE TABLE IF NOT EXISTS files(
          file_ref TEXT PRIMARY KEY,
          target_ref TEXT NOT NULL,
          service_ref TEXT NOT NULL,
          session_id TEXT NOT NULL,
          backend_file_id TEXT NOT NULL,
          name TEXT NOT NULL,
          media_type TEXT NOT NULL,
          size_bytes BIGINT NOT NULL,
          created_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS connector_devices(
          device_ref TEXT PRIMARY KEY,tenant_ref TEXT NOT NULL,workspace_ref TEXT NOT NULL,
          token_digest TEXT,credential_epoch BIGINT NOT NULL DEFAULT 0,
          generation BIGINT NOT NULL DEFAULT 0,revoked BIGINT NOT NULL DEFAULT 0)
        """,
        """
        CREATE TABLE IF NOT EXISTS connector_enrollments(
          request_id TEXT PRIMARY KEY,device_ref TEXT NOT NULL,ticket_digest TEXT NOT NULL UNIQUE,
          credential_epoch BIGINT NOT NULL,expires_at TEXT NOT NULL,
          exchange_digest TEXT,protected_token TEXT)
        """,
        """
        CREATE TABLE IF NOT EXISTS dispatches(
          operation_ref TEXT PRIMARY KEY,
          packet_id TEXT NOT NULL,
          command_type TEXT NOT NULL,
          target_ref TEXT NOT NULL,
          service_ref TEXT NOT NULL,
          session_id TEXT NOT NULL,
          resource_epoch BIGINT NOT NULL,
          request_key TEXT NOT NULL,
          payload_digest TEXT NOT NULL,
          phase TEXT NOT NULL,
          attempts BIGINT NOT NULL,
          owner TEXT,
          lease_until TEXT,
          receipt TEXT,
          last_error TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          tenant_ref TEXT,
          workspace_ref TEXT,
          principal_ref TEXT,
          request_digest TEXT,
          sink_ref TEXT,
          backend_id TEXT,
          client_id TEXT,
          accepted_receipt TEXT,
          sink_revision BIGINT NOT NULL DEFAULT 0,
          interaction_ref TEXT,
          closed_at TEXT)
        """,
        "CREATE INDEX IF NOT EXISTS dispatches_request_key ON dispatches(service_ref, session_id, request_key)",
        """
        CREATE TABLE IF NOT EXISTS event_sink_registrations(
          sink_ref TEXT PRIMARY KEY, service_ref TEXT NOT NULL, revision BIGINT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS interactions(
          interaction_ref TEXT PRIMARY KEY,
          backend_interaction_id TEXT NOT NULL,
          revision BIGINT NOT NULL,
          target_ref TEXT NOT NULL,
          service_ref TEXT NOT NULL,
          session_id TEXT NOT NULL,
          updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS backend_session_creations(
          request_key TEXT PRIMARY KEY,
          service_ref TEXT NOT NULL,
          workspace_id TEXT NOT NULL,
          workspace_ref TEXT NOT NULL,
          digest TEXT NOT NULL,
          protocol_mode TEXT,
          target_ref TEXT,
          operation_ref TEXT,
          sink_ref TEXT,
          sink_revision BIGINT,
          resource_epoch BIGINT)
        """
    };

    static void apply(Db db) {
        db.ddl(DDL);
        ensureColumn(db, "backend_services", "device_ref", "TEXT");
        ensureColumn(db, "backend_services", "revoked_before", "TEXT");
        ensureColumn(db, "dispatches", "tenant_ref", "TEXT");
        ensureColumn(db, "dispatches", "workspace_ref", "TEXT");
        ensureColumn(db, "dispatches", "principal_ref", "TEXT");
        ensureColumn(db, "dispatches", "request_digest", "TEXT");
        ensureColumn(db, "dispatches", "sink_ref", "TEXT");
        ensureColumn(db, "dispatches", "backend_id", "TEXT");
        ensureColumn(db, "dispatches", "client_id", "TEXT");
        ensureColumn(db, "dispatches", "accepted_receipt", "TEXT");
        ensureColumn(db, "dispatches", "sink_revision", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "dispatches", "interaction_ref", "TEXT");
        ensureColumn(db, "dispatches", "closed_at", "TEXT");
        ensureColumn(db, "backend_session_creations", "target_ref", "TEXT");
        ensureColumn(db, "backend_session_creations", "operation_ref", "TEXT");
        ensureColumn(db, "backend_session_creations", "sink_ref", "TEXT");
        ensureColumn(db, "backend_session_creations", "sink_revision", "INTEGER");
        ensureColumn(db, "backend_session_creations", "resource_epoch", "INTEGER");
        ensureColumn(db, "backend_session_creations", "protocol_mode", "TEXT");
        ensureColumn(db, "backend_services", "protocol_mode", "TEXT NOT NULL DEFAULT 'L3_V1'");
        db.ddl("""
            CREATE TABLE IF NOT EXISTS session_event_cursors(
              service_ref TEXT NOT NULL,
              session_id TEXT NOT NULL,
              resource_epoch BIGINT NOT NULL,
              committed_cursor TEXT NOT NULL DEFAULT 'd:0',
              gap_state TEXT NOT NULL DEFAULT 'OK',
              gap_detail TEXT,
              updated_at TEXT NOT NULL,
              PRIMARY KEY(service_ref, session_id, resource_epoch))
            """,
            "CREATE INDEX IF NOT EXISTS idx_l3_cursors_gap ON session_event_cursors(service_ref, gap_state, updated_at)");
        if (!db.isOpenGauss()) {
            migrateLegacy(db);
        }
    }

    private static void migrateLegacy(Db db) {
        if (tableExists(db, "connector_service_barriers")) {
            db.update("""
                UPDATE backend_services SET revoked_before=COALESCE(revoked_before,
                  (SELECT revoked_before FROM connector_service_barriers b WHERE b.service_ref=backend_services.service_ref))
                WHERE EXISTS(SELECT 1 FROM connector_service_barriers b WHERE b.service_ref=backend_services.service_ref)
                """);
        }
        if (tableExists(db, "backend_request_bindings")) {
            db.update("""
                UPDATE dispatches SET
                  tenant_ref=COALESCE(tenant_ref,(SELECT tenant_ref FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  workspace_ref=COALESCE(workspace_ref,(SELECT workspace_ref FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  principal_ref=COALESCE(principal_ref,(SELECT principal_ref FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  request_digest=COALESCE(request_digest,(SELECT request_digest FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  sink_ref=COALESCE(sink_ref,(SELECT sink_ref FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  backend_id=COALESCE(backend_id,(SELECT backend_id FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  client_id=COALESCE(client_id,(SELECT client_id FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  accepted_receipt=COALESCE(accepted_receipt,(SELECT accepted_receipt FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)),
                  sink_revision=CASE WHEN sink_revision=0 THEN COALESCE((SELECT sink_revision FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref),0) ELSE sink_revision END,
                  interaction_ref=COALESCE(interaction_ref,(SELECT interaction_ref FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref))
                WHERE EXISTS(SELECT 1 FROM backend_request_bindings b WHERE b.operation_ref=dispatches.operation_ref)
                """);
        }
        if (tableExists(db, "dispatch_closures")) {
            db.update("""
                UPDATE dispatches SET phase='CLOSED',
                  tenant_ref=COALESCE(tenant_ref,(SELECT tenant_ref FROM dispatch_closures c WHERE c.operation_ref=dispatches.operation_ref)),
                  workspace_ref=COALESCE(workspace_ref,(SELECT workspace_ref FROM dispatch_closures c WHERE c.operation_ref=dispatches.operation_ref)),
                  closed_at=COALESCE(closed_at,(SELECT closed_at FROM dispatch_closures c WHERE c.operation_ref=dispatches.operation_ref))
                WHERE EXISTS(SELECT 1 FROM dispatch_closures c WHERE c.operation_ref=dispatches.operation_ref)
                """);
            db.update("""
                INSERT OR IGNORE INTO dispatches(operation_ref, packet_id, command_type, target_ref, service_ref,
                  session_id, resource_epoch, request_key, payload_digest, phase, attempts, created_at, updated_at,
                  tenant_ref, workspace_ref, closed_at)
                SELECT operation_ref, '', 'INPUT_SUBMIT', target_ref, '', '', 0, '', payload_digest, 'CLOSED', 0,
                  closed_at, closed_at, tenant_ref, workspace_ref, closed_at
                FROM dispatch_closures
                """);
        }
        if (tableExists(db, "backend_creation_events")) {
            db.update("""
                UPDATE backend_session_creations SET
                  target_ref=COALESCE(target_ref,(SELECT target_ref FROM backend_creation_events e WHERE e.request_key=backend_session_creations.request_key)),
                  operation_ref=COALESCE(operation_ref,(SELECT operation_ref FROM backend_creation_events e WHERE e.request_key=backend_session_creations.request_key)),
                  sink_ref=COALESCE(sink_ref,(SELECT sink_ref FROM backend_creation_events e WHERE e.request_key=backend_session_creations.request_key)),
                  sink_revision=COALESCE(sink_revision,(SELECT sink_revision FROM backend_creation_events e WHERE e.request_key=backend_session_creations.request_key)),
                  resource_epoch=COALESCE(resource_epoch,(SELECT resource_epoch FROM backend_creation_events e WHERE e.request_key=backend_session_creations.request_key))
                WHERE EXISTS(SELECT 1 FROM backend_creation_events e WHERE e.request_key=backend_session_creations.request_key)
                """);
        }
    }

    private static boolean tableExists(Db db, String table) {
        if (db.isOpenGauss()) {
            return db.queryOne(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() AND lower(table_name) = lower(?)",
                rs -> rs.getInt(1), table) != null;
        }
        return db.queryOne("SELECT name FROM sqlite_master WHERE type='table' AND name=?",
            rs -> rs.getString(1), table) != null;
    }

    private static void ensureColumn(Db db, String table, String column, String type) {
        boolean present = db.isOpenGauss()
            ? db.queryOne(
                "SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND lower(table_name) = lower(?) AND lower(column_name) = lower(?)",
                rs -> rs.getInt(1), table, column) != null
            : db.query("PRAGMA table_info(" + table + ")", rs -> rs.getString("name"))
                .stream().anyMatch(name -> name != null && name.equalsIgnoreCase(column));
        if (!present) {
            db.ddl("ALTER TABLE " + table + " ADD COLUMN " + column + " " + type);
        }
    }
}
