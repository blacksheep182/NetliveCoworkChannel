package com.netlivecowork.channel.l3;

import com.netlivecowork.channel.infra.Db;

/** Centralized idempotent SQLite schema for L3 backend access and transport state. */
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
          enabled INTEGER NOT NULL,
          updated_at TEXT NOT NULL,
          device_ref TEXT,
          revoked_before TEXT)
        """,
        """
        CREATE TABLE IF NOT EXISTS targets(
          target_ref TEXT PRIMARY KEY,
          tenant_ref TEXT NOT NULL,
          workspace_ref TEXT NOT NULL,
          owner_principal_ref TEXT,
          service_ref TEXT NOT NULL,
          session_id TEXT NOT NULL,
          resource_epoch INTEGER NOT NULL,
          label TEXT NOT NULL,
          agent_ref TEXT,
          capabilities TEXT NOT NULL,
          availability TEXT NOT NULL,
          binding_revision INTEGER NOT NULL,
          enabled INTEGER NOT NULL,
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
          size_bytes INTEGER NOT NULL,
          created_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS connector_devices(
          device_ref TEXT PRIMARY KEY,tenant_ref TEXT NOT NULL,workspace_ref TEXT NOT NULL,
          token_digest TEXT,credential_epoch INTEGER NOT NULL DEFAULT 0,
          generation INTEGER NOT NULL DEFAULT 0,revoked INTEGER NOT NULL DEFAULT 0)
        """,
        """
        CREATE TABLE IF NOT EXISTS connector_enrollments(
          request_id TEXT PRIMARY KEY,device_ref TEXT NOT NULL,ticket_digest TEXT NOT NULL UNIQUE,
          credential_epoch INTEGER NOT NULL,expires_at TEXT NOT NULL,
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
          resource_epoch INTEGER NOT NULL,
          request_key TEXT NOT NULL,
          payload_digest TEXT NOT NULL,
          phase TEXT NOT NULL,
          attempts INTEGER NOT NULL,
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
          sink_revision INTEGER NOT NULL DEFAULT 0,
          interaction_ref TEXT,
          closed_at TEXT)
        """,
        "CREATE INDEX IF NOT EXISTS dispatches_request_key ON dispatches(service_ref, session_id, request_key)",
        """
        CREATE TABLE IF NOT EXISTS event_sink_registrations(
          sink_ref TEXT PRIMARY KEY, service_ref TEXT NOT NULL, revision INTEGER NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS interactions(
          interaction_ref TEXT PRIMARY KEY,
          backend_interaction_id TEXT NOT NULL,
          revision INTEGER NOT NULL,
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
          target_ref TEXT,
          operation_ref TEXT,
          sink_ref TEXT,
          sink_revision INTEGER,
          resource_epoch INTEGER)
        """
    };

    static void apply(Db db) {
        db.ddl(DDL);
    }
}
