package com.netlivecowork.channel.l2.store;

import com.netlivecowork.channel.infra.Db;

/**
 * L2 持久化结构（l2-application.md §4）。集中管理核心业务表、通用键值/瞬态表 l2_kv_store 与热路径索引。
 */
public final class L2Schema {

    private L2Schema() {
    }

    private static final String[] DDL = {
        """
        CREATE TABLE IF NOT EXISTS l2_entries(
          tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL, entry_ref TEXT NOT NULL,
          name TEXT NOT NULL, adapter_type TEXT NOT NULL, config_version INTEGER NOT NULL,
          revision INTEGER NOT NULL, account_binding_epoch INTEGER NOT NULL,
          enabled INTEGER NOT NULL, settings TEXT NOT NULL, credentials TEXT NOT NULL,
          connection_policy TEXT NOT NULL, channel_policy_ref TEXT NOT NULL,
          expected_external_account_key TEXT, observed_external_account_key TEXT,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          PRIMARY KEY(tenant_ref, workspace_ref, entry_ref))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_connection_runtime(
          entry_ref TEXT PRIMARY KEY, generation INTEGER NOT NULL,
          attempt_generation INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL,
          last_seen TEXT, retry_count INTEGER NOT NULL DEFAULT 0, next_retry_at TEXT,
          owner_lease TEXT, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_identity_bindings(
          entry_ref TEXT NOT NULL, account_binding_epoch INTEGER NOT NULL,
          external_subject_kind TEXT NOT NULL, external_subject_key TEXT NOT NULL,
          caller_ref TEXT NOT NULL, binding_revision INTEGER NOT NULL, created_at TEXT NOT NULL,
          PRIMARY KEY(entry_ref, account_binding_epoch, external_subject_kind, external_subject_key))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_scopes(
          tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL, scope_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_binding_epoch INTEGER NOT NULL, caller_ref TEXT,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          namespace TEXT NOT NULL, external_key TEXT NOT NULL, audience TEXT NOT NULL,
          shared INTEGER NOT NULL, created_at TEXT NOT NULL,
          PRIMARY KEY(tenant_ref, workspace_ref, scope_ref))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_targets(
          target_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          agent_ref TEXT, label TEXT NOT NULL, capabilities TEXT NOT NULL, availability TEXT NOT NULL,
          resource_ref TEXT, binding_revision INTEGER NOT NULL, updated_at TEXT NOT NULL,
          resource_epoch INTEGER NOT NULL DEFAULT 0, authority_generation INTEGER NOT NULL DEFAULT 0,
          evidence_valid_until TEXT, evidence_revision INTEGER NOT NULL DEFAULT 0,
          owner_principal_ref TEXT)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_destinations(
          destination_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_binding_epoch INTEGER NOT NULL, caller_ref TEXT,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          audience TEXT NOT NULL, destination_revision INTEGER NOT NULL, protocol_data TEXT NOT NULL,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_admissions(
          admission_ref TEXT PRIMARY KEY, entry_ref TEXT NOT NULL, caller_ref TEXT NOT NULL,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          identity_binding_revision INTEGER NOT NULL DEFAULT 0,
          identity_account_binding_epoch INTEGER NOT NULL DEFAULT 0,
          scope_ref TEXT, reply_target_ref TEXT, external_account_key TEXT NOT NULL,
          expires_at TEXT NOT NULL, created_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_inbox_operations(
          dedupe_key TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_binding_epoch INTEGER NOT NULL, caller_ref TEXT NOT NULL,
          request_id TEXT NOT NULL, request_digest TEXT NOT NULL, packet_id TEXT NOT NULL,
          operation_ref TEXT NOT NULL UNIQUE, flow_id TEXT NOT NULL, command_type TEXT NOT NULL,
          command_json TEXT NOT NULL, status TEXT NOT NULL, response_json TEXT,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          identity_binding_revision INTEGER NOT NULL DEFAULT 0,
          dispatch_attempts INTEGER NOT NULL DEFAULT 0, next_dispatch_at TEXT,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_reply_relations(
          relation_id TEXT PRIMARY KEY, flow_id TEXT NOT NULL, operation_ref TEXT NOT NULL,
          tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL, entry_ref TEXT NOT NULL,
          destination_ref TEXT NOT NULL, destination_revision INTEGER NOT NULL,
          authorized_by TEXT NOT NULL, scope_ref TEXT, shared INTEGER NOT NULL,
          source TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_tasks(
          task_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          target_ref TEXT NOT NULL, flow_id TEXT NOT NULL, operation_ref TEXT,
          backend_task_id TEXT, status TEXT NOT NULL, revision INTEGER NOT NULL,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        "CREATE UNIQUE INDEX IF NOT EXISTS l2_tasks_backend ON l2_tasks(target_ref, backend_task_id)",
        """
        CREATE TABLE IF NOT EXISTS l2_messages(
          message_ref TEXT PRIMARY KEY, target_ref TEXT NOT NULL, flow_id TEXT NOT NULL,
          backend_message_id TEXT NOT NULL, task_ref TEXT, content TEXT NOT NULL, created_at TEXT NOT NULL,
          UNIQUE(target_ref, backend_message_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_operation_receipts(
          packet_id TEXT PRIMARY KEY, operation_ref TEXT NOT NULL, command_packet_id TEXT NOT NULL,
          payload_digest TEXT NOT NULL, payload_json TEXT NOT NULL, applied INTEGER NOT NULL DEFAULT 0,
          received_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_backend_events(
          resource_ref TEXT NOT NULL, source_event_id TEXT NOT NULL, backend_event_ref TEXT NOT NULL,
          payload_digest TEXT NOT NULL, event_json TEXT NOT NULL, packet_id TEXT, packet_json TEXT,
          state TEXT NOT NULL, last_error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          PRIMARY KEY(resource_ref, source_event_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_outbox(
          delivery_id TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, destination_ref TEXT NOT NULL, destination_revision INTEGER NOT NULL,
          packet_id TEXT NOT NULL, delivery_json TEXT NOT NULL, status TEXT NOT NULL,
          attempt_count INTEGER NOT NULL, next_attempt_at TEXT, lease_until TEXT, owner TEXT,
          receipt_ref TEXT, last_error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          handover TEXT,
          UNIQUE(tenant_ref, workspace_ref, entry_ref, destination_ref, destination_revision, packet_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_outbox_relations(
          delivery_id TEXT NOT NULL, relation_type TEXT NOT NULL, relation_ref TEXT NOT NULL,
          generation INTEGER NOT NULL, authorized_by TEXT NOT NULL, active INTEGER NOT NULL,
          PRIMARY KEY(delivery_id, relation_type, relation_ref))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_interactions(
          interaction_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          target_ref TEXT NOT NULL, task_ref TEXT, flow_id TEXT NOT NULL,
          backend_interaction_id TEXT NOT NULL, prompt_json TEXT NOT NULL, revision INTEGER NOT NULL,
          status TEXT NOT NULL, expires_at TEXT, scope_ref TEXT, destination_ref TEXT,
          origin_packet_id TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          UNIQUE(target_ref, backend_interaction_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_files(
          file_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          target_ref TEXT, backend_file_id TEXT, metadata TEXT NOT NULL, state TEXT NOT NULL,
          created_at TEXT NOT NULL, UNIQUE(target_ref, backend_file_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_session_creations(
          request_key TEXT PRIMARY KEY, entry_ref TEXT NOT NULL, epoch INTEGER NOT NULL, caller TEXT NOT NULL,
          request_id TEXT NOT NULL, digest TEXT NOT NULL, scope_ref TEXT NOT NULL, workspace TEXT NOT NULL,
          prompt TEXT NOT NULL, revision INTEGER NOT NULL, subject_kind TEXT NOT NULL, subject_key TEXT NOT NULL,
          identity_revision INTEGER NOT NULL, destination TEXT NOT NULL, destination_revision INTEGER NOT NULL,
          response TEXT, effective_owner TEXT, group_grant_ref TEXT, entry_generation INTEGER)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_delivery_inbox(
          seq INTEGER PRIMARY KEY AUTOINCREMENT, mailbox TEXT NOT NULL, delivery_id TEXT NOT NULL UNIQUE,
          receipt_ref TEXT NOT NULL, body TEXT, accepted_at TEXT NOT NULL, expires_at TEXT NOT NULL)
        """,
        "CREATE INDEX IF NOT EXISTS l2_inbox_mail ON l2_delivery_inbox(mailbox,seq)",
        """
        CREATE TABLE IF NOT EXISTS l2_inbox_consumers(
          ref TEXT PRIMARY KEY, mailbox TEXT NOT NULL, client_key TEXT NOT NULL, received INTEGER NOT NULL DEFAULT 0,
          baseline INTEGER NOT NULL DEFAULT 0, UNIQUE(mailbox,client_key))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_kv_store(
          kind TEXT NOT NULL, k1 TEXT NOT NULL, k2 TEXT NOT NULL, k3 TEXT NOT NULL,
          num_val INTEGER NOT NULL DEFAULT 0, meta TEXT, payload TEXT, expires_at TEXT,
          PRIMARY KEY(kind, k1, k2, k3))
        """
    };

    private static final String[] INDEXES = {
        "CREATE INDEX IF NOT EXISTS idx_l2_inbox_ops_dispatch ON l2_inbox_operations(status, next_dispatch_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_inbox_ops_req ON l2_inbox_operations(entry_ref, account_binding_epoch, caller_ref, request_id)",
        "CREATE INDEX IF NOT EXISTS idx_l2_outbox_poll ON l2_outbox(status, next_attempt_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_outbox_lease ON l2_outbox(status, lease_until)",
        "CREATE INDEX IF NOT EXISTS idx_l2_outbox_rel_lookup ON l2_outbox_relations(relation_type, relation_ref, active)",
        "CREATE INDEX IF NOT EXISTS idx_l2_backend_events_state ON l2_backend_events(state, updated_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_interactions_target ON l2_interactions(tenant_ref, workspace_ref, target_ref, status)",
        "CREATE INDEX IF NOT EXISTS idx_l2_admissions_expires ON l2_admissions(expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_reply_rel_flow ON l2_reply_relations(flow_id, operation_ref)",
        "CREATE INDEX IF NOT EXISTS idx_l2_kv_expires ON l2_kv_store(expires_at)"
    };

    public static void apply(Db db) {
        db.ddl(DDL);
        db.ddl(INDEXES);
        if (db.userVersion() < 3) {
            db.setUserVersion(3);
        }
    }
}
