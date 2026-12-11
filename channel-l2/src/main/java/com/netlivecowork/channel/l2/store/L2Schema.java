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
        CREATE TABLE IF NOT EXISTS l2_welink_groups(
          group_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_epoch BIGINT NOT NULL, platform_group_id TEXT NOT NULL,
          owner_ref TEXT NOT NULL, owner_account TEXT NOT NULL, session_workspace_ref TEXT,
          disclosed_audience_revision BIGINT, revision BIGINT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_audiences(
          group_ref TEXT PRIMARY KEY, revision BIGINT NOT NULL, accounts TEXT NOT NULL,
          valid_until BIGINT NOT NULL, conflicted INTEGER NOT NULL DEFAULT 0)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_sessions(
          target_ref TEXT PRIMARY KEY, group_ref TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_runs(
          admission_ref TEXT PRIMARY KEY, entry_ref TEXT NOT NULL, account_epoch BIGINT NOT NULL,
          run_id TEXT NOT NULL, tool_session_id TEXT NOT NULL, message_id TEXT NOT NULL,
          sender_account TEXT NOT NULL, operation_ref TEXT UNIQUE, closed INTEGER NOT NULL DEFAULT 0)
        """,
        "CREATE INDEX IF NOT EXISTS l2_welink_group_runs_route ON l2_welink_group_runs(entry_ref,account_epoch,run_id,tool_session_id)",
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_session_changes(
          group_ref TEXT NOT NULL, selection_revision BIGINT NOT NULL, request_id TEXT NOT NULL,
          group_revision BIGINT NOT NULL, workspace_ref TEXT NOT NULL, target_ref TEXT,
          PRIMARY KEY(group_ref,selection_revision), UNIQUE(group_ref,request_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_members(
          group_ref TEXT NOT NULL, account TEXT NOT NULL, principal_ref TEXT NOT NULL, revision BIGINT NOT NULL,
          can_submit INTEGER NOT NULL, can_approve INTEGER NOT NULL, PRIMARY KEY(group_ref, account))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_codes(
          code_digest TEXT PRIMARY KEY, entry_ref TEXT NOT NULL, account_epoch BIGINT NOT NULL,
          owner_ref TEXT NOT NULL, owner_account TEXT NOT NULL, expires_at BIGINT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_invites(
          digest TEXT PRIMARY KEY, confirmation_digest TEXT UNIQUE, group_ref TEXT NOT NULL,
          group_revision BIGINT NOT NULL, account TEXT NOT NULL, w3_subject TEXT NOT NULL, principal_ref TEXT NOT NULL,
          can_submit INTEGER NOT NULL, can_approve INTEGER NOT NULL, expires_at BIGINT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_invite_logins(
          state_digest TEXT PRIMARY KEY, browser_digest TEXT NOT NULL,
          invite_digest TEXT NOT NULL, expires_at BIGINT NOT NULL)
        """,
        "CREATE INDEX IF NOT EXISTS idx_l2_welink_invite_login_expiry ON l2_welink_invite_logins(expires_at)",
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_operations(
          operation_ref TEXT PRIMARY KEY, group_ref TEXT NOT NULL, group_revision BIGINT NOT NULL,
          target_ref TEXT NOT NULL, owner_subject TEXT NOT NULL, actor_subject TEXT NOT NULL,
          account TEXT NOT NULL, principal_ref TEXT NOT NULL, member_revision BIGINT NOT NULL,
          action TEXT NOT NULL, queue_position BIGINT, wait_until BIGINT NOT NULL,
          dispatch_started INTEGER NOT NULL DEFAULT 1)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_welink_group_queues(target_ref TEXT PRIMARY KEY, next_position BIGINT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_entries(
          tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL, entry_ref TEXT NOT NULL,
          name TEXT NOT NULL, adapter_type TEXT NOT NULL, config_version BIGINT NOT NULL,
          revision BIGINT NOT NULL, account_binding_epoch BIGINT NOT NULL,
          enabled BIGINT NOT NULL, settings TEXT NOT NULL, credentials TEXT NOT NULL,
          connection_policy TEXT NOT NULL, channel_policy_ref TEXT NOT NULL,
          expected_external_account_key TEXT, observed_external_account_key TEXT,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          PRIMARY KEY(tenant_ref, workspace_ref, entry_ref))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_connection_runtime(
          entry_ref TEXT PRIMARY KEY, generation BIGINT NOT NULL,
          attempt_generation BIGINT NOT NULL DEFAULT 0, state TEXT NOT NULL,
          last_seen TEXT, retry_count BIGINT NOT NULL DEFAULT 0, next_retry_at TEXT,
          owner_lease TEXT, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_identity_bindings(
          entry_ref TEXT NOT NULL, account_binding_epoch BIGINT NOT NULL,
          external_subject_kind TEXT NOT NULL, external_subject_key TEXT NOT NULL,
          caller_ref TEXT NOT NULL, binding_revision BIGINT NOT NULL, created_at TEXT NOT NULL,
          PRIMARY KEY(entry_ref, account_binding_epoch, external_subject_kind, external_subject_key))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_scopes(
          tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL, scope_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_binding_epoch BIGINT NOT NULL, caller_ref TEXT,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          namespace TEXT NOT NULL, external_key TEXT NOT NULL, audience TEXT NOT NULL,
          shared BIGINT NOT NULL, created_at TEXT NOT NULL,
          PRIMARY KEY(tenant_ref, workspace_ref, scope_ref))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_targets(
          target_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          agent_ref TEXT, label TEXT NOT NULL, capabilities TEXT NOT NULL, availability TEXT NOT NULL,
          resource_ref TEXT, binding_revision BIGINT NOT NULL, updated_at TEXT NOT NULL,
          resource_epoch BIGINT NOT NULL DEFAULT 0, authority_generation BIGINT NOT NULL DEFAULT 0,
          evidence_valid_until TEXT, evidence_revision BIGINT NOT NULL DEFAULT 0,
          owner_principal_ref TEXT)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_destinations(
          destination_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_binding_epoch BIGINT NOT NULL, caller_ref TEXT,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          audience TEXT NOT NULL, destination_revision BIGINT NOT NULL, protocol_data TEXT NOT NULL,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_admissions(
          admission_ref TEXT PRIMARY KEY, entry_ref TEXT NOT NULL, caller_ref TEXT NOT NULL,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          identity_binding_revision BIGINT NOT NULL DEFAULT 0,
          identity_account_binding_epoch BIGINT NOT NULL DEFAULT 0,
          scope_ref TEXT, reply_target_ref TEXT, external_account_key TEXT NOT NULL,
          expires_at TEXT NOT NULL, created_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_inbox_operations(
          dedupe_key TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL, account_binding_epoch BIGINT NOT NULL, caller_ref TEXT NOT NULL,
          request_id TEXT NOT NULL, request_digest TEXT NOT NULL, packet_id TEXT NOT NULL,
          operation_ref TEXT NOT NULL UNIQUE, flow_id TEXT NOT NULL, command_type TEXT NOT NULL,
          command_json TEXT NOT NULL, status TEXT NOT NULL, response_json TEXT,
          identity_subject_kind TEXT, identity_subject_key TEXT,
          identity_binding_revision BIGINT NOT NULL DEFAULT 0,
          dispatch_attempts BIGINT NOT NULL DEFAULT 0, next_dispatch_at TEXT,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_reply_relations(
          relation_id TEXT PRIMARY KEY, flow_id TEXT NOT NULL, operation_ref TEXT NOT NULL,
          tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL, entry_ref TEXT NOT NULL,
          destination_ref TEXT NOT NULL, destination_revision BIGINT NOT NULL,
          authorized_by TEXT NOT NULL, scope_ref TEXT, shared BIGINT NOT NULL,
          source TEXT NOT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_tasks(
          task_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          target_ref TEXT NOT NULL, flow_id TEXT NOT NULL, operation_ref TEXT,
          backend_task_id TEXT, status TEXT NOT NULL, revision BIGINT NOT NULL,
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
          payload_digest TEXT NOT NULL, payload_json TEXT NOT NULL, applied BIGINT NOT NULL DEFAULT 0,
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
          entry_ref TEXT NOT NULL, destination_ref TEXT NOT NULL, destination_revision BIGINT NOT NULL,
          packet_id TEXT NOT NULL, delivery_json TEXT NOT NULL, status TEXT NOT NULL,
          attempt_count BIGINT NOT NULL, next_attempt_at TEXT, lease_until TEXT, owner TEXT,
          receipt_ref TEXT, last_error TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
          handover TEXT,
          UNIQUE(tenant_ref, workspace_ref, entry_ref, destination_ref, destination_revision, packet_id))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_outbox_relations(
          delivery_id TEXT NOT NULL, relation_type TEXT NOT NULL, relation_ref TEXT NOT NULL,
          generation BIGINT NOT NULL, authorized_by TEXT NOT NULL, active BIGINT NOT NULL,
          PRIMARY KEY(delivery_id, relation_type, relation_ref))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_interactions(
          interaction_ref TEXT PRIMARY KEY, tenant_ref TEXT NOT NULL, workspace_ref TEXT NOT NULL,
          target_ref TEXT NOT NULL, task_ref TEXT, flow_id TEXT NOT NULL,
          backend_interaction_id TEXT NOT NULL, prompt_json TEXT NOT NULL, revision BIGINT NOT NULL,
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
          request_key TEXT PRIMARY KEY, entry_ref TEXT NOT NULL, epoch BIGINT NOT NULL, caller TEXT NOT NULL,
          request_id TEXT NOT NULL, digest TEXT NOT NULL, scope_ref TEXT NOT NULL, workspace TEXT NOT NULL,
          prompt TEXT NOT NULL, revision BIGINT NOT NULL, subject_kind TEXT NOT NULL, subject_key TEXT NOT NULL,
          identity_revision BIGINT NOT NULL, destination TEXT NOT NULL, destination_revision BIGINT NOT NULL,
          response TEXT, effective_owner TEXT, group_grant_ref TEXT, entry_generation BIGINT, next_lookup_at BIGINT)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_kv_store(
          kind TEXT NOT NULL, k1 TEXT NOT NULL, k2 TEXT NOT NULL, k3 TEXT NOT NULL,
          num_val BIGINT NOT NULL DEFAULT 0, meta TEXT, payload TEXT, expires_at TEXT,
          PRIMARY KEY(kind, k1, k2, k3))
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_entry_permissions(
          permission_ref TEXT PRIMARY KEY,
          service_ref TEXT NOT NULL,
          owner_principal_ref TEXT NOT NULL,
          generation BIGINT NOT NULL DEFAULT 1,
          revision BIGINT NOT NULL DEFAULT 1,
          targets_json TEXT NOT NULL DEFAULT '{}',
          workspaces_json TEXT NOT NULL DEFAULT '[]',
          denials_json TEXT NOT NULL DEFAULT '{}',
          channel_generations_json TEXT NOT NULL DEFAULT '{}',
          enabled BIGINT NOT NULL DEFAULT 1,
          updated_at TEXT NOT NULL)
        """,
        """
        CREATE TABLE IF NOT EXISTS l2_channel_subscriptions(
          subscription_ref TEXT PRIMARY KEY,
          service_ref TEXT NOT NULL,
          entry_ref TEXT NOT NULL,
          destination_ref TEXT NOT NULL,
          destination_revision BIGINT NOT NULL,
          caller_ref TEXT NOT NULL,
          target_ref TEXT NOT NULL,
          permission_ref TEXT NOT NULL,
          generation BIGINT NOT NULL,
          target_generation BIGINT NOT NULL,
          revision BIGINT NOT NULL DEFAULT 1,
          state TEXT NOT NULL DEFAULT 'ACTIVE',
          updated_at TEXT NOT NULL)
        """
    };

    private static final String[] INDEXES = {
        "CREATE INDEX IF NOT EXISTS idx_l2_channel_subs_target ON l2_channel_subscriptions(service_ref, target_ref, state)",
        "CREATE INDEX IF NOT EXISTS idx_l2_channel_subs_perm ON l2_channel_subscriptions(permission_ref, state)",
        "CREATE INDEX IF NOT EXISTS idx_l2_inbox_ops_dispatch ON l2_inbox_operations(status, next_dispatch_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_inbox_ops_req ON l2_inbox_operations(entry_ref, account_binding_epoch, caller_ref, request_id)",
        "CREATE INDEX IF NOT EXISTS idx_l2_outbox_poll ON l2_outbox(status, next_attempt_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_outbox_lease ON l2_outbox(status, lease_until)",
        "CREATE INDEX IF NOT EXISTS idx_l2_outbox_rel_lookup ON l2_outbox_relations(relation_type, relation_ref, active)",
        "CREATE INDEX IF NOT EXISTS idx_l2_backend_events_state ON l2_backend_events(state, updated_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_interactions_target ON l2_interactions(tenant_ref, workspace_ref, target_ref, status)",
        "CREATE INDEX IF NOT EXISTS idx_l2_admissions_expires ON l2_admissions(expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_reply_rel_flow ON l2_reply_relations(flow_id, operation_ref)",
        "CREATE INDEX IF NOT EXISTS idx_l2_kv_expires ON l2_kv_store(expires_at)",
        "CREATE INDEX IF NOT EXISTS l2_inbox_mail ON l2_delivery_inbox(mailbox,seq)",
        "CREATE INDEX IF NOT EXISTS idx_l2_welink_group_owner ON l2_welink_groups(entry_ref, account_epoch, owner_ref)",
        "CREATE INDEX IF NOT EXISTS idx_l2_welink_group_code_expiry ON l2_welink_group_codes(expires_at)",
        "CREATE INDEX IF NOT EXISTS idx_l2_welink_group_invite_member ON l2_welink_group_invites(group_ref, account)",
        "CREATE INDEX IF NOT EXISTS idx_l2_welink_group_operation_fifo ON l2_welink_group_operations(target_ref, queue_position)"
    };

    public static void apply(Db db) {
        if (db.isOpenGauss()) {
            db.tx(connection -> {
                db.ddl(DDL);
                createInbox(db);
                ensureColumns(db);
                db.ddl(INDEXES);
                rotateManagedRelayV2(db);
                return null;
            });
            return;
        }
        db.ddl(DDL);
        createInbox(db);
        ensureColumns(db);
        db.ddl(INDEXES);
        migrateLegacy(db);
        rotateManagedRelayV2(db);
        if (db.userVersion() < 4) {
            db.setUserVersion(4);
        }
    }

    private static void ensureColumns(Db db) {
        ensureColumn(db, "l2_welink_groups", "member_policy", "TEXT NOT NULL DEFAULT 'WHITELIST'");
        ensureColumn(db, "l2_welink_groups", "display_name", "TEXT");
        ensureColumn(db, "l2_welink_group_operations", "dispatch_started", "INTEGER NOT NULL DEFAULT 1");
        ensureColumn(db, "l2_outbox", "handover", "TEXT");
        ensureColumn(db, "l2_targets", "resource_epoch", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_targets", "authority_generation", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_targets", "evidence_valid_until", "TEXT");
        ensureColumn(db, "l2_targets", "evidence_revision", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_targets", "owner_principal_ref", "TEXT");
        ensureColumn(db, "l2_scopes", "caller_ref", "TEXT");
        ensureColumn(db, "l2_scopes", "identity_subject_kind", "TEXT");
        ensureColumn(db, "l2_scopes", "identity_subject_key", "TEXT");
        ensureColumn(db, "l2_destinations", "caller_ref", "TEXT");
        ensureColumn(db, "l2_destinations", "identity_subject_kind", "TEXT");
        ensureColumn(db, "l2_destinations", "identity_subject_key", "TEXT");
        ensureColumn(db, "l2_admissions", "identity_subject_kind", "TEXT");
        ensureColumn(db, "l2_admissions", "identity_subject_key", "TEXT");
        ensureColumn(db, "l2_admissions", "identity_binding_revision", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_admissions", "identity_account_binding_epoch", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_inbox_operations", "identity_subject_kind", "TEXT");
        ensureColumn(db, "l2_inbox_operations", "identity_subject_key", "TEXT");
        ensureColumn(db, "l2_inbox_operations", "identity_binding_revision", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_operation_receipts", "applied", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_connection_runtime", "attempt_generation", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(db, "l2_session_creations", "effective_owner", "TEXT");
        ensureColumn(db, "l2_session_creations", "group_grant_ref", "TEXT");
        ensureColumn(db, "l2_session_creations", "entry_generation", "INTEGER");
        ensureColumn(db, "l2_session_creations", "next_lookup_at", "BIGINT");
        ensureColumn(db, "l2_welink_group_members", "w3_subject", "TEXT");
    }

    private static void createInbox(Db db) {
        String sequenceType = db.isOpenGauss() ? "BIGSERIAL PRIMARY KEY" : "INTEGER PRIMARY KEY AUTOINCREMENT";
        String cursorType = db.isOpenGauss() ? "BYTEA NOT NULL" : "BLOB NOT NULL DEFAULT (randomblob(32))";
        db.ddl("""
            CREATE TABLE IF NOT EXISTS l2_delivery_inbox(
              seq %s, mailbox TEXT NOT NULL, delivery_id TEXT NOT NULL UNIQUE,
              receipt_ref TEXT NOT NULL, body TEXT, accepted_at TEXT NOT NULL, expires_at TEXT NOT NULL)
            """.formatted(sequenceType), """
            CREATE TABLE IF NOT EXISTS l2_inbox_consumers(
              ref TEXT PRIMARY KEY, mailbox TEXT NOT NULL, client_key TEXT NOT NULL, received BIGINT NOT NULL DEFAULT 0,
              baseline BIGINT NOT NULL DEFAULT 0, cursor_key %s, UNIQUE(mailbox,client_key))
            """.formatted(cursorType));
        if (db.isOpenGauss()) {
            ensureColumn(db, "l2_inbox_consumers", "cursor_key", "BYTEA");
        } else {
            ensureColumn(db, "l2_inbox_consumers", "cursor_key", "BLOB");
            db.update("UPDATE l2_inbox_consumers SET cursor_key = randomblob(32) WHERE cursor_key IS NULL");
        }
    }

    private static void rotateManagedRelayV2(Db db) {
        db.tx(c -> {
            Long rotatedRelay = db.queryOne(
                "SELECT num_val FROM l2_kv_store WHERE kind='MIGRATION' AND k1='rotate_managed_relay_v3' AND k2='' AND k3=''",
                rs -> rs.getLong(1));
            if (rotatedRelay != null) return null;
            db.query("SELECT k1, k2, k3, payload FROM l2_kv_store WHERE kind='MANAGED_ENTRY'", rs -> {
                String k1 = rs.getString(1), k2 = rs.getString(2), k3 = rs.getString(3), raw = rs.getString(4);
                var node = (com.fasterxml.jackson.databind.node.ObjectNode) com.netlivecowork.channel.contract.json.Json.read(raw);
                String entryRef = node.path("entryRef").asText("");
                String currentRelay = node.path("relayToken").asText("");
                boolean needsRotate = !node.path("directBrowserV2").asBoolean(false);
                if (!needsRotate && !entryRef.isBlank() && !currentRelay.isBlank()) {
                    String settingsRaw = db.queryOne("SELECT settings FROM l2_entries WHERE entry_ref=?",
                        r -> r.getString(1), entryRef);
                    if (settingsRaw != null && !settingsRaw.isBlank()) {
                        String existingDigest = com.netlivecowork.channel.contract.json.Json.read(settingsRaw)
                            .path("hostRelayDigest").asText("");
                        if (!existingDigest.equals(com.netlivecowork.channel.infra.Digests.sha256(currentRelay))) {
                            needsRotate = true;
                        }
                    }
                }
                if (needsRotate) {
                    String newRelay = java.util.HexFormat.of().formatHex(java.security.SecureRandom.getSeed(32));
                    String newDigest = com.netlivecowork.channel.infra.Digests.sha256(newRelay);
                    node.put("relayToken", newRelay).put("directBrowserV2", true);
                    db.update("UPDATE l2_kv_store SET payload=? WHERE kind='MANAGED_ENTRY' AND k1=? AND k2=? AND k3=?",
                        com.netlivecowork.channel.contract.json.Json.write(node), k1, k2, k3);
                    if (!entryRef.isBlank()) {
                        String settingsRaw = db.queryOne("SELECT settings FROM l2_entries WHERE entry_ref=?",
                            r -> r.getString(1), entryRef);
                        if (settingsRaw != null && !settingsRaw.isBlank()) {
                            var settings = (com.fasterxml.jackson.databind.node.ObjectNode)
                                com.netlivecowork.channel.contract.json.Json.read(settingsRaw);
                            settings.put("hostRelayDigest", newDigest);
                            db.update("UPDATE l2_entries SET settings=? WHERE entry_ref=?",
                                com.netlivecowork.channel.contract.json.Json.write(settings), entryRef);
                        }
                    }
                    db.update("DELETE FROM l2_kv_store WHERE kind IN ('ENTRY_BROWSER','ENTRY_TICKET') AND k1=? AND k2=?", k1, k3);
                }
                return null;
            });
            db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                VALUES('MIGRATION', 'rotate_managed_relay_v3', '', '', 1, NULL, '{}', NULL)
                ON CONFLICT(kind,k1,k2,k3) DO NOTHING
                """);
            return null;
        });
    }

    private static void migrateLegacy(Db db) {
        if (tableExists(db, "l2_delivery_modes")) {
            db.update("""
                UPDATE l2_outbox SET handover=COALESCE(handover,
                  (SELECT handover FROM l2_delivery_modes m WHERE m.delivery_id=l2_outbox.delivery_id))
                WHERE EXISTS(SELECT 1 FROM l2_delivery_modes m WHERE m.delivery_id=l2_outbox.delivery_id)
                """);
        }
        db.tx(c -> {
            Long preExistingAccess = db.queryOne(
                "SELECT COUNT(*) FROM l2_kv_store WHERE kind='ACCESS'", rs -> rs.getLong(1));
            boolean hadAccessBefore = preExistingAccess != null && preExistingAccess > 0L;
            if (tableExists(db, "l2_personal_session_access")) {
                db.update("""
                    INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                    SELECT 'ACCESS', tenant_ref || char(0) || workspace_ref, principal_ref, '', revision, '[]', target_refs, NULL
                    FROM l2_personal_session_access
                    """);
            }
            if (tableExists(db, "l2_personal_creation_access")) {
                Long migratedCreation = db.queryOne(
                    "SELECT num_val FROM l2_kv_store WHERE kind='MIGRATION' AND k1='legacy_creation_access_v1' AND k2='' AND k3=''",
                    rs -> rs.getLong(1));
                if (migratedCreation == null) {
                    if (!hadAccessBefore) {
                        db.update("""
                            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                            SELECT 'ACCESS', tenant_ref || char(0) || workspace_ref, principal_ref, '', 0, creation_refs, '[]', NULL
                            FROM l2_personal_creation_access WHERE true
                            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET meta=excluded.meta WHERE l2_kv_store.meta='[]'
                            """);
                    }
                    db.update("""
                        INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                        VALUES('MIGRATION', 'legacy_creation_access_v1', '', '', 1, NULL, '{}', NULL)
                        """);
                }
            }
            return null;
        });
        if (tableExists(db, "l2_interaction_actions")) {
            db.query("""
                SELECT action_ref, interaction_ref, revision, response_kind, entry_ref, scope_ref, destination_ref, consumed, expires_at
                FROM l2_interaction_actions
                """, rs -> {
                var payload = com.netlivecowork.channel.contract.json.Json.obj()
                    .put("revision", rs.getLong(3))
                    .put("responseKind", rs.getString(4))
                    .put("entryRef", rs.getString(5));
                if (rs.getString(6) != null) payload.put("scopeRef", rs.getString(6));
                if (rs.getString(7) != null) payload.put("destinationRef", rs.getString(7));
                db.update("""
                    INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                    VALUES('ITX_ACT', ?, ?, '', ?, NULL, ?, ?)
                    """, rs.getString(1), rs.getString(2), rs.getInt(8) != 0 ? 1 : 0,
                    com.netlivecowork.channel.contract.json.Json.write(payload), rs.getString(9));
                return null;
            });
        }
        if (tableExists(db, "l2_personal_session_denials")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'DENIAL', tenant_ref || char(0) || workspace_ref, principal_ref, target_ref, generation, NULL, NULL, NULL
                FROM l2_personal_session_denials
                """);
        }
        if (tableExists(db, "l2_personal_session_requests")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'ACCESS_REQ', request_key, '', '', 0, request_digest, snapshot, NULL
                FROM l2_personal_session_requests
                """);
        }
        if (tableExists(db, "l2_secrets")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'SECRET', secret_ref, entry_ref, purpose, revision, key_id, cipher, NULL
                FROM l2_secrets
                """);
        }
        if (tableExists(db, "l2_adapter_state")) {
            db.tx(c -> {
                if (db.update("""
                    INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,payload)
                    VALUES('MIGRATION','legacy_adapter_state_v1','','',1,'{}')
                    """) == 1) {
                    // Previous releases wrote the v3 relay marker after importing adapter state.
                    db.update("""
                        INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                        SELECT 'ADAPTER_ST', entry_ref, generation || char(0) || adapter_version, key, revision, updated_at, value, NULL
                        FROM l2_adapter_state WHERE NOT EXISTS (
                            SELECT 1 FROM l2_kv_store WHERE kind='MIGRATION' AND k1='rotate_managed_relay_v3' AND k2='' AND k3='')
                        """);
                }
                return null;
            });
        }
        if (tableExists(db, "l2_authorization_basis")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'AUTH_BASIS', operation_ref, '', '', 0, NULL, basis_json, NULL
                FROM l2_authorization_basis
                """);
        }
        if (tableExists(db, "l2_scope_bindings")) {
            ensureColumn(db, "l2_scope_bindings", "session_workspace_ref", "TEXT");
            db.query("SELECT tenant_ref, workspace_ref, scope_ref, target_ref, revision, updated_by, session_workspace_ref FROM l2_scope_bindings",
                rs -> {
                    var payload = com.netlivecowork.channel.contract.json.Json.obj().put("updatedBy", rs.getString(6));
                    if (rs.getString(7) != null) payload.put("sessionWorkspaceRef", rs.getString(7));
                    db.update("""
                        INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                        VALUES('SCOPE_BIND', ?, ?, '', ?, ?, ?, NULL)
                        """, rs.getString(1) + "\u0000" + rs.getString(2), rs.getString(3),
                        rs.getLong(5), rs.getString(4), com.netlivecowork.channel.contract.json.Json.write(payload));
                    return null;
                });
        }
        if (tableExists(db, "l2_navigation_catalog")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'NAV_CAT', target_ref, '', '', 0, workspace_ref, summary_json, NULL
                FROM l2_navigation_catalog
                """);
        }
        if (tableExists(db, "l2_navigation_lists")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'NAV_LIST', scope_ref, kind, '', 0, NULL, items_json, NULL
                FROM l2_navigation_lists
                """);
        }
        if (tableExists(db, "l2_creation_workspaces")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'NAV_WS', tenant || char(0) || deployment || char(0) || principal, ref, '', 0, NULL, label, NULL
                FROM l2_creation_workspaces
                """);
        }
        if (tableExists(db, "device_registration_authorizations")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'DEV_AUTH', request_id, '', '', 0, service_ref, device_ref, NULL
                FROM device_registration_authorizations
                """);
        }
        if (tableExists(db, "l2_inbox_issued")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'INBOX_ISS', consumer, delivery_id, '', 0, NULL, NULL, NULL
                FROM l2_inbox_issued
                """);
        }
        if (tableExists(db, "l2_inbox_reads")) {
            db.update("""
                INSERT OR IGNORE INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                SELECT 'INBOX_READ', mailbox, delivery_id, '', 0, NULL, read_at, NULL
                FROM l2_inbox_reads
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
