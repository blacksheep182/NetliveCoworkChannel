package com.netlivecowork.channel.l2.store;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.FileMetadata;
import com.netlivecowork.channel.contract.TargetSummary;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Ids;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/** 身份映射、协作范围、范围绑定、逻辑目标、目的地、admission 与文件登记。 */
public final class DirectoryRepository {

    private final Db db;
    private final Clock clock;

    public DirectoryRepository(Db db, Clock clock) {
        this.db = db;
        this.clock = clock;
    }

    // ---- identity bindings -----------------------------------------------------------

    public String callerFor(String entryRef, long epoch, String subjectKind, String subjectKey) {
        IdentityBinding binding = identity(entryRef, epoch, subjectKind, subjectKey);
        return binding == null ? null : binding.callerRef();
    }

    /** 身份绑定：内部主体 + 绑定版本。绑定版本进入 scope/destination 标识，换绑后旧标识自然失效。 */
    public record IdentityBinding(String callerRef, long revision) {
    }

    public IdentityBinding identity(String entryRef, long epoch, String subjectKind, String subjectKey) {
        return db.queryOne("""
            SELECT caller_ref, binding_revision FROM l2_identity_bindings
            WHERE entry_ref=? AND account_binding_epoch=? AND external_subject_kind=? AND external_subject_key=?
            """, rs -> new IdentityBinding(Db.str(rs, "caller_ref"), rs.getLong("binding_revision")),
            entryRef, epoch, subjectKind, subjectKey);
    }

    /**
     * 幂等绑定：同一身份绑到同一 caller 不升版本；并发重复绑定也只产生一个版本（SM07 §9.3）。
     * 条件 UPDATE 在数据库层判重，避免先读后写的竞态。
     */
    public long bindIdentity(String entryRef, long epoch, String subjectKind, String subjectKey,
                             String callerRef) {
        return db.tx(connection -> upsertBinding(entryRef, epoch, subjectKind, subjectKey, callerRef));
    }

    public void bindIdentityIfUnclaimed(String entryRef, long epoch, String subjectKind, String subjectKey, String callerRef) {
        db.tx(c -> {
            db.update("""
                INSERT INTO l2_identity_bindings(entry_ref,account_binding_epoch,external_subject_kind,
                   external_subject_key,caller_ref,binding_revision,created_at) VALUES(?,?,?,?,?,1,?)
                ON CONFLICT(entry_ref,account_binding_epoch,external_subject_kind,external_subject_key) DO NOTHING
                """, entryRef, epoch, subjectKind, subjectKey, callerRef, clock.instant().toString());
            if (!callerRef.equals(callerFor(entryRef, epoch, subjectKind, subjectKey))) {
                throw new ChannelContractException(ChannelErrorCode.IDENTITY_UNBOUND, "WeLink account belongs to another principal");
            }
            return null;
        });
    }

    private long upsertBinding(String entryRef, long epoch, String subjectKind, String subjectKey,
                               String callerRef) {
        db.update("""
            INSERT INTO l2_identity_bindings(entry_ref, account_binding_epoch, external_subject_kind,
              external_subject_key, caller_ref, binding_revision, created_at) VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(entry_ref, account_binding_epoch, external_subject_kind, external_subject_key)
            DO UPDATE SET caller_ref=excluded.caller_ref,
              binding_revision=l2_identity_bindings.binding_revision+1
            WHERE l2_identity_bindings.caller_ref <> excluded.caller_ref
            """,
            entryRef, epoch, subjectKind, subjectKey, callerRef, 1L, clock.instant().toString());
        IdentityBinding current = identity(entryRef, epoch, subjectKind, subjectKey);
        return current == null ? 1L : current.revision();
    }

    /**
     * 原子换绑：撤销原绑定的工作与提升绑定版本在同一事务内提交（SM07 §9.3 的失效屏障）。
     * 任一失败整体回滚，不会出现“目的地已失效但绑定还是旧 caller”的可写窗口。
     */
    public long rebindIdentity(String entryRef, long epoch, String subjectKind, String subjectKey,
                               String callerRef) {
        return db.tx(connection -> {
            IdentityBinding existing = identity(entryRef, epoch, subjectKind, subjectKey);
            if (existing != null && !existing.callerRef().equals(callerRef)) {
                revokeWorkForBinding(entryRef, subjectKind, subjectKey, existing.callerRef());
            }
            return upsertBinding(entryRef, epoch, subjectKind, subjectKey, callerRef);
        });
    }

    /**
     * 换绑后使原绑定的工作失效：只影响该绑定自身的个人目的地与范围绑定，不按 caller 批量撤销，
     * 也不影响共享 scope/destination（SM07 §9.3）。必须在调用方事务内执行。
     */
    private void revokeWorkForBinding(String entryRef, String subjectKind, String subjectKey, String priorCallerRef) {
        String now = clock.instant().toString();
        db.update("""
            UPDATE l2_destinations SET destination_revision=destination_revision+1, updated_at=?
            WHERE entry_ref=? AND identity_subject_kind=? AND identity_subject_key=? AND caller_ref IS NOT NULL
            """, now, entryRef, subjectKind, subjectKey);
        db.update("""
            DELETE FROM l2_kv_store
            WHERE kind='SCOPE_BIND' AND k2 IN (SELECT scope_ref FROM l2_scopes
              WHERE entry_ref=? AND identity_subject_kind=? AND identity_subject_key=? AND shared=0)
            """, entryRef, subjectKind, subjectKey);
        if (priorCallerRef != null && !priorCallerRef.isBlank()) {
            db.update("DELETE FROM l2_kv_store WHERE kind='RECENT_NOTICES' AND k1=? AND k2=? AND k3=''",
                entryRef, priorCallerRef);
        }
    }

    /** 换绑账号或身份绑定代次后，旧代次映射全部失效（INV-12、INV-55）。 */
    public void purgeIdentitiesBelowEpoch(String entryRef, long keepEpoch) {
        db.update("DELETE FROM l2_identity_bindings WHERE entry_ref=? AND account_binding_epoch<?",
            entryRef, keepEpoch);
    }

    // ---- scopes ----------------------------------------------------------------------

    public record ScopeRow(String tenantRef, String workspaceRef, String scopeRef, String entryRef,
                           long accountBindingEpoch, String callerRef, String identitySubjectKind,
                           String identitySubjectKey, String namespace, String externalKey,
                           String audience, boolean shared) {
    }

    public void ensureScope(ScopeRow scope) {
        db.update("""
            INSERT INTO l2_scopes(tenant_ref, workspace_ref, scope_ref, entry_ref, account_binding_epoch,
              caller_ref, identity_subject_kind, identity_subject_key, namespace, external_key, audience,
              shared, created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(tenant_ref, workspace_ref, scope_ref) DO UPDATE SET audience=excluded.audience,
              shared=excluded.shared, caller_ref=COALESCE(excluded.caller_ref, l2_scopes.caller_ref),
              identity_subject_kind=COALESCE(excluded.identity_subject_kind, l2_scopes.identity_subject_kind),
              identity_subject_key=COALESCE(excluded.identity_subject_key, l2_scopes.identity_subject_key)
            """,
            scope.tenantRef(), scope.workspaceRef(), scope.scopeRef(), scope.entryRef(),
            scope.accountBindingEpoch(), scope.callerRef(), scope.identitySubjectKind(),
            scope.identitySubjectKey(), scope.namespace(), scope.externalKey(), scope.audience(),
            scope.shared(), clock.instant().toString());
    }

    public ScopeRow scope(String tenantRef, String workspaceRef, String scopeRef) {
        return db.queryOne("""
            SELECT * FROM l2_scopes WHERE tenant_ref=? AND workspace_ref=? AND scope_ref=?
            """, rs -> new ScopeRow(Db.str(rs, "tenant_ref"), Db.str(rs, "workspace_ref"),
            Db.str(rs, "scope_ref"), Db.str(rs, "entry_ref"), rs.getLong("account_binding_epoch"),
            Db.str(rs, "caller_ref"), Db.str(rs, "identity_subject_kind"),
            Db.str(rs, "identity_subject_key"), Db.str(rs, "namespace"), Db.str(rs, "external_key"),
            Db.str(rs, "audience"), Db.bool(rs, "shared")), tenantRef, workspaceRef, scopeRef);
    }

    // ---- scope bindings --------------------------------------------------------------

    public record BindingRow(String tenantRef, String workspaceRef, String scopeRef, String targetRef,
                             long revision, String updatedBy, String sessionWorkspaceRef) {
        public BindingRow { targetRef = targetRef == null || targetRef.isBlank() ? null : targetRef; }
    }

    public BindingRow binding(String tenantRef, String workspaceRef, String scopeRef) {
        return db.queryOne("""
            SELECT num_val, meta, payload FROM l2_kv_store WHERE kind='SCOPE_BIND' AND k1=? AND k2=? AND k3=''
            """, rs -> {
            var n = Json.read(Db.str(rs, "payload"));
            return new BindingRow(tenantRef, workspaceRef, scopeRef, Db.str(rs, "meta"), rs.getLong("num_val"),
                n.path("updatedBy").asText(null), n.path("sessionWorkspaceRef").isTextual() ? n.path("sessionWorkspaceRef").asText() : null);
        }, db.storageKey(tenantRef + "\u0000" + workspaceRef), scopeRef);
    }

    /** 原子替换绑定：版本不符返回 false，由调用方返回 BINDING_CONFLICT。 */
    public boolean compareAndSetBinding(String tenantRef, String workspaceRef, String scopeRef,
                                        String targetRef, long expectedRevision, String updatedBy) {
        BindingRow current = binding(tenantRef,workspaceRef,scopeRef);
        return compareAndSetSelection(tenantRef,workspaceRef,scopeRef,current==null?null:current.sessionWorkspaceRef(),targetRef,expectedRevision,updatedBy);
    }

    public boolean compareAndSetSelection(String tenantRef, String workspaceRef, String scopeRef,
            String sessionWorkspaceRef, String targetRef, long expectedRevision, String updatedBy) {
        String k1 = db.storageKey(tenantRef + "\u0000" + workspaceRef);
        return db.tx(connection -> {
            BindingRow existing = binding(tenantRef, workspaceRef, scopeRef);
            var payload = Json.obj().put("updatedBy", updatedBy);
            if (sessionWorkspaceRef != null) payload.put("sessionWorkspaceRef", sessionWorkspaceRef);
            String json = Json.write(payload);
            if (existing == null) {
                if (expectedRevision != 0) {
                    return false;
                }
                db.update("""
                    INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                    VALUES('SCOPE_BIND', ?, ?, '', 1, ?, ?, NULL)
                    """, k1, scopeRef, targetRef == null ? "" : targetRef, json);
                return true;
            }
            if (existing.revision() != expectedRevision) {
                return false;
            }
            int rows = db.update("""
                UPDATE l2_kv_store SET meta=?, num_val=num_val+1, payload=?
                WHERE kind='SCOPE_BIND' AND k1=? AND k2=? AND k3='' AND num_val=?
                """, targetRef == null ? "" : targetRef, json, k1, scopeRef, expectedRevision);
            return rows == 1;
        });
    }

    public List<String> navigationList(String scope, String kind) {
        return readStringList("NAV_LIST", scope, kind);
    }

    public void rememberNavigationList(String scope, String kind, List<String> refs) {
        writeStringList("NAV_LIST", scope, kind, refs);
    }

    public List<String> recentNotices(String entryRef, String callerRef) {
        if (entryRef == null || entryRef.isBlank() || callerRef == null || callerRef.isBlank()) {
            return List.of();
        }
        return readStringList("RECENT_NOTICES", entryRef, callerRef);
    }

    public void rememberRecentNotice(String entryRef, String callerRef, String targetRef) {
        if (entryRef == null || entryRef.isBlank() || callerRef == null || callerRef.isBlank()
                || targetRef == null || targetRef.isBlank()) {
            return;
        }
        var updated = new java.util.ArrayList<String>();
        updated.add(targetRef);
        for (String existing : recentNotices(entryRef, callerRef)) {
            if (!targetRef.equals(existing) && updated.size() < 5) {
                updated.add(existing);
            }
        }
        writeStringList("RECENT_NOTICES", entryRef, callerRef, updated);
    }

    private List<String> readStringList(String kind, String k1, String k2) {
        String json = db.queryOne("SELECT payload FROM l2_kv_store WHERE kind=? AND k1=? AND k2=? AND k3=''",
            r -> r.getString(1), kind, k1, k2);
        if (json == null) return List.of();
        var result = new java.util.ArrayList<String>();
        for (var value : Json.read(json)) {
            if (value.isTextual() && !value.asText().isBlank()) result.add(value.asText());
        }
        return List.copyOf(result);
    }

    private void writeStringList(String kind, String k1, String k2, List<String> values) {
        db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES(?,?,?,'',0,NULL,?,NULL)
            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET payload=excluded.payload
            """, kind, k1, k2, Json.write(Json.mapper().valueToTree(values)));
    }

    // ---- execution targets -----------------------------------------------------------

    public record TargetRow(String targetRef, String tenantRef, String workspaceRef, String agentRef,
                            String label, List<String> capabilities, TargetSummary.Availability availability,
                            String resourceRef, long bindingRevision) {

        public TargetSummary summary() {
            return new TargetSummary(targetRef, agentRef, label, capabilities, availability);
        }
    }

    public void upsertTarget(TargetRow row) {
        db.update("""
            INSERT INTO l2_targets(target_ref, tenant_ref, workspace_ref, agent_ref, label, capabilities,
              availability, resource_ref, binding_revision, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(target_ref) DO UPDATE SET agent_ref=excluded.agent_ref, label=excluded.label,
              capabilities=excluded.capabilities, availability=excluded.availability,
              resource_ref=excluded.resource_ref, binding_revision=excluded.binding_revision,
              updated_at=excluded.updated_at
            """,
            row.targetRef(), row.tenantRef(), row.workspaceRef(), row.agentRef(), row.label(),
            Json.write(Json.mapper().valueToTree(row.capabilities())), row.availability().name(),
            row.resourceRef(), row.bindingRevision(), clock.instant().toString());
    }

    public TargetRow target(String targetRef) {
        return db.queryOne("SELECT * FROM l2_targets WHERE target_ref=?", this::mapTarget, targetRef);
    }

    public List<TargetRow> targets(String tenantRef, String workspaceRef) {
        return db.query("SELECT * FROM l2_targets WHERE tenant_ref=? AND workspace_ref=? ORDER BY label",
            this::mapTarget, tenantRef, workspaceRef);
    }

    private TargetRow mapTarget(java.sql.ResultSet rs) throws java.sql.SQLException {
        List<String> capabilities = new ArrayList<>();
        for (JsonNode item : Json.read(Db.str(rs, "capabilities"))) {
            capabilities.add(item.asText());
        }
        return new TargetRow(Db.str(rs, "target_ref"), Db.str(rs, "tenant_ref"), Db.str(rs, "workspace_ref"),
            Db.str(rs, "agent_ref"), Db.str(rs, "label"), capabilities,
            TargetSummary.Availability.valueOf(Db.str(rs, "availability")), Db.str(rs, "resource_ref"),
            rs.getLong("binding_revision"));
    }

    // ---- destinations ----------------------------------------------------------------

    /** 归属事实由 L3 验证登记后写入内部视图（v2.11 §2.4），不进入公开 TargetSummary。 */
    public void setTargetOwner(String targetRef, String ownerPrincipalRef) {
        db.update("UPDATE l2_targets SET owner_principal_ref=?, authority_generation=authority_generation+1, evidence_valid_until=NULL WHERE target_ref=?", ownerPrincipalRef,
            targetRef);
    }

    /** 后端核验后的归属证据：版本、资源代次与当前记录（applyOwnership 的比较基线）。 */
    public record OwnershipEvidence(String tenantRef, String workspaceRef, String ownerPrincipalRef,
                                    long resourceEpoch, long evidenceRevision, Instant evidenceValidUntil) {
    }

    public OwnershipEvidence ownershipEvidence(String targetRef) {
        return db.queryOne("""
            SELECT tenant_ref, workspace_ref, owner_principal_ref, resource_epoch, evidence_revision,
              evidence_valid_until FROM l2_targets WHERE target_ref=?
            """, rs -> new OwnershipEvidence(Db.str(rs, "tenant_ref"), Db.str(rs, "workspace_ref"),
            Db.str(rs, "owner_principal_ref"), rs.getLong("resource_epoch"), rs.getLong("evidence_revision"),
            Db.str(rs, "evidence_valid_until") == null ? null : Instant.parse(Db.str(rs, "evidence_valid_until"))),
            targetRef);
    }

    /**
     * 应用后端核验的归属事实（v2.11 §2.6、SM07 §9.5）：revision 单调，旧事实不回滚；
     * 版本前进或归属/代次变化时抬 authority_generation 并清空委派依据，旧 Grant 与在途工作失效
     * （owner A→B→A 同样失效，不能只比较最终 owner 字符串）；同版本同归属的普通刷新只延长
     * 证据有效期，不误撤现有授权。
     *
     * @return 本次是否写入；事实落后于当前记录或目标不在本资源域时返回 false
     */
    public boolean applyOwnership(String targetRef, String tenantRef, String workspaceRef,
                                  String ownerPrincipalRef, long resourceEpoch, long revision,
                                  Instant validUntil) {
        return db.tx(connection -> {
            OwnershipEvidence current = ownershipEvidence(targetRef);
            if (current == null || !java.util.Objects.equals(current.tenantRef(), tenantRef)
                || !java.util.Objects.equals(current.workspaceRef(), workspaceRef)) {
                return false;
            }
            if (revision < current.evidenceRevision()) {
                return false;
            }
            boolean sameBasis = revision == current.evidenceRevision()
                && java.util.Objects.equals(ownerPrincipalRef, current.ownerPrincipalRef())
                && resourceEpoch == current.resourceEpoch();
            if (sameBasis) {
                // 纯刷新：只在新的有效期更晚时延长，缓存不回退也不自行续权。
                if (current.evidenceValidUntil() == null || validUntil.isAfter(current.evidenceValidUntil())) {
                    db.update("UPDATE l2_targets SET evidence_valid_until=? WHERE target_ref=?",
                        validUntil.toString(), targetRef);
                    return true;
                }
                return false;
            }
            db.update("""
                UPDATE l2_targets SET owner_principal_ref=?, resource_epoch=?, evidence_revision=?,
                  evidence_valid_until=?, authority_generation=authority_generation+1
                WHERE target_ref=?
                """, ownerPrincipalRef, resourceEpoch, revision, validUntil.toString(), targetRef);
            return true;
        });
    }

    /** 是否存在到期前需要重取归属事实的目标（含手动交接后缺有效期的记录）。 */
    public boolean ownershipRefreshDue(String tenantRef, String workspaceRef, Instant horizon) {
        Integer due = db.queryOne("""
            SELECT 1 FROM l2_targets WHERE tenant_ref=? AND workspace_ref=?
              AND (owner_principal_ref IS NULL OR evidence_valid_until IS NULL OR evidence_valid_until<?) LIMIT 1
            """, rs -> rs.getInt(1), tenantRef, workspaceRef, horizon.toString());
        return due != null;
    }

    /**
     * 后台定向保活范围（v2.32）：仅返回尚未建立首次归属的目标（owner_principal_ref IS NULL），
     * 以及存在未结束任务或活跃订阅且临期/过期的目标；闲置历史目标不进入全局轮询。
     */
    public List<String> activeDueOwnershipTargets(String tenantRef, String workspaceRef, Instant horizon) {
        return db.query("""
            SELECT t.target_ref FROM l2_targets t
            WHERE t.tenant_ref=? AND t.workspace_ref=?
              AND (
                t.owner_principal_ref IS NULL
                OR (
                  (t.evidence_valid_until IS NULL OR t.evidence_valid_until < ?)
                  AND (
                    EXISTS (
                      SELECT 1 FROM l2_channel_subscriptions s
                      WHERE s.target_ref = t.target_ref AND s.state = 'ACTIVE'
                    )
                    OR EXISTS (
                      SELECT 1 FROM l2_tasks tk
                      WHERE tk.target_ref = t.target_ref
                        AND tk.tenant_ref = t.tenant_ref
                        AND tk.workspace_ref = t.workspace_ref
                        AND tk.status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
                    )
                  )
                )
              )
            ORDER BY t.target_ref
            """, rs -> Db.str(rs, "target_ref"), tenantRef, workspaceRef, horizon.toString());
    }

    /** 仅查找已明确归属指定主体的目标集合（供未配置 ACCESS 时的按需刷新，不跨用户捞取未核实目标）。 */
    public List<String> targetRefsForOwner(String tenantRef, String workspaceRef, String ownerPrincipalRef) {
        return db.query("""
            SELECT target_ref FROM l2_targets
            WHERE tenant_ref=? AND workspace_ref=? AND owner_principal_ref=?
            ORDER BY target_ref
            """, rs -> Db.str(rs, "target_ref"), tenantRef, workspaceRef, ownerPrincipalRef);
    }

    public String targetOwner(String targetRef) {
        return db.queryOne("SELECT owner_principal_ref FROM l2_targets WHERE target_ref=?",
            rs -> Db.str(rs, "owner_principal_ref"), targetRef);
    }

    public record DestinationRow(String destinationRef, String tenantRef, String workspaceRef, String entryRef,
                                 long accountBindingEpoch, String callerRef, String identitySubjectKind,
                                 String identitySubjectKey, String audience, long destinationRevision,
                                 JsonNode protocolData) {
    }

    public void upsertDestination(DestinationRow row) {
        db.update("""
            INSERT INTO l2_destinations(destination_ref, tenant_ref, workspace_ref, entry_ref,
              account_binding_epoch, caller_ref, identity_subject_kind, identity_subject_key, audience,
              destination_revision, protocol_data, created_at, updated_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(destination_ref) DO UPDATE SET audience=excluded.audience,
              destination_revision=excluded.destination_revision, protocol_data=excluded.protocol_data,
              caller_ref=COALESCE(excluded.caller_ref, l2_destinations.caller_ref),
              identity_subject_kind=COALESCE(excluded.identity_subject_kind,
                l2_destinations.identity_subject_kind),
              identity_subject_key=COALESCE(excluded.identity_subject_key, l2_destinations.identity_subject_key),
              updated_at=excluded.updated_at
            """,
            row.destinationRef(), row.tenantRef(), row.workspaceRef(), row.entryRef(),
            row.accountBindingEpoch(), row.callerRef(), row.identitySubjectKind(),
            row.identitySubjectKey(), row.audience(), row.destinationRevision(),
            Json.write(row.protocolData()), clock.instant().toString(), clock.instant().toString());
    }

    /**
     * 管理端登记/更新目的地：版本单调递增，已有记录必须带 expectedRevision；
     * 绝不把版本重置为 1，否则旧积压会重新通过版本检查（INV-13）。
     *
     * @param expectedRevision 已有记录必须匹配的当前版本；新记录传 0
     * @return 写入后的目的地版本
     */
    public long registerDestination(String destinationRef, String tenantRef, String workspaceRef,
                                    String entryRef, long accountBindingEpoch, String audience,
                                    JsonNode protocolData, long expectedRevision) {
        return db.tx(connection -> {
            DestinationRow existing = destination(destinationRef);
            if (existing == null) {
                if (expectedRevision != 0) {
                    throw new ChannelContractException(ChannelErrorCode.REQUEST_NOT_FOUND,
                        "destination does not exist; register it with expectedRevision=0");
                }
                upsertDestination(new DestinationRow(destinationRef, tenantRef, workspaceRef, entryRef,
                    accountBindingEpoch, null, null, null, audience, 1L, protocolData));
                return 1L;
            }
            if (expectedRevision != existing.destinationRevision()) {
                throw new ChannelContractException(ChannelErrorCode.BINDING_CONFLICT,
                    "destination revision does not match; re-read before updating");
            }
            long next = existing.destinationRevision() + 1;
            upsertDestination(new DestinationRow(destinationRef, tenantRef, workspaceRef, entryRef,
                accountBindingEpoch, existing.callerRef(), existing.identitySubjectKind(),
                existing.identitySubjectKey(), audience, next, protocolData));
            return next;
        });
    }

    public DestinationRow destination(String destinationRef) {
        return db.queryOne("SELECT * FROM l2_destinations WHERE destination_ref=?", rs -> new DestinationRow(
            Db.str(rs, "destination_ref"), Db.str(rs, "tenant_ref"), Db.str(rs, "workspace_ref"),
            Db.str(rs, "entry_ref"), rs.getLong("account_binding_epoch"), Db.str(rs, "caller_ref"),
            Db.str(rs, "identity_subject_kind"), Db.str(rs, "identity_subject_key"),
            Db.str(rs, "audience"), rs.getLong("destination_revision"),
            Json.read(Db.str(rs, "protocol_data"))), destinationRef);
    }

    /** 查找同一入口、同一绑定纪元、同一归属人最近一次含真实 toolSessionId 的个人单聊目的地（供主动推送复用）。 */
    public DestinationRow latestPersonalDestinationWithToolSession(String entryRef, long accountBindingEpoch,
                                                                   String callerRef) {
        if (entryRef == null || callerRef == null || callerRef.isBlank()) {
            return null;
        }
        List<DestinationRow> rows = db.query("""
            SELECT * FROM l2_destinations
            WHERE entry_ref=? AND account_binding_epoch=? AND caller_ref=? AND audience='PERSONAL'
            ORDER BY updated_at DESC
            """, rs -> new DestinationRow(
            Db.str(rs, "destination_ref"), Db.str(rs, "tenant_ref"), Db.str(rs, "workspace_ref"),
            Db.str(rs, "entry_ref"), rs.getLong("account_binding_epoch"), Db.str(rs, "caller_ref"),
            Db.str(rs, "identity_subject_kind"), Db.str(rs, "identity_subject_key"),
            Db.str(rs, "audience"), rs.getLong("destination_revision"),
            Json.read(Db.str(rs, "protocol_data"))), entryRef, accountBindingEpoch, callerRef);
        for (DestinationRow row : rows) {
            if (row.protocolData() != null && !row.protocolData().path("toolSessionId").asText("").isBlank()) {
                return row;
            }
        }
        return null;
    }

    /** 受众或身份绑定变化使旧版本失效；旧积压不转发给新身份（INV-13）。 */
    public long bumpDestinationRevision(String destinationRef, String audience, JsonNode protocolData) {
        return db.tx(connection -> {
            DestinationRow existing = destination(destinationRef);
            if (existing == null) {
                return 0L;
            }
            long next = existing.destinationRevision() + 1;
            upsertDestination(new DestinationRow(existing.destinationRef(), existing.tenantRef(),
                existing.workspaceRef(), existing.entryRef(), existing.accountBindingEpoch(),
                existing.callerRef(), existing.identitySubjectKind(), existing.identitySubjectKey(),
                audience == null ? existing.audience() : audience, next,
                protocolData == null ? existing.protocolData() : protocolData));
            return next;
        });
    }

    // ---- admissions ------------------------------------------------------------------

    public record AdmissionRow(String admissionRef, String entryRef, String callerRef, String scopeRef,
                               String replyTargetRef, String externalAccountKey, Instant expiresAt,
                               String identitySubjectKind, String identitySubjectKey,
                               long identityBindingRevision, long identityAccountBindingEpoch) {
    }

    public void saveAdmission(AdmissionRow row) {
        db.update("""
            INSERT INTO l2_admissions(admission_ref, entry_ref, caller_ref, scope_ref, reply_target_ref,
              external_account_key, expires_at, identity_subject_kind, identity_subject_key,
              identity_binding_revision, identity_account_binding_epoch, created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            row.admissionRef(), row.entryRef(), row.callerRef(), row.scopeRef(), row.replyTargetRef(),
            row.externalAccountKey(), row.expiresAt().toString(), row.identitySubjectKind(),
            row.identitySubjectKey(), row.identityBindingRevision(), row.identityAccountBindingEpoch(),
            clock.instant().toString());
    }

    public AdmissionRow admission(String admissionRef) {
        return db.queryOne("SELECT * FROM l2_admissions WHERE admission_ref=?", rs -> new AdmissionRow(
            Db.str(rs, "admission_ref"), Db.str(rs, "entry_ref"), Db.str(rs, "caller_ref"),
            Db.str(rs, "scope_ref"), Db.str(rs, "reply_target_ref"), Db.str(rs, "external_account_key"),
            Instant.parse(Db.str(rs, "expires_at")), Db.str(rs, "identity_subject_kind"),
            Db.str(rs, "identity_subject_key"), rs.getLong("identity_binding_revision"),
            rs.getLong("identity_account_binding_epoch")), admissionRef);
    }

    public void purgeExpiredAdmissions(Instant now) {
        db.tx(c -> {
            db.update("""
                DELETE FROM l2_welink_group_runs WHERE operation_ref IS NULL
                  AND admission_ref IN (SELECT admission_ref FROM l2_admissions WHERE expires_at<?)
                """, now.toString());
            db.update("DELETE FROM l2_admissions WHERE expires_at<?", now.toString());
            return null;
        });
    }

    // ---- files -----------------------------------------------------------------------

    public record FileRow(String fileRef, String tenantRef, String workspaceRef, String targetRef,
                          String backendFileId, FileMetadata metadata, String state) {
    }

    /** 同一后端文件在同一目标内保持稳定 fileRef；新内容产生新 fileRef（INV-46）。 */
    public String ensureFile(String tenantRef, String workspaceRef, String targetRef, String backendFileId,
                             FileMetadata metadata) {
        return db.tx(connection -> {
            String existing = db.queryOne("""
                SELECT file_ref FROM l2_files WHERE target_ref IS NOT DISTINCT FROM ? AND backend_file_id=?
                """, rs -> Db.str(rs, "file_ref"), targetRef, backendFileId);
            if (existing != null) {
                return existing;
            }
            String fileRef = Ids.next("file");
            db.update("""
                INSERT INTO l2_files(file_ref, tenant_ref, workspace_ref, target_ref, backend_file_id,
                  metadata, state, created_at) VALUES(?,?,?,?,?,?,?,?)
                """, fileRef, tenantRef, workspaceRef, targetRef, backendFileId,
                Json.write(com.netlivecowork.channel.contract.json.ContentJson.encode(metadata)),
                "AVAILABLE", clock.instant().toString());
            return fileRef;
        });
    }

    public FileRow file(String fileRef) {
        return db.queryOne("SELECT * FROM l2_files WHERE file_ref=?", rs -> new FileRow(
            Db.str(rs, "file_ref"), Db.str(rs, "tenant_ref"), Db.str(rs, "workspace_ref"),
            Db.str(rs, "target_ref"), Db.str(rs, "backend_file_id"),
            com.netlivecowork.channel.contract.json.ContentJson.decodeMetadata(
                Json.read(Db.str(rs, "metadata"))),
            Db.str(rs, "state")), fileRef);
    }
}
