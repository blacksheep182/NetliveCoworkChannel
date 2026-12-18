package com.netlivecowork.channel.l2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.CommandPacket;
import com.netlivecowork.channel.contract.TargetOwnership;
import com.netlivecowork.channel.contract.TrustedCall;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 只读授权守卫：个人会话授权收敛为「资源归属 ∩ PersonalSessionPolicy ∩ EntryPermissionService」。
 * 操作受理时固化 l2_authorization_basis，派发与投递前复验归属代次与策略版本。
 */
public final class GrantService {

    private static final Logger log = LoggerFactory.getLogger(GrantService.class);
    private static final Duration ON_DEMAND_REFRESH_MARGIN = Duration.ofSeconds(10);
    private static final Duration REFRESH_FAILURE_COOLDOWN = Duration.ofSeconds(2);
    private static final long ON_DEMAND_REFRESH_TIMEOUT_SECONDS = 5L;

    private final Db db;
    private final Clock clock;
    private final BackendAccessPort backend;
    private final PersonalSessionPolicy personalSessions;
    private final EntryPermissionService hostPermissions;
    private final ConcurrentHashMap<String, Instant> refreshCooldownUntil = new ConcurrentHashMap<>();
    private DirectoryRepository directory;
    private HostSubscriptionDeliveries hostSubscriptions;

    public GrantService(Db db, Clock clock) {
        this(db, clock, null);
    }

    public GrantService(Db db, Clock clock, BackendAccessPort backend) {
        this.db = db;
        this.clock = clock;
        this.backend = backend;
        this.personalSessions = new PersonalSessionPolicy(db);
        this.hostPermissions = new EntryPermissionService(db, backend);
    }

    void bindDirectory(DirectoryRepository directory) {
        this.directory = directory;
    }

    void bindHostSubscriptions(HostSubscriptionDeliveries subscriptions) {
        this.hostSubscriptions = subscriptions;
    }

    /**
     * 事务外按目标集合按需刷新归属事实（v2.32）：
     * 未临期/未过期的目标走本地快速路径（0 次跨层调用）；仅对已过期或临期目标调用 L3 核验。
     */
    int refreshOwnershipIfDue(String tenant, String workspace, String principal, Collection<String> targetRefs) {
        if (backend == null || directory == null || targetRefs == null || targetRefs.isEmpty() || db.inTransaction()) {
            return 0;
        }
        String effectivePrincipal = (principal != null && !principal.isBlank()) ? principal : "system:l2-registry";
        Instant checkNow = clock.instant();
        Instant horizon = checkNow.plus(ON_DEMAND_REFRESH_MARGIN);
        List<String> due = new ArrayList<>();
        for (String ref : new LinkedHashSet<>(targetRefs)) {
            if (ref == null || ref.isBlank()) continue;
            String key = cooldownKey(effectivePrincipal, ref);
            Instant cooldown = refreshCooldownUntil.get(key);
            if (cooldown != null) {
                if (cooldown.isAfter(checkNow)) {
                    continue;
                }
                refreshCooldownUntil.remove(key, cooldown);
            }
            DirectoryRepository.OwnershipEvidence ev = directory.ownershipEvidence(ref);
            if (ev == null || !Objects.equals(ev.tenantRef(), tenant) || !Objects.equals(ev.workspaceRef(), workspace)) {
                continue;
            }
            if (ev.ownerPrincipalRef() == null || ev.evidenceValidUntil() == null
                    || !horizon.isBefore(ev.evidenceValidUntil())) {
                due.add(ref);
            }
        }
        if (due.isEmpty()) {
            return 0;
        }
        TrustedCall call = new TrustedCall(tenant, workspace, "l2-on-demand", effectivePrincipal, null, 0,
            checkNow.plusSeconds(30));
        int applied = 0;
        Set<String> verified = new HashSet<>();
        try {
            List<TargetOwnership> facts = backend.targetOwnerships(call, due)
                .toCompletableFuture().get(ON_DEMAND_REFRESH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Instant now = clock.instant();
            if (facts != null) {
                for (TargetOwnership ownership : facts) {
                    if (ownership == null || ownership.ownerPrincipalRef() == null
                            || ownership.ownerPrincipalRef().isBlank() || ownership.validUntil() == null
                            || ownership.revision() < 1 || !ownership.validUntil().isAfter(now)) {
                        continue;
                    }
                    verified.add(ownership.targetRef());
                    refreshCooldownUntil.remove(cooldownKey(effectivePrincipal, ownership.targetRef()));
                    if (directory.applyOwnership(ownership.targetRef(), tenant, workspace,
                            ownership.ownerPrincipalRef(), ownership.resourceEpoch(), ownership.revision(),
                            ownership.validUntil())) {
                        applied++;
                    }
                }
            }
            markRefreshCooldown(effectivePrincipal, due, verified, now);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            markRefreshCooldown(effectivePrincipal, due, verified, clock.instant());
            log.warn("On-demand ownership refresh failed for {} target(s) (principal={}): {}",
                due.size(), effectivePrincipal, e.toString());
        }
        return applied;
    }

    private void markRefreshCooldown(String effectivePrincipal, List<String> due, Set<String> verified, Instant now) {
        if (refreshCooldownUntil.size() > 10_000) {
            refreshCooldownUntil.entrySet().removeIf(entry -> !entry.getValue().isAfter(now));
        }
        Instant until = now.plus(REFRESH_FAILURE_COOLDOWN);
        for (String ref : due) {
            if (!verified.contains(ref)) {
                refreshCooldownUntil.put(cooldownKey(effectivePrincipal, ref), until);
            }
        }
    }

    private static String cooldownKey(String effectivePrincipal, String targetRef) {
        return effectivePrincipal + "\u0000" + targetRef;
    }

    /** 面向导航（/list 等）仅刷新当前调用者已获准或归属其本人的目标，不触碰其他用户或未开放历史会话。 */
    int refreshPersonalTargetsIfDue(String tenant, String workspace, String entryRef, String principal) {
        if (backend == null || directory == null || principal == null || principal.isBlank() || db.inTransaction()) {
            return 0;
        }
        PersonalSessionPolicy.State state = personalSessions.state(tenant, workspace, principal);
        List<String> candidates = state != null ? state.targets()
            : directory.targetRefsForOwner(tenant, workspace, principal);
        if (candidates.isEmpty()) {
            return 0;
        }
        return refreshOwnershipIfDue(tenant, workspace, principal, candidates);
    }

    private record Authority(String tenant, String workspace, String owner, long epoch, long generation,
                             Instant validUntil) {
    }

    private Authority authority(String target) {
        return db.queryOne("""
            SELECT tenant_ref, workspace_ref, owner_principal_ref, resource_epoch, authority_generation,
                   evidence_valid_until
            FROM l2_targets WHERE target_ref=?
            """, rs -> new Authority(
            Db.str(rs, "tenant_ref"),
            Db.str(rs, "workspace_ref"),
            Db.str(rs, "owner_principal_ref"),
            rs.getLong("resource_epoch"),
            rs.getLong("authority_generation"),
            Db.str(rs, "evidence_valid_until") == null ? Instant.EPOCH
                : Instant.parse(Db.str(rs, "evidence_valid_until"))), target);
    }

    private boolean targetValid(String tenant, String workspace, String target, String owner) {
        Authority a = authority(target);
        return a != null && Objects.equals(a.tenant(), tenant)
            && Objects.equals(a.workspace(), workspace) && a.owner() != null
            && (owner == null || a.owner().equals(owner)) && clock.instant().isBefore(a.validUntil());
    }

    boolean sameTargetResource(String tenant, String workspace, String target, String owner, long epoch) {
        var a = authority(target);
        return a != null && a.epoch() == epoch && Objects.equals(a.tenant(), tenant)
            && Objects.equals(a.workspace(), workspace) && owner.equals(a.owner());
    }

    public boolean canAct(String tenant, String workspace, String principal, String target, String action) {
        return canAct(tenant, workspace, null, principal, target, action);
    }

    public boolean canAct(String tenant, String workspace, String entry, String principal, String target,
                          String action) {
        return authorize(tenant, workspace, entry, principal, target) != null;
    }

    boolean canConfigureTarget(String tenant, String workspace, String principal, String target) {
        return authorizeResource(tenant, workspace, principal, target, null) != null;
    }

    EntryPermissionService entryPermissions() {
        return hostPermissions;
    }

    <T> T withEntryPermissions(String entryRef, boolean refresh, Supplier<T> work) {
        return hostPermissions.scoped(entryRef, refresh, work);
    }

    JsonNode currentHostEntry(String entryRef, String target, Long generation, Long targetGeneration) {
        return hostPermissions.check(entryRef, target, null, generation, targetGeneration);
    }

    boolean currentPersonalSession(String tenant, String workspace, String principal, String target,
                                   JsonNode entryGrant) {
        return personalSessions.explicitlyAllows(tenant, workspace, principal, target)
            && personalSessions.generation(tenant, workspace, principal, target)
                == entryGrant.path("channelGeneration").asLong(0);
    }

    boolean legacyWorkspaceAllowed(String tenant, String scope, String principal, String workspace, long generation) {
        return personalSessions.creationRefs(tenant, scope, principal).contains(workspace)
            && personalSessions.creationGeneration(tenant, scope, principal, workspace) == generation;
    }

    private record CreationBinding(String tenant, String scope, String principal, boolean entryScoped) {}

    Long creationPermission(String entry, String workspace, Long generation) {
        if (!hostPermissions.managed(entry)) {
            return null;
        }
        var binding = db.queryOne("""
            SELECT e.tenant_ref, e.workspace_ref, i.caller_ref, m.num_val FROM l2_entries e
            JOIN l2_identity_bindings i ON i.entry_ref=e.entry_ref AND i.account_binding_epoch=e.account_binding_epoch
              AND i.external_subject_kind='USER' AND i.external_subject_key IN ('host-web', 'host-welink')
            LEFT JOIN l2_kv_store m ON m.kind='MANAGED_ENTRY' AND e.channel_policy_ref=('host/' || m.k1 || '/' || m.meta)
            WHERE e.entry_ref=? AND (m.k2 IS NULL OR m.k2=i.caller_ref)
            """, r -> new CreationBinding(r.getString(1), r.getString(2), r.getString(3),
                r.getLong(4) == ManagedEntryService.ENTRY_SCOPED_CREATION), entry);
        if (binding == null) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "The entry has no current personal binding");
        }
        var evidence = hostPermissions.check(entry, null, workspace, generation, null);
        if (!binding.entryScoped() && !legacyWorkspaceAllowed(binding.tenant(), binding.scope(), binding.principal(),
                workspace, evidence.path("channelGeneration").asLong(0))) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "Re-enable creation for this Channel entry");
        }
        return evidence.path("generation").asLong();
    }

    boolean canCreateInWorkspace(String entry, String workspace) {
        try {
            creationPermission(entry, workspace, null);
            return true;
        } catch (ChannelContractException denied) {
            return false;
        }
    }

    void registerCreatedTarget(String entry, String target, String workspace, Long generation) {
        if (generation != null) {
            hostPermissions.created(entry, target, workspace, generation);
        }
    }

    private ObjectNode authorize(String tenant, String workspace, String entry, String principal, String target) {
        return authorize(tenant, workspace, entry, principal, target, null);
    }

    private ObjectNode authorize(String tenant, String workspace, String entry, String principal, String target,
                                 String task) {
        boolean managed = hostPermissions.managed(entry);
        if (principal == null || (managed
            ? !personalSessions.explicitlyAllows(tenant, workspace, principal, target)
            : !personalSessions.allows(tenant, workspace, principal, target))) {
            return null;
        }
        ObjectNode basis = authorizeResource(tenant, workspace, principal, target, task);
        if (basis != null && managed) {
            JsonNode evidence;
            try {
                evidence = hostPermissions.check(entry, target, null, null, null);
            } catch (ChannelContractException denied) {
                if (denied.code() == ChannelErrorCode.PERMISSION_DENIED) {
                    return null;
                }
                throw denied;
            }
            if (personalSessions.generation(tenant, workspace, principal, target)
                != evidence.path("channelGeneration").asLong(0)) {
                return null;
            }
            basis.put("entryRef", entry)
                .put("entryPermissionRef", evidence.path("permissionRef").asText())
                .put("entryPermissionGeneration", evidence.path("generation").asLong())
                .put("entryTargetGeneration", evidence.path("targetGeneration").asLong());
        }
        return basis;
    }

    private ObjectNode authorizeResource(String tenant, String workspace, String principal, String target,
                                         String task) {
        if (principal == null || !targetValid(tenant, workspace, target, principal)) {
            return null;
        }
        Authority a = authority(target);
        ObjectNode basis = Json.obj()
            .put("tenant", tenant)
            .put("workspace", workspace)
            .put("principal", principal)
            .put("owner", principal)
            .put("target", target)
            .put("epoch", a.epoch())
            .put("generation", a.generation())
            .put("issuedAt", clock.instant().toString())
            .put("personalSelectionGeneration", personalSessions.generation(tenant, workspace, principal, target));
        if (task != null) {
            basis.put("task", task);
        }
        return basis;
    }

    void capture(CommandPacket packet) {
        capture(packet, null);
    }

    void capture(CommandPacket packet, String entryRef) {
        ObjectNode basis = authorize(packet.context().tenantRef(), packet.context().workspaceRef(), entryRef,
            packet.actor().principalRef(), packet.context().targetRef(), packet.context().taskRef());
        if (basis == null) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "resource action is not authorized");
        }
        db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('AUTH_BASIS',?,'','',0,NULL,?,NULL)",
            packet.context().operationRef(), Json.write(basis));
    }

    void captureHistory(String operationRef, TrustedCall call, String target) {
        ObjectNode basis = authorize(call.tenantRef(), call.workspaceRef(), call.entryRef(),
            call.principalRef(), target, null);
        if (basis == null) {
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
                "history.read is not authorized for this session");
        }
        db.update("INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('AUTH_BASIS',?,'','',0,NULL,?,NULL)",
            operationRef, Json.write(basis));
    }

    boolean current(String operationRef) {
        if (welinkGroups != null) {
            var group = welinkGroups.operation(operationRef);
            if (group != null) return welinkGroups.current(group);
        }
        String stored = db.queryOne("SELECT payload FROM l2_kv_store WHERE kind='AUTH_BASIS' AND k1=? AND k2='' AND k3=''",
            rs -> rs.getString(1), operationRef);
        if (stored == null) {
            return false;
        }
        JsonNode b = Json.read(stored);
        String target = b.path("target").asText();
        String tenant = b.path("tenant").asText();
        String workspace = b.path("workspace").asText();
        String principal = b.path("principal").asText();
        Authority a = authority(target);
        if (b.has("entryPermissionRef")) {
            if (!personalSessions.explicitlyAllows(tenant, workspace, principal, target)
                || personalSessions.generation(tenant, workspace, principal, target)
                    != b.path("personalSelectionGeneration").asLong(0)) {
                return false;
            }
            try {
                String permissionRef = b.path("entryPermissionRef").asText();
                String entryRef = b.path("entryRef").asText(permissionRef);
                JsonNode evidence = hostPermissions.check(entryRef, target, null,
                    b.path("entryPermissionGeneration").asLong(), b.path("entryTargetGeneration").asLong());
                if (!permissionRef.equals(evidence.path("permissionRef").asText())) {
                    return false;
                }
                if (personalSessions.generation(tenant, workspace, principal, target)
                    != evidence.path("channelGeneration").asLong(0)) {
                    return false;
                }
            } catch (ChannelContractException denied) {
                return false;
            }
        } else if (!personalSessions.allows(tenant, workspace, principal, target)
            || personalSessions.generation(tenant, workspace, principal, target)
                != b.path("personalSelectionGeneration").asLong(0)) {
            return false;
        }
        if (!targetValid(tenant, workspace, target, principal)
            || a.epoch() != b.path("epoch").asLong()
            || a.generation() != b.path("generation").asLong()) {
            return false;
        }
        return b.has("owner") && a.owner().equals(b.path("owner").asText());
    }

    private WelinkGroupAccess welinkGroups;

    void bindWelinkGroups(WelinkGroupAccess groups) {
        this.welinkGroups = groups;
    }

    /** 授权复验与持久领取在同一短事务内竞争撤销。 */
    boolean begin(String operationRef, BooleanSupplier claim) {
        String stored = db.queryOne("SELECT payload FROM l2_kv_store WHERE kind='AUTH_BASIS' AND k1=? AND k2='' AND k3=''",
            rs -> rs.getString(1), operationRef);
        JsonNode basis = stored == null ? Json.obj() : Json.read(stored);
        String entryRef = basis.path("entryRef").asText(basis.path("entryPermissionRef").asText(null));
        try {
            return withEntryPermissions(entryRef, true, () -> db.tx(c -> current(operationRef) && claim.getAsBoolean()));
        } catch (ChannelContractException denied) {
            return false;
        }
    }

    boolean beginDelivery(String delivery, String recipient, String entryRef) {
        try {
            return withEntryPermissions(entryRef, true, () -> {
                if (db.tx(c -> currentReply(delivery, recipient))) {
                    return true;
                }
                if (hostSubscriptions == null || !hostSubscriptions.mayBegin(delivery, recipient)) {
                    return false;
                }
                return db.tx(c -> hostSubscriptions.mayRead(delivery, recipient));
            });
        } catch (ChannelContractException denied) {
            if (hostSubscriptions != null && hostSubscriptions.hasBasis(delivery, recipient)
                && denied.code() == ChannelErrorCode.UNAVAILABLE) {
                throw denied;
            }
            return false;
        }
    }

    boolean beginSharedDelivery(String delivery, String entryRef) {
        try {
            return withEntryPermissions(entryRef, true, () -> db.tx(c -> {
                for (String operation : db.query("""
                    SELECT rr.operation_ref FROM l2_outbox_relations r
                    JOIN l2_reply_relations rr ON rr.relation_id=r.relation_ref
                    WHERE r.delivery_id=? AND r.relation_type='REPLY' AND r.active=1
                      AND rr.status='ACTIVE' AND rr.shared=1
                      AND NOT EXISTS(SELECT 1 FROM l2_welink_group_runs run WHERE run.operation_ref=rr.operation_ref AND run.closed=1)
                    """, rs -> rs.getString(1), delivery)) {
                    if (current(operation)) {
                        return true;
                    }
                }
                return false;
            }));
        } catch (ChannelContractException denied) {
            return false;
        }
    }

    boolean currentDelivery(String delivery, String recipient) {
        return currentReply(delivery, recipient)
            || (hostSubscriptions != null && hostSubscriptions.mayRead(delivery, recipient));
    }

    private boolean currentReply(String delivery, String recipient) {
        for (String operation : db.query("""
            SELECT rr.operation_ref FROM l2_outbox_relations r
            JOIN l2_reply_relations rr ON rr.relation_id=r.relation_ref
            WHERE r.delivery_id=? AND r.relation_type='REPLY' AND r.active=1
              AND rr.authorized_by=? AND rr.status='ACTIVE' AND rr.shared=0
            """, rs -> rs.getString(1), delivery, recipient)) {
            if (current(operation)) {
                return true;
            }
        }
        return false;
    }
}
