package com.netlivecowork.channel.l2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/** L2 retains the reference and resolves it through L3 when it authorizes work. */
final class EntryPermissionService {
    record Reference(String serviceRef, String permissionRef) {
        String stored() { return "host/" + serviceRef + "/" + permissionRef; }
    }
    private record Binding(String policy, boolean enabled) {}
    private record Scope(String entryRef, Reference authority, JsonNode snapshot) {}

    private final Db db;
    private final BackendAccessPort backend;
    private final ThreadLocal<Scope> operation = new ThreadLocal<>();

    EntryPermissionService(Db db, BackendAccessPort backend) {
        this.db = db;
        this.backend = backend;
    }

    static Reference reference(String serviceRef, String permissionRef) {
        if (!serviceRef.matches("[A-Za-z0-9._~-]{1,128}") || !permissionRef.matches("ep-[a-f0-9]{32}"))
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Invalid entry permission reference");
        return new Reference(serviceRef, permissionRef);
    }

    private Binding binding(String entryRef) {
        if (entryRef == null) return null;
        return db.queryOne("""
            SELECT channel_policy_ref, enabled FROM l2_entries
            WHERE entry_ref=? AND channel_policy_ref LIKE 'host/%'
            """, row -> new Binding(row.getString(1), row.getBoolean(2)), entryRef);
    }

    boolean managed(String entryRef) {
        Scope scope = operation.get();
        return (scope != null && scope.entryRef().equals(entryRef)) || binding(entryRef) != null;
    }

    private Reference reference(Binding binding) {
        if (binding != null && binding.enabled()) {
            String[] fields = binding.policy().split("/", -1);
            if (fields.length == 3 && fields[0].equals("host"))
                return reference(fields[1], fields[2]);
        }
        throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The entry permission reference is unavailable");
    }

    JsonNode check(String entryRef, String target, String workspace, Long generation, Long targetGeneration) {
        Scope scope = operation.get();
        if (scope != null && scope.entryRef().equals(entryRef)) {
            JsonNode snapshot = scope.snapshot();
            long grantedGeneration = snapshot.path("generation").asLong();
            JsonNode targetEvidence = target == null ? null : snapshot.path("targets").path(target);
            long grantedTargetGeneration = targetEvidence == null ? 0 : targetEvidence.asLong();
            boolean workspaceGranted = workspace == null;
            if (!workspaceGranted)
                for (JsonNode candidate : snapshot.path("workspaces"))
                    if (workspace.equals(candidate.asText())) { workspaceGranted = true; break; }
            if ((generation != null && generation != grantedGeneration)
                    || (targetEvidence != null && !targetEvidence.isIntegralNumber())
                    || (targetGeneration != null && targetGeneration != grantedTargetGeneration) || !workspaceGranted)
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The CoWork entry does not authorize this resource");
            return Json.obj().put("permissionRef", scope.authority().permissionRef()).put("generation", grantedGeneration)
                .put("targetGeneration", grantedTargetGeneration)
                .put("channelGeneration", snapshot.path("channelGenerations")
                    .path(workspace == null ? target : "workspace:" + workspace).asLong(0));
        }
        Reference authority = reference(binding(entryRef));
        JsonNode local = localSnapshot(authority.permissionRef());
        if (local != null) {
            return checkSnapshot(authority, local, target, workspace, generation, targetGeneration);
        }
        if (db.inTransaction())
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "The entry requires an authenticated operation scope");
        var body = Json.obj();
        if (target != null) body.put("targetRef", target);
        if (workspace != null) body.put("workspaceRef", workspace);
        if (generation != null) body.put("generation", generation);
        if (targetGeneration != null) body.put("targetGeneration", targetGeneration);
        var answer = backend.entryPermission(authority.serviceRef(), authority.permissionRef(), "check", body);
        if (!authority.permissionRef().equals(answer.path("permissionRef").asText())
                || !answer.path("generation").isIntegralNumber() || !answer.path("targetGeneration").isIntegralNumber())
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "The CoWork permission response is invalid");
        return answer;
    }

    private JsonNode checkSnapshot(Reference authority, JsonNode snapshot, String target, String workspace,
                                   Long generation, Long targetGeneration) {
        long grantedGeneration = snapshot.path("generation").asLong();
        JsonNode targetEvidence = target == null ? null : snapshot.path("targets").path(target);
        long grantedTargetGeneration = targetEvidence == null ? 0 : targetEvidence.asLong();
        boolean workspaceGranted = workspace == null;
        if (!workspaceGranted)
            for (JsonNode candidate : snapshot.path("workspaces"))
                if (workspace.equals(candidate.asText())) { workspaceGranted = true; break; }
        if ((generation != null && generation != grantedGeneration)
                || (targetEvidence != null && !targetEvidence.isIntegralNumber())
                || (targetGeneration != null && targetGeneration != grantedTargetGeneration) || !workspaceGranted)
            throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The CoWork entry does not authorize this resource");
        return Json.obj().put("permissionRef", authority.permissionRef()).put("generation", grantedGeneration)
            .put("targetGeneration", grantedTargetGeneration)
            .put("channelGeneration", snapshot.path("channelGenerations")
                .path(workspace == null ? target : "workspace:" + workspace).asLong(0));
    }

    <T> T scoped(String entryRef, boolean refresh, Supplier<T> work) {
        Scope previous = operation.get();
        if (!refresh && previous != null && previous.entryRef().equals(entryRef)) return work.get();
        Binding binding = binding(entryRef);
        if (binding == null) return work.get();
        Reference authority = reference(binding);
        JsonNode snapshot = localSnapshot(authority.permissionRef());
        if (snapshot == null) {
            if (db.inTransaction())
                throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Entry verification requires an independent request");
            snapshot = backend.entryPermission(authority.serviceRef(), authority.permissionRef(), "snapshot", Json.obj());
        }
        if (!authority.permissionRef().equals(snapshot.path("permissionRef").asText()) || !snapshot.path("generation").isIntegralNumber()
                || !snapshot.path("targets").isObject() || !snapshot.path("workspaces").isArray())
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "The CoWork operation scope is invalid");
        operation.set(new Scope(entryRef, authority, snapshot));
        try {
            return work.get();
        } finally {
            if (previous == null) operation.remove();
            else operation.set(previous);
        }
    }

    void created(String entryRef, String target, String workspace, long generation) {
        Reference authority = reference(binding(entryRef));
        if (addLocalCreatedTarget(authority.permissionRef(), target, workspace, generation)) {
            return;
        }
        backend.entryPermission(authority.serviceRef(), authority.permissionRef(), "created-target",
            Json.obj().put("targetRef", target).put("workspaceRef", workspace).put("generation", generation));
    }

    /** Channel-owned local persistence for L3-lite managed entry permissions (zero Host callbacks). */
    void saveLocalPermission(String permissionRef, String serviceRef, String ownerPrincipalRef,
                             Collection<String> targetRefs, Collection<String> workspaceRefs,
                             Map<String, Long> channelGenerations) {
        String now = Instant.now().toString();
        db.tx(c -> {
            var existing = db.queryOne("""
                SELECT generation, revision, targets_json, denials_json FROM l2_entry_permissions WHERE permission_ref=?
                """, rs -> new Object[]{rs.getLong(1), rs.getLong(2), rs.getString(3), rs.getString(4)}, permissionRef);
            long generation = existing == null ? 1L : (Long) existing[0];
            long revision = existing == null ? 1L : ((Long) existing[1]) + 1L;
            ObjectNode denials = existing == null ? Json.obj() : (ObjectNode) Json.read((String) existing[3]);
            Set<String> nextTargets = new HashSet<>(targetRefs);
            if (existing != null) {
                JsonNode oldTargets = Json.read((String) existing[2]);
                oldTargets.fieldNames().forEachRemaining(t -> {
                    if (!nextTargets.contains(t)) {
                        denials.put(t, denials.path(t).asLong(0) + 1L);
                        db.update("""
                            UPDATE l2_channel_subscriptions SET state='REVOKED', updated_at=?
                            WHERE permission_ref=? AND target_ref=? AND state='ACTIVE'
                            """, now, permissionRef, t);
                    }
                });
            }
            ObjectNode targetsNode = Json.obj();
            for (String t : nextTargets) {
                targetsNode.put(t, denials.path(t).asLong(0));
            }
            ArrayNode wsNode = Json.arr();
            for (String w : new HashSet<>(workspaceRefs)) {
                wsNode.add(w);
            }
            ObjectNode gensNode = Json.obj();
            if (channelGenerations != null) {
                channelGenerations.forEach(gensNode::put);
            }
            db.update("""
                INSERT INTO l2_entry_permissions(permission_ref, service_ref, owner_principal_ref, generation, revision,
                  targets_json, workspaces_json, denials_json, channel_generations_json, enabled, updated_at)
                VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT(permission_ref) DO UPDATE SET
                  revision=excluded.revision, targets_json=excluded.targets_json,
                  workspaces_json=excluded.workspaces_json, denials_json=excluded.denials_json,
                  channel_generations_json=excluded.channel_generations_json, enabled=1, updated_at=excluded.updated_at
                """, permissionRef, serviceRef, ownerPrincipalRef, generation, revision,
                Json.write(targetsNode), Json.write(wsNode), Json.write(denials), Json.write(gensNode), now);
            return null;
        });
    }

    void disconnectLocalPermission(String permissionRef) {
        String now = Instant.now().toString();
        db.tx(c -> {
            db.update("UPDATE l2_entry_permissions SET generation=generation+1, enabled=0, updated_at=? WHERE permission_ref=?",
                now, permissionRef);
            db.update("UPDATE l2_channel_subscriptions SET state='REVOKED', updated_at=? WHERE permission_ref=? AND state='ACTIVE'",
                now, permissionRef);
            return null;
        });
    }

    JsonNode localSnapshot(String permissionRef) {
        return db.queryOne("""
            SELECT generation, targets_json, workspaces_json, channel_generations_json, enabled
            FROM l2_entry_permissions WHERE permission_ref=?
            """, rs -> {
            if (rs.getLong(5) == 0L) {
                throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED, "The Channel entry permission is disconnected");
            }
            ObjectNode snap = Json.obj();
            snap.put("permissionRef", permissionRef);
            snap.put("generation", rs.getLong(1));
            snap.set("targets", Json.read(rs.getString(2)));
            snap.set("workspaces", Json.read(rs.getString(3)));
            snap.set("channelGenerations", Json.read(rs.getString(4)));
            return (JsonNode) snap;
        }, permissionRef);
    }

    private boolean addLocalCreatedTarget(String permissionRef, String target, String workspace, long generation) {
        String now = Instant.now().toString();
        return db.tx(c -> {
            JsonNode snap = localSnapshot(permissionRef);
            if (snap == null) return false;
            checkSnapshot(new Reference("local", permissionRef), snap, null, workspace, generation, null);
            ObjectNode targets = (ObjectNode) snap.path("targets");
            if (!targets.has(target)) {
                ObjectNode denials = db.queryOne("SELECT denials_json FROM l2_entry_permissions WHERE permission_ref=?",
                    rs -> (ObjectNode) Json.read(rs.getString(1)), permissionRef);
                targets.put(target, denials == null ? 0L : denials.path(target).asLong(0));
                db.update("UPDATE l2_entry_permissions SET targets_json=?, revision=revision+1, updated_at=? WHERE permission_ref=?",
                    Json.write(targets), now, permissionRef);
            }
            return true;
        });
    }
}
