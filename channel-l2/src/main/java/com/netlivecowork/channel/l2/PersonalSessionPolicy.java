package com.netlivecowork.channel.l2;

import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import java.util.*;

/** Additional personal exposure restriction. It cannot create owner/Grant authority. */
final class PersonalSessionPolicy {
    private final Db db;
    PersonalSessionPolicy(Db db) { this.db = db; }
    record State(long revision, List<String> targets) {}
    private String scope(String tenant, String workspace) { return db.storageKey(tenant + "\u0000" + workspace); }

    State state(String tenant, String workspace, String principal) {
        return db.queryOne("SELECT num_val, payload FROM l2_kv_store WHERE kind='ACCESS' AND k1=? AND k2=? AND k3='' AND payload IS NOT NULL",
            r -> { List<String> refs = new ArrayList<>(); Json.read(r.getString(2)).forEach(n -> refs.add(n.asText())); return new State(r.getLong(1), List.copyOf(refs)); },
            scope(tenant, workspace), principal);
    }

    void seed(String tenant, String workspace, String principal, List<String> targets) {
        String json = Json.write(Json.mapper().valueToTree(targets));
        db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('ACCESS',?,?,'',0,'[]',?,NULL)
            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET payload=COALESCE(l2_kv_store.payload,excluded.payload)
            """, scope(tenant, workspace), principal, json);
    }

    boolean allows(String tenant, String workspace, String principal, String target) {
        State s = state(tenant, workspace, principal); return s == null || s.targets().contains(target);
    }

    boolean explicitlyAllows(String tenant, String workspace, String principal, String target) {
        State s = state(tenant, workspace, principal); return s != null && s.targets().contains(target);
    }

    List<String> creationRefs(String tenant, String workspace, String principal) {
        List<String> refs = db.queryOne("SELECT meta FROM l2_kv_store WHERE kind='ACCESS' AND k1=? AND k2=? AND k3='' AND meta IS NOT NULL",
            r -> { var result = new ArrayList<String>(); Json.read(r.getString(1)).forEach(v -> result.add(v.asText())); return result; },
            scope(tenant, workspace), principal);
        return refs == null ? List.of() : List.copyOf(refs);
    }

    void saveCreationRefs(String tenant, String workspace, String principal, List<String> refs) {
        Set<String> changed = new HashSet<>(creationRefs(tenant, workspace, principal));
        for (String ref : refs) if (!changed.add(ref)) changed.remove(ref);
        for (String ref : changed) bumpDenial(tenant, workspace, principal, "workspace:" + ref);
        db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('ACCESS',?,?,'',0,?,NULL,NULL)
            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET meta=excluded.meta
            """, scope(tenant, workspace), principal, Json.write(Json.mapper().valueToTree(refs)));
    }

    long creationGeneration(String tenant, String workspace, String principal, String ref) {
        return generation(tenant, workspace, principal, "workspace:" + ref);
    }

    long generation(String tenant, String workspace, String principal, String target) {
        Long g = db.queryOne("SELECT num_val FROM l2_kv_store WHERE kind='DENIAL' AND k1=? AND k2=? AND k3=?",
            r -> r.getLong(1), scope(tenant, workspace), principal, target);
        return g == null ? 0 : g;
    }

    private void bumpDenial(String tenant, String workspace, String principal, String target) {
        db.update("""
            INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at) VALUES('DENIAL',?,?,?,1,NULL,NULL,NULL)
            ON CONFLICT(kind,k1,k2,k3) DO UPDATE SET num_val=l2_kv_store.num_val+1
            """, scope(tenant, workspace), principal, target);
    }

    void replace(String tenant, String workspace, String principal, State before, List<String> selected) {
        replace(tenant, workspace, principal, before, selected, false);
    }

    private void replace(String tenant, String workspace, String principal, State before, List<String> selected, boolean automatic) {
        Set<String> changedTargets = new HashSet<>(before.targets());
        for (String target : selected) if (!changedTargets.add(target)) changedTargets.remove(target);
        for (String target : changedTargets) if (!automatic || before.targets().contains(target)) bumpDenial(tenant, workspace, principal, target);
        int changed = db.update("UPDATE l2_kv_store SET num_val=num_val+1,payload=? WHERE kind='ACCESS' AND k1=? AND k2=? AND k3='' AND num_val=?",
            Json.write(Json.mapper().valueToTree(selected)), scope(tenant, workspace), principal, before.revision());
        if (changed != 1) throw new com.netlivecowork.channel.contract.ChannelContractException(
            com.netlivecowork.channel.contract.ChannelErrorCode.GRANT_REVISION_CONFLICT, "Access configuration changed; reload before saving");
    }

    void addCreated(String tenant, String workspace, String principal, String target) {
        seed(tenant, workspace, principal, List.of());
        var state = state(tenant, workspace, principal);
        if (!state.targets().contains(target)) {
            var selected = new ArrayList<>(state.targets()); selected.add(target); Collections.sort(selected);
            replace(tenant, workspace, principal, state, selected, true);
        }
    }
}
