package com.netlivecowork.channel.l2;

import com.fasterxml.jackson.databind.JsonNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.VerifiedBackendEvent;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.l2.store.DirectoryRepository;
import java.util.List;
import java.util.Objects;

/** Keeps the original delivery authorization without managing subscriptions on Channel. */
final class HostSubscriptionDeliveries {
    record Basis(String serviceRef, String sinkRef, String subscriptionRef, long revision, String eventId,
                 String entryRef, String destinationRef, long destinationRevision, String callerRef,
                 String targetRef, String permissionRef, long generation, long targetGeneration) {}

    private final Db db;
    private final DirectoryRepository directory;
    private final BackendAccessPort backend;
    private final GrantService grants;

    HostSubscriptionDeliveries(Db db, DirectoryRepository directory, BackendAccessPort backend, GrantService grants) {
        this.db = db;
        this.directory = directory;
        this.backend = backend;
        this.grants = grants;
    }

    Basis authorize(VerifiedBackendEvent event) {
        var observation = event.observation();
        var basis = lookup(observation.serviceRef(), observation.sinkRef(), observation.ref(),
            observation.revision(), event.source().sourceEventId(), observation.eventDigest());
        if (basis == null || !Objects.equals(event.targetRef(), basis.targetRef()) || !current(basis))
            return null;
        return basis;
    }

    private Basis lookup(String service, String sink, String subscription, long revision, String event, String expectedDigest) {
        JsonNode answer;
        try {
            answer = backend.subscriptionEvent(service, subscription, revision, event);
        } catch (ChannelContractException error) {
            if (error.code() == ChannelErrorCode.PERMISSION_DENIED) return null;
            throw error;
        }
        if (!sink.equals(Json.text(answer, "sinkRef"))
                || (expectedDigest != null && !expectedDigest.equals(Json.text(answer, "eventDigest")))) return null;
        return new Basis(service, sink, subscription, revision, event, Json.text(answer, "entryRef"),
            Json.text(answer, "destinationRef"), Json.reqLong(answer, "destinationRevision"),
            Json.text(answer, "callerRef"), Json.text(answer, "targetRef"), Json.text(answer, "permissionRef"),
            Json.reqLong(answer, "generation"), Json.reqLong(answer, "targetGeneration"));
    }

    private boolean destinationCurrent(Basis basis) {
        var destination = directory.destination(basis.destinationRef());
        var target = directory.target(basis.targetRef());
        return destination != null && target != null && "PERSONAL".equals(destination.audience())
            && basis.entryRef().equals(destination.entryRef()) && basis.callerRef().equals(destination.callerRef())
            && basis.destinationRevision() == destination.destinationRevision()
            && target.tenantRef().equals(destination.tenantRef()) && target.workspaceRef().equals(destination.workspaceRef());
    }

    void remember(String delivery, Basis basis) {
        db.update("""
            INSERT OR IGNORE INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
            VALUES('HOST_SUB', ?, ?, ?, 0, ?, ?, NULL)
            """, delivery, basis.subscriptionRef(), Long.toString(basis.revision()),
            basis.callerRef(), Json.write(Json.toNode(basis)));
    }

    private List<Basis> bases(String delivery, String recipient) {
        return db.query("""
            SELECT payload FROM l2_kv_store WHERE kind='HOST_SUB' AND k1=? AND meta=?
            """, r -> Json.fromNode(Json.read(r.getString(1)), Basis.class), delivery, recipient);
    }

    boolean hasBasis(String delivery, String recipient) {
        return !bases(delivery, recipient).isEmpty();
    }

    boolean mayBegin(String delivery, String recipient) {
        for (var basis : bases(delivery, recipient)) {
            if (current(basis) && basis.equals(lookup(basis.serviceRef(), basis.sinkRef(),
                    basis.subscriptionRef(), basis.revision(), basis.eventId(), null))) return true;
        }
        return false;
    }

    boolean mayRead(String delivery, String recipient) {
        return bases(delivery, recipient).stream().anyMatch(this::current);
    }

    private boolean current(Basis basis) {
        if (!destinationCurrent(basis)) return false;
        var destination=directory.destination(basis.destinationRef());
        try {
            return grants.withEntryPermissions(basis.entryRef(), false, () -> {
                var grant = grants.currentHostEntry(basis.entryRef(), basis.targetRef(),
                    basis.generation(), basis.targetGeneration());
                return basis.permissionRef().equals(Json.text(grant, "permissionRef"))
                    && grants.currentPersonalSession(destination.tenantRef(), destination.workspaceRef(),
                        basis.callerRef(), basis.targetRef(), grant);
            });
        } catch (ChannelContractException error) {
            if (error.code() != ChannelErrorCode.PERMISSION_DENIED) throw error;
            return false;
        }
    }
}
