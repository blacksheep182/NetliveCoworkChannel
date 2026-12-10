package com.netlivecowork.channel.l2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.CompletionEventPage;
import com.netlivecowork.channel.contract.TrustedCall;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.contract.port.BackendAccessPort;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import com.netlivecowork.channel.l2.HostSubscriptionDeliveries.Basis;
import com.netlivecowork.channel.l2.HostSubscriptionDeliveries.Cursor;
import com.netlivecowork.channel.l2.store.DeliveryRepository;
import com.netlivecowork.channel.l2.store.DirectoryRepository.DestinationRow;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

/** Persistent control and bounded polling for managed Web completion reminders. */
final class CompletionSubscriptions implements AutoCloseable {
    record AuthorizedDestination(DestinationRow destination, JsonNode grant) {}
    private record Subscription(Basis basis, String kind, String state, Cursor cursor) {
        String ref() { return basis.subscriptionRef(); }
        long revision() { return basis.revision(); }
    }

    private static final String SELECT = """
        SELECT s.*, e.k3 AS entry_kind, c.num_val AS resource_epoch, c.meta AS channel_generation,
          c.payload AS cursor_position
        FROM l2_channel_subscriptions s
        JOIN l2_kv_store e ON e.kind='MANAGED_ENTRY' AND e.k1=s.service_ref AND e.k2=s.caller_ref AND e.meta=s.permission_ref
        JOIN l2_kv_store c ON c.kind='LOCAL_SUB_CURSOR' AND c.k1=s.subscription_ref AND c.k2='' AND c.k3=''
        """;
    private static final System.Logger LOG = System.getLogger(CompletionSubscriptions.class.getName());
    private final Db db;
    private final Clock clock;
    private final BackendAccessPort backend;
    private final HostSubscriptionDeliveries authority;
    private final DeliveryRepository deliveries;
    private final EventIntakeService intake;
    private final ExecutorService worker = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("completion-reminders").factory());
    private Future<?> flight;
    private Instant nextPoll = Instant.EPOCH;
    private String afterRef = "";

    CompletionSubscriptions(Db db, Clock clock, BackendAccessPort backend, HostSubscriptionDeliveries authority,
                            DeliveryRepository deliveries, EventIntakeService intake) {
        this.db = db;
        this.clock = clock;
        this.backend = backend;
        this.authority = authority;
        this.deliveries = deliveries;
        this.intake = intake;
    }

    ObjectNode list(String service, String owner, String after) {
        var rows = db.query(SELECT + """
            WHERE s.caller_ref=? AND s.subscription_ref>?
            ORDER BY s.subscription_ref LIMIT 101
            """, CompletionSubscriptions::map, owner, after == null ? "" : after);
        var result = Json.obj();
        var items = result.putArray("items");
        rows.stream().limit(100).map(CompletionSubscriptions::view).forEach(items::add);
        result.put("nextCursor", rows.size() > 100 ? rows.get(99).ref() : null);
        return result;
    }

    ObjectNode get(String service, String owner, String ref) {
        return view(require(find(service, owner, ref)));
    }

    ObjectNode create(TrustedCall call, String service, String kind, String target, long epoch, String request,
                      Supplier<AuthorizedDestination> authorize) {
        String digest = digest("create", kind, target);
        var saved = replay(service, call.principalRef(), request, digest);
        if (saved != null) return saved;
        var allowed = authorize.get();
        var dest = allowed.destination();
        var grant = allowed.grant();
        String ref = "sub-" + digest(service, call.principalRef(), dest.entryRef(), target).substring(0, 32);
        var head = read(call, service, target, epoch, null);
        var cursor = new Cursor(epoch, Json.reqLong(grant, "channelGeneration"), head.nextCursor());
        return write(service, call.principalRef(), request, digest, () -> {
            lock(ref);
            var existing = find(service, call.principalRef(), ref);
            if (existing != null && ("ACTIVE".equals(existing.state()) || "GAP".equals(existing.state()))
                    && authority.current(existing.basis())) return view(existing);
            long revision = existing == null ? 1 : existing.revision() + 1;
            var basis = new Basis(service, HostSubscriptionDeliveries.LOCAL_SINK, ref, revision, "",
                dest.entryRef(), dest.destinationRef(), dest.destinationRevision(), call.principalRef(),
                target, Json.text(grant, "permissionRef"), Json.reqLong(grant, "generation"),
                Json.reqLong(grant, "targetGeneration"), epoch, cursor.channelGeneration());
            authorize(basis);
            if (!authority.upsertLocalSubscription(basis)) throw revisionConflict();
            authority.saveCursor(ref, cursor);
            return view(new Subscription(basis, kind, "ACTIVE", cursor));
        });
    }

    ObjectNode change(TrustedCall call, String service, String ref, String request, long revision, boolean recover) {
        String owner = call.principalRef();
        String digest = digest(recover ? "recover" : "cancel", ref, Long.toString(revision));
        var previous = replay(service, owner, request, digest);
        if (previous != null) return previous;
        var original = require(find(service, owner, ref));
        requireRevision(original, revision);
        Cursor start = original.cursor();
        String position = start.position();
        if (recover) {
            if (!"GAP".equals(original.state())) throw stateConflict();
            authorize(original.basis());
            position = read(call, service, original.basis().targetRef(), start.resourceEpoch(), null).nextCursor();
        }
        var cursor = new Cursor(start.resourceEpoch(), start.channelGeneration(), position);
        return write(service, owner, request, digest, () -> {
            lock(ref);
            var current = require(find(service, owner, ref));
            requireRevision(current, revision);
            if (recover) {
                if (!"GAP".equals(current.state())) throw stateConflict();
                authorize(current.basis());
                setState(current, "ACTIVE");
                authority.saveCursor(ref, cursor);
            } else if (!"CANCELLED".equals(current.state()) && !"REVOKED".equals(current.state())) {
                setState(current, "CANCELLED");
            }
            return view(require(find(service, owner, ref)));
        });
    }

    synchronized void poll() {
        Instant now = clock.instant();
        if (now.isBefore(nextPoll) || (flight != null && !flight.isDone())) return;
        nextPoll = now.plusSeconds(60);
        flight = worker.submit(this::pollBatch);
    }

    void notifySessionCompleted(String targetRef) {
        if (targetRef == null || targetRef.isBlank()) return;
        worker.submit(() -> {
            var rows = db.query(SELECT + """
                WHERE s.state='ACTIVE' AND s.target_ref=? ORDER BY s.subscription_ref
                """, CompletionSubscriptions::map, targetRef);
            for (var row : rows) {
                if (Thread.currentThread().isInterrupted()) return;
                try {
                    poll(row);
                } catch (RuntimeException error) {
                    LOG.log(System.Logger.Level.WARNING, "Completion reminder hint poll failed: sub="
                        + row.ref() + " target=" + row.basis().targetRef(), error);
                }
            }
        });
    }

    private void pollBatch() {
        var rows = db.query(SELECT + """
            WHERE s.state='ACTIVE' AND s.subscription_ref>? ORDER BY s.subscription_ref LIMIT 8
            """, CompletionSubscriptions::map, afterRef);
        afterRef = rows.size() < 8 ? "" : rows.getLast().ref();
        for (var row : rows) {
            if (Thread.currentThread().isInterrupted()) return;
            try {
                poll(row);
            } catch (RuntimeException error) {
                LOG.log(System.Logger.Level.WARNING, "Completion reminder polling will retry: sub="
                    + row.ref() + " target=" + row.basis().targetRef(), error);
            }
        }
    }

    private void poll(Subscription row) {
        Basis basis = row.basis();
        if (!authority.current(basis)) {
            applyPage(row, null, true);
            return;
        }
        var destination = db.queryOne("SELECT tenant_ref,workspace_ref FROM l2_destinations WHERE destination_ref=?",
            r -> new TrustedCall(r.getString(1), r.getString(2), basis.entryRef(), basis.callerRef(), null,
                0, clock.instant().plusSeconds(20)), basis.destinationRef());
        if (destination == null) return;
        for (int i = 0; i < 8; i++) {
            CompletionEventPage page;
            try {
                page = read(destination, basis.serviceRef(), basis.targetRef(), row.cursor().resourceEpoch(), row.cursor().position());
            } catch (ChannelContractException error) {
                if (error.code() == ChannelErrorCode.PERMISSION_DENIED || error.code() == ChannelErrorCode.IDENTITY_UNBOUND) {
                    applyPage(row, null, true);
                    return;
                }
                throw error;
            }
            if (!page.gap() && page.nextCursor().equals(row.cursor().position())) return;
            var next = applyPage(row, page, false);
            if (next == null || !page.hasMore()) return;
            row = new Subscription(basis, row.kind(), row.state(), next);
        }
    }

    private Cursor applyPage(Subscription row, CompletionEventPage page, boolean revoked) {
        return db.tx(c -> {
            lock(row.ref());
            var basis = row.basis();
            var current = find(basis.serviceRef(), basis.callerRef(), row.ref());
            if (!row.equals(current)) return null;
            if (revoked || !authority.current(basis)) {
                setState(row, "REVOKED");
            } else if (page.gap()) {
                setState(row, "GAP");
            } else {
                for (var event : page.events()) {
                    if (!basis.targetRef().equals(event.targetRef()) || !intake.receiveCompletion(event, basis).accepted()) {
                        throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "Completion event could not be recorded");
                    }
                }
                var next = new Cursor(row.cursor().resourceEpoch(), row.cursor().channelGeneration(), page.nextCursor());
                authority.saveCursor(row.ref(), next);
                return next;
            }
            return null;
        });
    }

    private CompletionEventPage read(TrustedCall call, String service, String target, long epoch, String cursor) {
        try {
            // Pass null serviceRef so L3 resolves each target's actual serviceRef (desktop or cloud).
            return backend.readCompletionEvents(call, null, target, epoch, cursor).toCompletableFuture().get();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE, "The completion history read was interrupted");
        } catch (ExecutionException error) {
            if (error.getCause() instanceof ChannelContractException contract) throw contract;
            throw new IllegalStateException("The completion history read failed", error.getCause());
        }
    }

    private void lock(String ref) {
        db.update("UPDATE l2_channel_subscriptions SET revision=revision WHERE subscription_ref=?", ref);
    }

    private void setState(Subscription sub, String state) {
        db.update("""
            UPDATE l2_channel_subscriptions SET state=?, revision=revision+1, updated_at=? WHERE subscription_ref=?
            """, state, clock.instant().toString(), sub.ref());
        if (!"ACTIVE".equals(state)) {
            deliveries.deactivateRelations(DeliveryRepository.RelationType.SUBSCRIPTION, sub.ref());
            deliveries.cancelUnbackedDeliveries();
        }
    }

    private Subscription find(String service, String owner, String ref) {
        Subscription exact = db.queryOne(SELECT + "WHERE s.service_ref=? AND s.caller_ref=? AND s.subscription_ref=?",
            CompletionSubscriptions::map, service, owner, ref);
        if (exact != null) return exact;
        return db.queryOne(SELECT + "WHERE s.caller_ref=? AND s.subscription_ref=?",
            CompletionSubscriptions::map, owner, ref);
    }

    private static Subscription map(ResultSet row) throws SQLException {
        var cursor = new Cursor(row.getLong("resource_epoch"), Long.parseLong(row.getString("channel_generation")), row.getString("cursor_position"));
        var basis = new Basis(row.getString("service_ref"), HostSubscriptionDeliveries.LOCAL_SINK,
            row.getString("subscription_ref"), row.getLong("revision"), "", row.getString("entry_ref"),
            row.getString("destination_ref"), row.getLong("destination_revision"), row.getString("caller_ref"),
            row.getString("target_ref"), row.getString("permission_ref"), row.getLong("generation"), row.getLong("target_generation"),
            cursor.resourceEpoch(), cursor.channelGeneration());
        return new Subscription(basis, row.getString("entry_kind"), row.getString("state"), cursor);
    }

    private static ObjectNode view(Subscription sub) {
        return Json.obj().put("subscriptionRef", sub.ref()).put("revision", sub.revision()).put("entryKind", sub.kind())
            .put("targetRef", sub.basis().targetRef()).put("state", sub.state().toLowerCase(Locale.ROOT));
    }

    private ObjectNode replay(String service, String owner, String request, String digest) {
        return db.queryOne("""
            SELECT meta,payload FROM l2_kv_store WHERE kind='SUBSCRIPTION_REQ' AND k1=? AND k2=? AND k3=?
            """, r -> {
                if (!digest.equals(r.getString(1))) throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT,
                    "The original reminder request used different parameters");
                return (ObjectNode) Json.read(r.getString(2));
            }, service, owner, request);
    }

    private ObjectNode write(String service, String owner, String request, String digest, Supplier<ObjectNode> run) {
        return db.tx(c -> {
            int claimed = db.update("""
                INSERT INTO l2_kv_store(kind,k1,k2,k3,num_val,meta,payload,expires_at)
                VALUES('SUBSCRIPTION_REQ',?,?,?,0,?,NULL,NULL) ON CONFLICT DO NOTHING
                """, service, owner, request, digest);
            if (claimed == 0) return replay(service, owner, request, digest);
            var result = run.get();
            db.update("UPDATE l2_kv_store SET payload=? WHERE kind='SUBSCRIPTION_REQ' AND k1=? AND k2=? AND k3=?",
                Json.write(result), service, owner, request);
            return result;
        });
    }

    private void authorize(Basis basis) {
        if (!authority.current(basis)) throw new ChannelContractException(ChannelErrorCode.PERMISSION_DENIED,
            "The Web entry no longer has access to this session");
    }

    private static Subscription require(Subscription sub) {
        if (sub == null) throw new ChannelContractException(ChannelErrorCode.REQUEST_NOT_FOUND, "Reminder subscription not found");
        return sub;
    }

    private static void requireRevision(Subscription sub, long revision) {
        if (sub.revision() != revision) throw revisionConflict();
    }

    private static ChannelContractException revisionConflict() {
        return new ChannelContractException(ChannelErrorCode.GRANT_REVISION_CONFLICT, "Reload the reminder settings before changing them");
    }

    private static ChannelContractException stateConflict() {
        return new ChannelContractException(ChannelErrorCode.GRANT_STATE_CONFLICT, "Only a reminder with a delivery gap can be resumed");
    }

    private static String digest(String... values) {
        return Digests.sha256(String.join("\u0000", values));
    }

    @Override
    public synchronized void close() {
        worker.shutdownNow();
    }
}
