package com.netlivecowork.channel.l3;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

/** Both connector hints and periodic recovery consume the same durable session cursor. */
final class LiteEventPump {
    private static final long POLL_MS = 1_500;
    private static final long HINT_FALLBACK_MS = 30_000;
    private final com.netlivecowork.channel.infra.Db db;
    private final BackendRegistry registry;
    private final ConnectorHub connectors;
    private final L3LiteClient lite;
    private final Clock clock;
    private final Executor executor;
    private final AtomicBoolean scanning = new AtomicBoolean();
    private record CursorKey(String service, String session, long epoch) {}
    // A running cursor is marked dirty if another wakeup arrives during its read.
    private final Map<CursorKey, Boolean> running = new HashMap<>();
    private volatile long nextScan;
    private long nextFallback;

    LiteEventPump(com.netlivecowork.channel.infra.Db db, BackendRegistry registry, ConnectorHub connectors, L3LiteClient lite, Clock clock, Executor executor) {
        this.db = db;
        this.registry = registry;
        this.connectors = connectors;
        this.lite = lite;
        this.clock = clock;
        this.executor = executor;
    }

    void onHint(BackendService service, String sessionId) {
        if (!lite.isLiteEnabled(service.serviceRef())) return;
        if (sessionId == null) {
            // The peer has just connected. It may have missed any number of hints.
            scanService(service);
        } else {
            var target = registry.targetBySession(service.serviceRef(), sessionId);
            if (target != null && target.enabled()) pull(service, target);
        }
    }

    void targetRegistered(BackendService service, TargetRegistration target) {
        // The opening panel can precede the creation receipt and its target registration.
        if (service.accessType() == AccessType.CONNECTOR) executor.execute(() -> {
            if (connectors.hasSessionEventHints(service)) pull(service, target);
        });
        else if (service.accessType() == AccessType.CLOUD) executor.execute(() -> pull(service, target));
    }

    void tick() {
        long now = clock.millis();
        if (now < nextScan || !scanning.compareAndSet(false, true)) return;
        nextScan = now + POLL_MS;
        executor.execute(() -> {
            try {
                boolean fallbackDue = now >= nextFallback;
                if (fallbackDue) nextFallback = now + HINT_FALLBACK_MS;
                for (var service : registry.liteServices()) {
                    if (service.accessType() == AccessType.CONNECTOR) {
                        if (!"online".equals(connectors.state(service.deviceRef()))) continue;
                        if (fallbackDue || !connectors.hasSessionEventHints(service)) scanService(service);
                    } else if (service.accessType() == AccessType.CLOUD) {
                        // Cloud multi-user L3-lite: fast-poll only targets with active in-flight dispatches;
                        // rely on stateless wakeup hints + periodic fallback for idle targets.
                        if (fallbackDue) {
                            scanService(service);
                        } else {
                            scanActiveCloudTargets(service);
                        }
                    } else if (fallbackDue || !connectors.hasSessionEventHints(service)) {
                        scanService(service);
                    }
                }
            } finally {
                scanning.set(false);
            }
        });
    }

    private void scanActiveCloudTargets(BackendService service) {
        if (db == null) return;
        var activeRefs = db.query("""
            SELECT DISTINCT target_ref FROM dispatches
            WHERE service_ref=? AND phase IN ('REGISTERED', 'QUEUED', 'DISPATCHING', 'SENT_UNKNOWN', 'AGENT_ACCEPTED')
              AND updated_at >= ?
            LIMIT 64
            """, rs -> rs.getString(1), service.serviceRef(), clock.instant().minusSeconds(600).toString());
        for (String targetRef : activeRefs) {
            if (Thread.currentThread().isInterrupted()) break;
            var target = registry.target(targetRef);
            if (target != null && target.enabled()) pull(service, target);
        }
    }

    private void scanService(BackendService service) {
        for (var target : registry.enabledTargetsForService(service.serviceRef())) {
            if (Thread.currentThread().isInterrupted()) break;
            pull(service, target);
        }
    }

    private void pull(BackendService service, TargetRegistration target) {
        if (service.accessType() == AccessType.CONNECTOR && !connectors.online(service.deviceRef())) {
            return;
        }
        var key = new CursorKey(service.serviceRef(), target.sessionId(), target.resourceEpoch());
        synchronized (running) {
            if (running.containsKey(key)) {
                running.put(key, true);
                return;
            }
            running.put(key, false);
        }
        readBatch(service, target, key);
    }

    private void readBatch(BackendService service, TargetRegistration target, CursorKey key) {
        boolean more = false;
        try {
            if (service.accessType() == AccessType.CONNECTOR && !connectors.online(service.deviceRef())) return;
            if (!lite.isLiteEnabled(service.serviceRef()) || !target.equals(registry.target(target.targetRef()))) return;
            lite.reconcileGapIfNeeded(service, target);
            String previous = null;
            boolean repaired = false;
            for (int i = 0; i < 10; i++) {
                var page = lite.pullEventsPage(service, target, 100, false);
                if (page.cursorExpired() && !repaired) {
                    lite.reconcileGapIfNeeded(service, target);
                    repaired = true;
                } else if (!page.hasMore() || page.cursorExpired() || page.nextCursor().equals(previous)) {
                    return;
                }
                previous = page.nextCursor();
            }
            more = true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            System.err.println("[L3-lite pull] service=" + key.service() + " target=" + target.targetRef() + " failed: " + e);
        } finally {
            // Yield to the other sessions in a scan. Keep ownership until the scheduled
            // continuation has drained any pages or hints that arrived during this batch.
            synchronized (running) {
                if (!Thread.currentThread().isInterrupted() && (more || running.get(key))) {
                    running.put(key, false);
                    executor.execute(() -> readBatch(service, target, key));
                } else {
                    running.remove(key);
                }
            }
        }
    }
}
