package com.netlivecowork.channel.l2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.netlivecowork.channel.contract.ChannelContractException;
import com.netlivecowork.channel.contract.ChannelErrorCode;
import com.netlivecowork.channel.contract.adapter.AuthSession;
import com.netlivecowork.channel.contract.json.Json;
import com.netlivecowork.channel.infra.Db;
import com.netlivecowork.channel.infra.Digests;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.*;

/** Channel-owned managed entry lifecycle (Web Chat / Web Console / WeLink, zero Host SQLite). */
final class ManagedEntryService {
    private static final SecureRandom RNG = new SecureRandom();
    private static final long TICKET_TTL_SECONDS = 90L;
    private static final long BROWSER_TTL_SECONDS = 8L * 60L * 60L;
    private static final Set<String> BROWSER_KINDS = Set.of("chat", "console");
    private static final Set<String> MANAGED_KINDS = Set.of("chat", "console", "welink");
    private static final String WELINK_KIND = "welink";
    private static final String WELINK_UNAVAILABLE = "WeLink 托管入口不可用，请确认已部署 sidecar、Node.js 22+ 和 @wecode/bridge-runtime-sdk 后重启 Channel。";
    // MANAGED_ENTRY.num_val was zero when creation also required a personal workspace grant.
    static final long ENTRY_SCOPED_CREATION = 1L;

    @FunctionalInterface
    interface EntryRegistrar {
        void register(String entryRef, String permissionRef, String kind, String relayDigest);
    }

    @FunctionalInterface
    interface ScopedEntryRegistrar {
        void register(String storedServiceRef, String entryRef, String permissionRef, String kind, String relayDigest);
    }

    /** WeLink（bridgeruntime）入口的扫码授权与连接端口；由装配层适配 ManagementService/AuthPort。 */
    interface WelinkAuth {
        /** 当前部署是否支持 WeLink 入口（已注册 bridgeruntime 适配器）。 */
        boolean available();

        AuthSession begin(String entryRef);

        AuthSession status(String entryRef, String authRef);

        void cancel(String entryRef, String authRef);

        void disconnect(String entryRef);

        boolean isEntryConnected(String entryRef);

        /** 是否保留了已授权的 WeLink 本地凭据（可用于断开后免扫码重连）。 */
        default boolean hasCredentials(String entryRef) {
            return false;
        }

        /** 注销登录：停止连接并清除本地持久化的 WeLink 凭据（下次连接需重新扫码）。 */
        default void logout(String entryRef) {
            disconnect(entryRef);
        }
    }

    private record WelinkRow(String entryRef, String authRef, boolean connected) {}

    record EntryRecord(String serviceRef, String entryRef, String permissionRef, String relayToken) {}

    private final Db db;
    private final Clock clock;
    private final EntryPermissionService permissions;
    private final WelinkAuth welink;

    ManagedEntryService(Db db, Clock clock, EntryPermissionService permissions) {
        this(db, clock, permissions, null);
    }

    ManagedEntryService(Db db, Clock clock, EntryPermissionService permissions, WelinkAuth welink) {
        this.db = db;
        this.clock = clock;
        this.permissions = permissions;
        this.welink = welink;
    }

    private static void requireBrowserKind(String kind) {
        if (kind == null || !BROWSER_KINDS.contains(kind)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Unsupported browser entry kind");
        }
    }

    private static void requireManagedKind(String kind) {
        if (kind == null || !MANAGED_KINDS.contains(kind)) {
            throw new ChannelContractException(ChannelErrorCode.INVALID_ARGUMENT, "Unsupported managed entry kind");
        }
    }

    private static String randomToken43() {
        byte[] bytes = new byte[32];
        RNG.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static String randomHex32() {
        byte[] bytes = new byte[16];
        RNG.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    private static void requireToken43(String token) {
        if (token == null || token.length() != 43 || !token.matches("[A-Za-z0-9_-]{43}")) {
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
        }
    }

    EntryRecord findRecord(String serviceRef, String owner, String kind) {
        var row = db.queryOne("""
            SELECT k1, payload FROM l2_kv_store
            WHERE kind='MANAGED_ENTRY' AND k1=? AND k2=? AND k3=?
            """, rs -> List.of(rs.getString(1), rs.getString(2)), serviceRef, owner, kind);
        if (row == null) {
            // User-scoped lookup: reuse the same user's managed entry across devices/services.
            row = db.queryOne("""
                SELECT k1, payload FROM l2_kv_store
                WHERE kind='MANAGED_ENTRY' AND k2=? AND k3=?
                ORDER BY k1 LIMIT 1
                """, rs -> List.of(rs.getString(1), rs.getString(2)), owner, kind);
        }
        if (row == null) return null;
        JsonNode n = Json.read(row.get(1));
        return new EntryRecord(row.get(0), Json.text(n, "entryRef"), Json.text(n, "permissionRef"), Json.text(n, "relayToken"));
    }

    private EntryRecord ensureRecord(String serviceRef, String owner, String kind) {
        requireManagedKind(kind);
        return db.tx(c -> {
            EntryRecord existing = findRecord(serviceRef, owner, kind);
            if (existing != null) return existing;
            String prefix = WELINK_KIND.equals(kind) ? "welink-" : "web-";
            EntryRecord created = new EntryRecord(serviceRef, prefix + randomHex32(), "ep-" + randomHex32(),
                Digests.sha256(randomHex32() + ":" + randomHex32()));
            ObjectNode payload = Json.obj()
                .put("entryRef", created.entryRef())
                .put("permissionRef", created.permissionRef())
                .put("relayToken", created.relayToken())
                .put("directBrowserV2", !WELINK_KIND.equals(kind));
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('MANAGED_ENTRY', ?, ?, ?, ?, ?, ?, NULL)
                ON CONFLICT DO NOTHING
                """, serviceRef, owner, kind, ENTRY_SCOPED_CREATION, created.permissionRef(), Json.write(payload));
            return findRecord(serviceRef, owner, kind);
        });
    }

    private void ensurePermissionRow(EntryRecord rec, String owner, boolean enable) {
        String now = clock.instant().toString();
        db.tx(c -> {
            Long exists = db.queryOne("SELECT enabled FROM l2_entry_permissions WHERE permission_ref=?",
                rs -> rs.getLong(1), rec.permissionRef());
            if (exists == null) {
                db.update("""
                    INSERT INTO l2_entry_permissions(permission_ref, service_ref, owner_principal_ref, generation, revision,
                      targets_json, workspaces_json, denials_json, channel_generations_json, enabled, updated_at)
                    VALUES(?, ?, ?, 1, 0, '{}', '[]', '{}', '{}', ?, ?)
                    """, rec.permissionRef(), rec.serviceRef(), owner, enable ? 1L : 0L, now);
            } else if (enable && exists == 0L) {
                db.update("UPDATE l2_entry_permissions SET enabled=1, updated_at=? WHERE permission_ref=?",
                    now, rec.permissionRef());
            }
            return null;
        });
    }

    private boolean isEnabled(String permissionRef) {
        Long enabled = db.queryOne("SELECT enabled FROM l2_entry_permissions WHERE permission_ref=?",
            rs -> rs.getLong(1), permissionRef);
        return enabled != null && enabled == 1L;
    }

    private String stateOf(String serviceRef, String owner, String kind) {
        EntryRecord rec = findRecord(serviceRef, owner, kind);
        if (rec == null || !isEnabled(rec.permissionRef())) return "disconnected";
        String now = clock.instant().toString();
        Long connected = db.queryOne("""
            SELECT COUNT(*) FROM l2_kv_store
            WHERE kind='ENTRY_BROWSER' AND k2=? AND meta=? AND (expires_at IS NULL OR expires_at > ?)
            """, rs -> rs.getLong(1), kind, rec.permissionRef(), now);
        if (connected != null && connected > 0) return "connected";
        Long pending = db.queryOne("""
            SELECT COUNT(*) FROM l2_kv_store
            WHERE kind='ENTRY_TICKET' AND k2=? AND meta=? AND (expires_at IS NULL OR expires_at > ?)
            """, rs -> rs.getLong(1), kind, rec.permissionRef(), now);
        return (pending != null && pending > 0) ? "pending" : "disconnected";
    }

    ArrayNode listEntries(String serviceRef, String owner) {
        ArrayNode items = Json.arr();
        items.add(Json.obj().put("kind", "chat").put("label", "Web Chat").put("available", true)
            .put("state", stateOf(serviceRef, owner, "chat")));
        items.add(Json.obj().put("kind", "console").put("label", "Web Console").put("available", true)
            .put("state", stateOf(serviceRef, owner, "console")));
        boolean welinkReady = welink != null && welink.available();
        String wlState = welinkReady ? welinkState(serviceRef, owner) : "disconnected";
        EntryRecord wlRec = welinkReady ? findRecord(serviceRef, owner, WELINK_KIND) : null;
        boolean wlHasCredentials = welinkReady && wlRec != null && welink.hasCredentials(wlRec.entryRef());
        ObjectNode welinkItem = items.addObject().put("kind", "welink").put("label", "WeLink").put("available", welinkReady)
            .put("state", wlState)
            .put("hasCredentials", wlHasCredentials);
        if (welinkReady && "connected".equals(wlState) && wlRec != null) {
            welinkItem.put("entryRef", wlRec.entryRef());
        }
        if (!welinkReady) welinkItem.put("unavailableReason", WELINK_UNAVAILABLE);
        items.add(Json.obj().put("kind", "h5").put("label", "H5").put("available", false)
            .put("state", "disconnected"));
        return items;
    }

    // ---------------------------------------------------------------- WeLink（bridgeruntime）入口

    private WelinkRow welinkRow(String serviceRef, String owner) {
        String payload = db.queryOne("""
            SELECT payload FROM l2_kv_store
            WHERE kind='ENTRY_WELINK_AUTH' AND k1=? AND k2=? AND k3=?
            """, rs -> rs.getString(1), serviceRef, owner, WELINK_KIND);
        if (payload == null) {
            payload = db.queryOne("""
                SELECT payload FROM l2_kv_store
                WHERE kind='ENTRY_WELINK_AUTH' AND k2=? AND k3=?
                ORDER BY num_val DESC, k1 LIMIT 1
                """, rs -> rs.getString(1), owner, WELINK_KIND);
        }
        if (payload == null) return null;
        JsonNode n = Json.read(payload);
        String entryRef = Json.text(n, "entryRef");
        String authRef = Json.text(n, "authRef");
        boolean connected = n.path("connected").asBoolean(false);
        return entryRef == null || authRef == null ? null : new WelinkRow(entryRef, authRef, connected);
    }

    private void saveWelinkRow(String serviceRef, String owner, String entryRef, String authRef, boolean connected) {
        db.tx(c -> {
            db.update("DELETE FROM l2_kv_store WHERE kind='ENTRY_WELINK_AUTH' AND k1=? AND k2=? AND k3=?",
                serviceRef, owner, WELINK_KIND);
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('ENTRY_WELINK_AUTH', ?, ?, ?, ?, ?, ?, NULL)
                """, serviceRef, owner, WELINK_KIND, connected ? 1L : 0L, entryRef,
                Json.write(Json.obj().put("entryRef", entryRef).put("authRef", authRef).put("connected", connected)));
            return null;
        });
    }

    private static String welinkStateOf(AuthSession session) {
        return switch (session.status()) {
            case PENDING -> "pending";
            case COMPLETED -> "connected";
            default -> "disconnected";
        };
    }

    private String welinkState(String serviceRef, String owner) {
        EntryRecord rec = findRecord(serviceRef, owner, WELINK_KIND);
        if (rec == null || !isEnabled(rec.permissionRef())) return "disconnected";
        WelinkRow row = welinkRow(rec.serviceRef(), owner);
        if (row == null) return "disconnected";
        try {
            AuthSession session = welink.status(row.entryRef(), row.authRef());
            String st = welinkStateOf(session);
            if ("connected".equals(st) && !row.connected()) {
                saveWelinkRow(rec.serviceRef(), owner, row.entryRef(), row.authRef(), true);
            }
            return st;
        } catch (RuntimeException e) {
            if (row.connected() && welink.isEntryConnected(row.entryRef())) {
                return "connected";
            }
            return "disconnected";
        }
    }

    private static JsonNode welinkPresentation(AuthSession session) {
        if (session.presentation() instanceof AuthSession.Presentation.Qr qr) {
            return Json.obj().put("type", "qr").put("value", qr.value());
        }
        if (session.presentation() instanceof AuthSession.Presentation.Redirect redirect) {
            return Json.obj().put("type", "redirect").put("url", redirect.url());
        }
        return null;
    }

    private static ObjectNode welinkAuthJson(AuthSession session) {
        ObjectNode out = Json.obj().put("authRef", session.authRef()).put("state", welinkStateOf(session))
            .put("status", session.status().name());
        if (session.expiresAt() != null) out.put("expiresAt", session.expiresAt().toString());
        if (session.externalAccountKey() != null) out.put("accountKey", session.externalAccountKey());
        JsonNode presentation = welinkPresentation(session);
        if (presentation != null) out.set("presentation", presentation);
        if (session.error() != null) {
            out.set("error", Json.obj().put("code", session.error().code())
                .put("message", session.error().message()));
        }
        return out;
    }

    /** 连接 WeLink 入口：零配置按用户自动创建专属 bridgeruntime 入口并启动扫码授权。 */
    private ObjectNode connectWelink(String serviceRef, String owner, ScopedEntryRegistrar registrar) {
        if (welink == null || !welink.available()) {
            throw new ChannelContractException(ChannelErrorCode.UNAVAILABLE,
                WELINK_UNAVAILABLE);
        }
        EntryRecord rec = ensureRecord(serviceRef, owner, WELINK_KIND);
        ensurePermissionRow(rec, owner, true);
        String relayDigest = Digests.sha256(rec.relayToken());
        registrar.register(rec.serviceRef(), rec.entryRef(), rec.permissionRef(), WELINK_KIND, relayDigest);
        AuthSession session = welink.begin(rec.entryRef());
        boolean completed = session.status() == AuthSession.Status.COMPLETED;
        saveWelinkRow(rec.serviceRef(), owner, rec.entryRef(), session.authRef(), completed);
        ObjectNode out = welinkAuthJson(session);
        out.put("entryRef", rec.entryRef());
        out.put("permissionRef", rec.permissionRef());
        return out;
    }

    /** 当前用户的 WeLink 入口授权状态；无授权会话时返回 disconnected。 */
    ObjectNode welinkAuth(String serviceRef, String owner) {
        EntryRecord rec = findRecord(serviceRef, owner, WELINK_KIND);
        WelinkRow row = welinkRow(rec != null ? rec.serviceRef() : serviceRef, owner);
        if (rec == null || row == null || !isEnabled(rec.permissionRef())) {
            return Json.obj().put("state", "disconnected");
        }
        try {
            AuthSession session = welink.status(row.entryRef(), row.authRef());
            if (session.status() == AuthSession.Status.COMPLETED && !row.connected()) {
                saveWelinkRow(rec.serviceRef(), owner, row.entryRef(), row.authRef(), true);
            }
            ObjectNode out = welinkAuthJson(session);
            out.put("entryRef", row.entryRef());
            out.put("permissionRef", rec.permissionRef());
            return out;
        } catch (RuntimeException e) {
            if (row.connected() && welink != null && welink.isEntryConnected(row.entryRef())) {
                return Json.obj()
                    .put("state", "connected")
                    .put("status", AuthSession.Status.COMPLETED.name())
                    .put("entryRef", row.entryRef())
                    .put("permissionRef", rec.permissionRef());
            }
            return Json.obj().put("state", "disconnected").put("entryRef", row.entryRef());
        }
    }

    private ObjectNode disconnectWelink(String serviceRef, String owner, boolean clearCredentials) {
        EntryRecord rec = findRecord(serviceRef, owner, WELINK_KIND);
        WelinkRow row = welinkRow(rec != null ? rec.serviceRef() : serviceRef, owner);
        String targetEntryRef = row != null ? row.entryRef() : (rec != null ? rec.entryRef() : null);
        if (row != null) {
            if (welink != null) {
                try {
                    welink.cancel(row.entryRef(), row.authRef());
                } catch (RuntimeException ignored) {
                    // best effort cancel
                }
                try {
                    welink.disconnect(row.entryRef());
                } catch (RuntimeException ignored) {
                    // best effort disconnect
                }
            }
            db.update("DELETE FROM l2_kv_store WHERE kind='ENTRY_WELINK_AUTH' AND k2=? AND k3=?",
                owner, WELINK_KIND);
        }
        if (clearCredentials && welink != null && targetEntryRef != null) {
            try {
                welink.logout(targetEntryRef);
            } catch (RuntimeException ignored) {
                // best effort logout
            }
        }
        if (rec != null) {
            permissions.disconnectLocalPermission(rec.permissionRef());
        }
        boolean hasCredentials = !clearCredentials && welink != null && targetEntryRef != null
            && welink.hasCredentials(targetEntryRef);
        return Json.obj().put("state", "disconnected").put("hasCredentials", hasCredentials);
    }

    EntryRecord connectedEntry(String serviceRef, String owner, String kind) {
        requireManagedKind(kind);
        String state = WELINK_KIND.equals(kind) ? welinkState(serviceRef, owner) : stateOf(serviceRef, owner, kind);
        if (!"connected".equals(state)) {
            String label = WELINK_KIND.equals(kind) ? "WeLink" : "Web";
            throw new ChannelContractException(ChannelErrorCode.DESTINATION_STALE,
                "Open and connect the " + label + " entry before enabling reminders");
        }
        return findRecord(serviceRef, owner, kind);
    }

    /** 一步配置：把全局勾选的会话与对应工作空间新建权限同步到所有可用入口（Web Chat / Web Console / WeLink）。 */
    List<String> syncAllEntriesSelection(String serviceRef, String owner, String requestId,
                                         List<String> sessionIds, List<String> workspaceRefs,
                                         Map<String, Long> channelGenerations) {
        List<String> synced = new ArrayList<>();
        List<String> kinds = new ArrayList<>(List.of("chat", "console"));
        if ((welink != null && welink.available()) || findRecord(serviceRef, owner, WELINK_KIND) != null) {
            kinds.add(WELINK_KIND);
        }
        for (String kind : kinds) {
            ObjectNode current = selection(serviceRef, owner, kind);
            long rev = current.path("revision").asLong(0);
            String syncReqId = "onesync-" + Digests.sha256(requestId + "\0" + kind).substring(0, 24);
            try {
                saveSelection(serviceRef, owner, kind, syncReqId, rev, sessionIds, workspaceRefs, channelGenerations);
            } catch (ChannelContractException conflict) {
                if (conflict.code() != ChannelErrorCode.GRANT_REVISION_CONFLICT) throw conflict;
                long retryRev = selection(serviceRef, owner, kind).path("revision").asLong(0);
                saveSelection(serviceRef, owner, kind, syncReqId + "-r", retryRev, sessionIds, workspaceRefs, channelGenerations);
            }
            synced.add(kind);
        }
        return synced;
    }

    ObjectNode selection(String serviceRef, String owner, String kind) {
        EntryRecord rec = ensureRecord(serviceRef, owner, kind);
        ensurePermissionRow(rec, owner, false);
        return db.queryOne("""
            SELECT p.revision, p.targets_json, p.workspaces_json, p.channel_generations_json, m.num_val
            FROM l2_entry_permissions p JOIN l2_kv_store m ON m.kind='MANAGED_ENTRY'
              AND m.k1=p.service_ref AND m.k2=p.owner_principal_ref AND m.k3=? AND m.meta=p.permission_ref
            WHERE p.permission_ref=?
            """, rs -> {
            ObjectNode out = Json.obj();
            out.put("permissionRef", rec.permissionRef());
            out.put("revision", rs.getLong(1));
            ArrayNode sessions = out.putArray("sessionIds");
            List<String> sortedTargets = new ArrayList<>();
            Json.read(rs.getString(2)).fieldNames().forEachRemaining(sortedTargets::add);
            Collections.sort(sortedTargets);
            sortedTargets.forEach(sessions::add);
            out.set("workspaceRefs", Json.read(rs.getString(3)));
            out.set("channelGenerations", Json.read(rs.getString(4)));
            out.put("entryScopedCreation", rs.getLong(5) == ENTRY_SCOPED_CREATION);
            return out;
        }, kind, rec.permissionRef());
    }

    ObjectNode saveSelection(String serviceRef, String owner, String kind, String requestId, long expectedRevision,
                             List<String> sessionIds, List<String> workspaceRefs, Map<String, Long> channelGenerations) {
        EntryRecord rec = ensureRecord(serviceRef, owner, kind);
        ensurePermissionRow(rec, owner, false);
        List<String> sortedSessions = sessionIds.stream().sorted().toList();
        List<String> sortedWorkspaces = workspaceRefs.stream().sorted().toList();
        ObjectNode digestObj = Json.obj().put("expectedRevision", expectedRevision);
        digestObj.set("sessionIds", Json.mapper().valueToTree(sortedSessions));
        digestObj.set("workspaceRefs", Json.mapper().valueToTree(sortedWorkspaces));
        String reqDigest = Digests.sha256(Json.write(digestObj));

        return db.tx(c -> {
            var prior = db.queryOne("""
                SELECT meta, payload FROM l2_kv_store
                WHERE kind='ENTRY_ACCESS_REQ' AND k1=? AND k2=? AND k3=''
                """, rs -> List.of(rs.getString(1), rs.getString(2)), rec.permissionRef(), requestId);
            if (prior != null) {
                if (!reqDigest.equals(prior.get(0))) {
                    throw new ChannelContractException(ChannelErrorCode.REQUEST_CONFLICT, "The original save has different settings");
                }
                return (ObjectNode) Json.read(prior.get(1));
            }
            Long currentRev = db.queryOne("SELECT revision FROM l2_entry_permissions WHERE permission_ref=?",
                rs -> rs.getLong(1), rec.permissionRef());
            if (currentRev == null || currentRev != expectedRevision) {
                throw new ChannelContractException(ChannelErrorCode.GRANT_REVISION_CONFLICT, "Reload this entry before saving");
            }
            permissions.saveLocalPermission(rec.permissionRef(), rec.serviceRef(), owner, sortedSessions, sortedWorkspaces, channelGenerations);
            db.update("UPDATE l2_kv_store SET num_val=? WHERE kind='MANAGED_ENTRY' AND k1=? AND k2=? AND k3=?",
                ENTRY_SCOPED_CREATION, rec.serviceRef(), owner, kind);
            Long nextRev = db.queryOne("SELECT revision FROM l2_entry_permissions WHERE permission_ref=?",
                rs -> rs.getLong(1), rec.permissionRef());
            ObjectNode saved = Json.obj().put("requestId", requestId).put("revision", nextRev == null ? expectedRevision + 1 : nextRev);
            saved.set("sessionIds", Json.mapper().valueToTree(sortedSessions));
            saved.set("workspaceRefs", Json.mapper().valueToTree(sortedWorkspaces));
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('ENTRY_ACCESS_REQ', ?, ?, '', 0, ?, ?, NULL)
                """, rec.permissionRef(), requestId, reqDigest, Json.write(saved));
            return saved;
        });
    }

    ObjectNode lookupSelection(String serviceRef, String owner, String kind, String requestId) {
        EntryRecord rec = ensureRecord(serviceRef, owner, kind);
        String payload = db.queryOne("""
            SELECT payload FROM l2_kv_store
            WHERE kind='ENTRY_ACCESS_REQ' AND k1=? AND k2=? AND k3=''
            """, rs -> rs.getString(1), rec.permissionRef(), requestId);
        if (payload == null) {
            throw new ChannelContractException(ChannelErrorCode.REQUEST_NOT_FOUND, "This entry has no confirmed save for that request");
        }
        return (ObjectNode) Json.read(payload);
    }

    ObjectNode connect(String serviceRef, String owner, String kind, EntryRegistrar registrar) {
        return connectScoped(serviceRef, owner, kind, (storedServiceRef, entryRef, permissionRef, entryKind, relayDigest) ->
            registrar.register(entryRef, permissionRef, entryKind, relayDigest));
    }

    ObjectNode connectScoped(String serviceRef, String owner, String kind, ScopedEntryRegistrar registrar) {
        if (WELINK_KIND.equals(kind)) return connectWelink(serviceRef, owner, registrar);
        EntryRecord rec = ensureRecord(serviceRef, owner, kind);
        ensurePermissionRow(rec, owner, true);
        String relayDigest = Digests.sha256(rec.relayToken());
        registrar.register(rec.serviceRef(), rec.entryRef(), rec.permissionRef(), kind, relayDigest);
        String ticket = randomToken43();
        String expiresAt = clock.instant().plusSeconds(TICKET_TTL_SECONDS).toString();
        ObjectNode payload = Json.obj()
            .put("owner", owner)
            .put("entryRef", rec.entryRef())
            .put("permissionRef", rec.permissionRef())
            .put("relayToken", rec.relayToken());
        db.tx(c -> {
            db.update("DELETE FROM l2_kv_store WHERE kind='ENTRY_TICKET' AND k2=? AND meta=?",
                kind, rec.permissionRef());
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('ENTRY_TICKET', ?, ?, ?, 0, ?, ?, ?)
                """, rec.serviceRef(), kind, Digests.sha256(ticket), rec.permissionRef(), Json.write(payload), expiresAt);
            return null;
        });
        return Json.obj()
            .put("entryRef", rec.entryRef())
            .put("permissionRef", rec.permissionRef())
            .put("ticket", ticket);
    }

    ObjectNode disconnect(String serviceRef, String owner, String kind) {
        return disconnect(serviceRef, owner, kind, false);
    }

    ObjectNode disconnect(String serviceRef, String owner, String kind, boolean clearCredentials) {
        if (WELINK_KIND.equals(kind)) return disconnectWelink(serviceRef, owner, clearCredentials);
        requireBrowserKind(kind);
        EntryRecord rec = findRecord(serviceRef, owner, kind);
        if (rec != null) {
            permissions.disconnectLocalPermission(rec.permissionRef());
            db.tx(c -> {
                db.update("DELETE FROM l2_kv_store WHERE kind IN ('ENTRY_TICKET','ENTRY_BROWSER') AND k2=? AND meta=?",
                    kind, rec.permissionRef());
                return null;
            });
        }
        return Json.obj().put("state", "disconnected");
    }

    ObjectNode redeemBrowser(String serviceRef, String kind, String ticket) {
        requireBrowserKind(kind);
        requireToken43(ticket);
        String ticketHash = Digests.sha256(ticket);
        String now = clock.instant().toString();
        String browserToken = randomToken43();
        String browserExpires = clock.instant().plusSeconds(BROWSER_TTL_SECONDS).toString();
        return db.tx(c -> {
            var row = db.queryOne("""
                SELECT k1, payload FROM l2_kv_store
                WHERE kind='ENTRY_TICKET' AND k1=? AND k2=? AND k3=? AND (expires_at IS NULL OR expires_at > ?)
                """, rs -> List.of(rs.getString(1), rs.getString(2)), serviceRef, kind, ticketHash, now);
            if (row == null) {
                row = db.queryOne("""
                    SELECT k1, payload FROM l2_kv_store
                    WHERE kind='ENTRY_TICKET' AND k2=? AND k3=? AND (expires_at IS NULL OR expires_at > ?)
                    LIMIT 1
                    """, rs -> List.of(rs.getString(1), rs.getString(2)), kind, ticketHash, now);
            }
            if (row == null) {
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
            }
            String storedService = row.get(0);
            String payload = row.get(1);
            db.update("DELETE FROM l2_kv_store WHERE kind='ENTRY_TICKET' AND k1=? AND k2=? AND k3=?",
                storedService, kind, ticketHash);
            JsonNode info = Json.read(payload);
            String permissionRef = Json.text(info, "permissionRef");
            if (!isEnabled(permissionRef)) {
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
            }
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('ENTRY_BROWSER', ?, ?, ?, 0, ?, ?, ?)
                """, storedService, kind, Digests.sha256(browserToken), permissionRef, payload, browserExpires);
            return Json.obj()
                .put("entryRef", Json.text(info, "entryRef"))
                .put("browserToken", browserToken);
        });
    }

    /** Direct browser redemption when web.html is hosted on Channel itself (no local proxy). */
    ObjectNode redeemBrowserDirect(String kind, String ticket) {
        requireBrowserKind(kind);
        requireToken43(ticket);
        String ticketHash = Digests.sha256(ticket);
        String now = clock.instant().toString();
        String browserToken = randomToken43();
        String browserExpires = clock.instant().plusSeconds(BROWSER_TTL_SECONDS).toString();
        return db.tx(c -> {
            var row = db.queryOne("""
                SELECT k1, payload FROM l2_kv_store
                WHERE kind='ENTRY_TICKET' AND k2=? AND k3=? AND (expires_at IS NULL OR expires_at > ?)
                LIMIT 1
                """, rs -> List.of(rs.getString(1), rs.getString(2)), kind, ticketHash, now);
            if (row == null) {
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
            }
            String serviceRef = row.get(0);
            String payload = row.get(1);
            db.update("DELETE FROM l2_kv_store WHERE kind='ENTRY_TICKET' AND k1=? AND k2=? AND k3=?",
                serviceRef, kind, ticketHash);
            JsonNode info = Json.read(payload);
            String permissionRef = Json.text(info, "permissionRef");
            if (!isEnabled(permissionRef)) {
                throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
            }
            db.update("""
                INSERT INTO l2_kv_store(kind, k1, k2, k3, num_val, meta, payload, expires_at)
                VALUES('ENTRY_BROWSER', ?, ?, ?, 0, ?, ?, ?)
                """, serviceRef, kind, Digests.sha256(browserToken), permissionRef, payload, browserExpires);
            return Json.obj()
                .put("entryRef", Json.text(info, "entryRef"))
                .put("token", browserToken)
                .put("kind", kind);
        });
    }

    /** Returns true if entryRef belongs to a Channel-managed browser entry. */
    boolean isManagedEntry(String entryRef) {
        if (entryRef == null || entryRef.isBlank()) return false;
        for (String payload : db.query("SELECT payload FROM l2_kv_store WHERE kind='MANAGED_ENTRY'", rs -> rs.getString(1))) {
            if (entryRef.equals(Json.read(payload).path("entryRef").asText(""))) return true;
        }
        return false;
    }

    /** Resolve an active, non-expired direct browser token into its internal relay token for WebController. */
    String resolveBrowserRelayToken(String entryRef, String browserToken) {
        if (entryRef == null || entryRef.isBlank() || browserToken == null
                || browserToken.length() != 43 || !browserToken.matches("[A-Za-z0-9_-]{43}")) {
            return null;
        }
        String now = clock.instant().toString();
        String payload = db.queryOne("""
            SELECT payload FROM l2_kv_store
            WHERE kind='ENTRY_BROWSER' AND k3=? AND (expires_at IS NULL OR expires_at > ?)
            LIMIT 1
            """, rs -> rs.getString(1), Digests.sha256(browserToken), now);
        if (payload == null) return null;
        JsonNode info = Json.read(payload);
        if (!entryRef.equals(info.path("entryRef").asText(""))) return null;
        String permissionRef = info.path("permissionRef").asText("");
        if (permissionRef.isBlank() || !isEnabled(permissionRef)) return null;
        String relay = info.path("relayToken").asText("");
        return relay.isBlank() ? null : relay;
    }

    ObjectNode verifyBrowser(String serviceRef, String kind, String browserToken) {
        requireBrowserKind(kind);
        requireToken43(browserToken);
        String now = clock.instant().toString();
        String payload = db.queryOne("""
            SELECT payload FROM l2_kv_store
            WHERE kind='ENTRY_BROWSER' AND k1=? AND k2=? AND k3=? AND (expires_at IS NULL OR expires_at > ?)
            """, rs -> rs.getString(1), serviceRef, kind, Digests.sha256(browserToken), now);
        if (payload == null) {
            payload = db.queryOne("""
                SELECT payload FROM l2_kv_store
                WHERE kind='ENTRY_BROWSER' AND k2=? AND k3=? AND (expires_at IS NULL OR expires_at > ?)
                LIMIT 1
                """, rs -> rs.getString(1), kind, Digests.sha256(browserToken), now);
        }
        if (payload == null) {
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
        }
        JsonNode info = Json.read(payload);
        String permissionRef = Json.text(info, "permissionRef");
        if (!isEnabled(permissionRef)) {
            throw new ChannelContractException(ChannelErrorCode.AUTH_REQUIRED, "Open this entry again in CoWork");
        }
        return Json.obj()
            .put("entryRef", Json.text(info, "entryRef"))
            .put("permissionRef", permissionRef)
            .put("owner", Json.text(info, "owner"))
            .put("relayToken", Json.text(info, "relayToken"));
    }
}
